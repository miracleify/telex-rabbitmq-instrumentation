"""
Webhook Message Processor
Handles processing of webhook messages from integrations
"""

from typing import Dict, Any, Union
from redis import Redis

from telex_queue_processor.models import a2a
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    MessageType,
)
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.core.helpers import (
    ResponseManager,
    TaskManager,
    MessageSender,
    IntegrationManager,
    ChannelManager,
    LoggingManager,
)
from telex_queue_processor.features.agent_communication.misc import dummy_workflow2
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.models.orchestrator import (
    Workflow,
    WorkflowExecution,
    WorkflowExecutionStatus,
)
from telex_queue_processor.models.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.celery_tasks.workflow_level_tasks import workflow_coordinator
from telex_queue_processor.core.helpers_dir.workflows import WorkflowHelper


class WebhookProcessor:
    """Processes webhook messages from external integrations"""

    def __init__(
        self,
        redis_client: Redis,
        http_client,
        db_service: DatabaseService,
        integration_manager: IntegrationManager,
        config: AppConfig,
        logger,
    ):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.db_service = db_service
        self.integration_manager = integration_manager
        self.response_manager = ResponseManager(
            redis_client=redis_client, config=config, db_service=db_service
        )
        self.message_sender = MessageSender(http_client=http_client, config=config)
        self.channel_manager = ChannelManager(
            db_service=db_service, redis_client=redis_client
        )
        self.task_manager = TaskManager(
            redis_client=redis_client,
            channel_manager=self.channel_manager,
            message_sender=self.message_sender,
        )
        self.workflow_helper = WorkflowHelper(db_service=db_service)

    def process_channel_return_message(
        self, data: Dict[str, Any], channel_id: str, agent_details: Integration
    ) -> str:
        return_url = data.get("return_url")
        org_id = agent_details.org_id
        standard_msg = TelexStandardFormatModel(
            message="",
            channel_id=channel_id,
            type=MessageType.THREAD,
            org_id=org_id,
            is_dm=True,
            media=[],
        )

        a2a_response = a2a.SendMessageResponse(**data.get("message_content", {}))

        LoggingManager.agent_log_entry(
            channel_id, "WEBHOOK RESPONSE", a2a_response.model_dump()
        )

        tasks_key = redis_keys.channel_tasks_prefix + channel_id
        dm_meta_key = redis_keys.channel_meta_prefix + channel_id
        task_id = None
        debug_mode = 0

        latest_task = None
        if self.redis_client.exists(tasks_key):
            task_id, latest_task, _, _ = self.task_manager.process_existing_tasks(
                tasks_key, return_url, standard_msg
            )

        agent = self.integration_manager.complete_integration_fetch(
            integration=agent_details
        )

        if self.redis_client.exists(dm_meta_key):
            debug_mode = int(self.redis_client.hget(dm_meta_key, redis_keys.debug_mode))

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                a2a_response=a2a_response,
                standard_msg=standard_msg,
                latest_task=latest_task,
                tasks_key=tasks_key,
                debug_mode=debug_mode,
                agent=agent,
                return_url=return_url,
                channel_id=channel_id,
                org_id=org_id,
                supports_push_notifications=True,
                is_dm_conversation=False,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                a2a_response, standard_msg, latest_task, tasks_key, return_url
            )

        return "Sent return message to Channel thread"

    def get_message_object(
        self,
        *,
        thread_id: str,
        channel_id: str,
        org_id: str,
        workflow_tree: WorkflowTree,
        a2a_response: Union[a2a.Task, a2a.Message],
    ) -> TelexStandardFormatModel:
        standard_msg = TelexStandardFormatModel(
            message="",
            thread_id=thread_id,
            channel_id=channel_id,
            org_id=org_id,
            agent_name=workflow_tree.current_agent.name,
            agent_id=workflow_tree.current_agent.id,
        )

        standard_msg = self.response_manager.preload_standard_msg_with_a2a_parts(
            response=a2a_response, standard_msg=standard_msg
        )

        return standard_msg

    @safe_execution
    def handle_workflows_response(
        self, execution_id: str, a2a_response: dict[str, Any]
    ):
        log.info("handle_workflows_response called", execution_id=execution_id)

        a2a_response: a2a.SendMessageResponse = a2a.SendMessageResponse.model_validate(
            a2a_response
        )

        with self.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, execution_id
            )

            if not workflow_execution:
                log.warning("No workflow execution found", execution_id=execution_id)
                raise ValueError(f"No workflow execution found with id {execution_id}")

            if workflow_execution.status == WorkflowExecutionStatus.completed:
                log.info("Workflow already completed", execution_id=execution_id)
                return "Workflow already completed"

            current_step_id = workflow_execution.current_step_name
            workflow_id = workflow_execution.workflow_id
            thread_id = workflow_execution.thread_id
            channel_id = workflow_execution.channel_id
            org_id = workflow_execution.org_id

            log.info(
                "Fetched workflow execution",
                execution_id=execution_id,
                workflow_id=workflow_id,
                current_step_id=current_step_id,
            )

            workflow = self.workflow_helper.get_workflow_by_id(workflow_id)
            workflow_tree = WorkflowTree(workflow, current_agent_id=current_step_id)
            current_agent = workflow_tree.current_agent

            LoggingManager.workflow_log_entry(
                channel_id=channel_id,
                agent=current_agent,
                data=a2a_response,
                label="webhook response",
                execution_id=execution_id,
            )

            log.info(
                "Current agent",
                agent_id=current_agent.id,
                agent_name=current_agent.name,
            )

            standard_msg = self.get_message_object(
                thread_id=thread_id,
                channel_id=channel_id,
                org_id=org_id,
                workflow_tree=workflow_tree,
                a2a_response=a2a_response,
            )

            workflow_update = (
                self.response_manager.get_workflow_update_from_a2a_response(
                    a2a_response=a2a_response,
                    workflow_tree=workflow_tree,
                )
            )

            workflow_execution.a2a_task_id = workflow_update.current_a2a_task_id

            if workflow_update.new_workflow_status:
                workflow_execution.status = workflow_update.new_workflow_status

            if workflow_update.next_step_name:
                workflow_execution.current_step_name = workflow_update.next_step_name

            session.commit()
            log.info("Workflow execution changes committed", execution_id=execution_id)

        if workflow_update.trigger_next_step:
            workflow_coordinator.apply_async(
                args=[
                    execution_id,
                    workflow.model_dump(by_alias=True),
                    standard_msg.model_dump(),
                ]
            )

        result = self.message_sender.send_to_telex_channel_v2(standard_msg)
        log.info("Standard message sent to Telex channel", channel_id=channel_id)
        return result

    def stream_agent_push_notification(self, standard_msg):
        self.message_sender.send_to_dm_channel(standard_msg)


    def process_dm_return_message(
        self, data: Dict[str, Any], channel_id: str, agent_details: Integration
    ) -> str:
        org_id = self.channel_manager.get_organisation_id_from_channel_id(channel_id)
        return_url = data.get("return_url")
        standard_msg = TelexStandardFormatModel(
            message="",
            channel_id=channel_id,
            org_id=org_id,
            is_dm=True,
            media=[],
        )

        a2a_response = a2a.SendMessageResponse(**data.get("message_content", {}))

        LoggingManager.agent_log_entry(
            channel_id, "WEBHOOK RESPONSE", a2a_response.model_dump()
        )

        tasks_key = redis_keys.channel_tasks_prefix + channel_id
        dm_meta_key = redis_keys.channel_meta_prefix + channel_id
        task_id = None
        debug_mode = 0

        latest_task = None
        if self.redis_client.exists(tasks_key):
            task_id, latest_task, _, _ = self.task_manager.process_existing_tasks(
                tasks_key, return_url, standard_msg
            )

        agent = self.integration_manager.complete_integration_fetch(
            integration=agent_details
        )

        if self.redis_client.exists(dm_meta_key):
            debug_mode = int(self.redis_client.hget(dm_meta_key, redis_keys.debug_mode))

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                a2a_response=a2a_response,
                standard_msg=standard_msg,
                latest_task=latest_task,
                tasks_key=tasks_key,
                debug_mode=debug_mode,
                agent=agent,
                return_url=return_url,
                channel_id=channel_id,
                org_id=org_id,
                supports_push_notifications=True,
                is_dm_conversation=True,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                a2a_response, standard_msg, latest_task, tasks_key, return_url
            )

        return "Sent return message to DM conversation"
