from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.http_client import HttpClient
from pydantic_ai import Agent
from sqlmodel import select
from pydantic import BaseModel, ConfigDict
from pydantic_ai.models.gemini import GeminiModel
from pydantic_ai.providers.google_gla import GoogleGLAProvider
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.models.orchestrator import Workflow
from typing import Any, Union
from telex_queue_processor.models.orchestrator import WorkflowExecution
from telex_queue_processor.core.helpers import ResponseManager
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
)
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.features.agent_communication.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.celery_tasks.workflow_level_tasks import workflow_coordinator


class OrchestratorService:
    def __init__(
        self,
        http_client: HttpClient,
        db_service: DatabaseService,
        response_manager: ResponseManager,
        config: AppConfig,
        logger,
    ):
        self.http_client = http_client
        self.config = config
        self.response_manager = response_manager
        self.logger = logger
        self.db_service = db_service

    def run_workflow(
        self,
        workflow_json: Union[str, dict[str, Any]],
        standard_msg: TelexStandardFormatModel,
    ):
        validated_workflow = (
            Workflow.model_validate_json(workflow_json)
            if type(workflow_json) == "dict"
            else Workflow.model_validate(workflow_json)
        )

        workflow_tree = WorkflowTree(validated_workflow)

        # TODO: Modify this when we are replying in a thread
        with self.db_service.get_session() as session:
            get_workflow_by_thread_id = select(WorkflowExecution).where(WorkflowExecution.thread_id == standard_msg.thread_id)
            workflow_execution = session.exec(get_workflow_by_thread_id).first()

            if not workflow_execution:
                workflow_execution = WorkflowExecution(
                    workflow_id=validated_workflow.id,
                    channel_id=standard_msg.channel_id,
                    thread_id=standard_msg.thread_id,
                    org_id=standard_msg.org_id,
                    current_step_id=workflow_tree.root_agent.id,
                )

                session.add(workflow_execution)
                session.commit()

            execution_id = workflow_execution.id

        message_data = standard_msg.model_dump()
        workflow_coordinator.apply_async(
            args=[execution_id, workflow_json, message_data],
            # queue="dummy_queue_staging" # if we want to control which queue receives the task
        )

        return f"Workflow {validated_workflow.id} running with execution ID: {execution_id}"
