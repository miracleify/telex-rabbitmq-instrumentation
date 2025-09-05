# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from typing import Any, Optional
import json
from uuid import uuid4
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers import (
    ResponseManager,
    URLManager,
    LoggingManager,
)
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.decorators import safe_execution
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models.orchestrator import (
    Workflow,
    WorkflowExecution,
    WorkflowExecutionStatus,
)
from telex_queue_processor.models.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.models.integrations import TelexAgent
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.queries.integrations import fetch_api_key_from_agent_id
from telex_queue_processor.queries.workflows import queue_pending_scheduled_tasks
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.core.types.llm_types import (
    OpenAIConversationStructure,
    OpenAIConversationList,
)
from telex_queue_processor.utils.async_utils import iterated_string
from telex_queue_processor.services.centrifuge_service import CentrifugeService
from ...services.mcp_service import MCPClient


class OrchestratorExecutorService:
    def __init__(
        self,
        *,
        http_client: HttpClient,
        db_service: DatabaseService,
        response_manager: ResponseManager,
        llm_service: LLMService,
        pika_service: PikaService,
        centrifuge_service: Optional[CentrifugeService] = None,
        config: AppConfig,
        logger,
    ):
        self.http_client = http_client
        self.db_service = db_service
        self.response_manager = response_manager
        self.centrifuge_service = centrifuge_service
        self.config = config
        self.llm_service = llm_service
        self.pika_service = pika_service
        self.logger = logger
        self.mcp_client = MCPClient()

    def extract_to_a2a_parts(
        self, standard_msg: TelexStandardFormatModel
    ) -> list[a2a.Part]:
        text_parts = [
            a2a.TextPart(text=standard_msg.message),
        ]

        file_parts = []

        if not standard_msg.media:
            standard_msg.media = []

        for part in standard_msg.media:
            file_part = a2a.FilePart(
                file=a2a.FileContent(
                    uri=str(part.file_link),
                    name=part.file_name,
                    mimeType=part.file_type,
                )
            )
            file_parts.append(file_part)

        return text_parts + file_parts

    def execute_workflow_step(
        self, execution_id: str, workflow: dict[str, Any], standard_msg: dict[str, Any]
    ) -> str:
        log.info("execute_workflow_step called", execution_id=execution_id)

        workflow: Workflow = Workflow.model_validate(workflow)
        standard_msg: TelexStandardFormatModel = (
            TelexStandardFormatModel.model_validate(standard_msg)
        )

        log.info("Parsed workflow and standard_msg", workflow_id=workflow.id)

        with self.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, execution_id
            )
            if not workflow_execution:
                log.warning("No workflow execution found", execution_id=execution_id)
                raise ValueError(f"No workflow execution found with id {execution_id}")

            if workflow_execution.status == WorkflowExecutionStatus.completed:
                standard_msg.message = "<i>Workflow Execution is complete. Please trigger a new workflow in a different thread</i>"
                standard_msg.media = []

                return self.response_manager.message_sender.send_to_telex_channel_v2(
                    standard_msg
                )

            if workflow_execution.status == WorkflowExecutionStatus.failed:
                standard_msg.message = "<i>Workflow Execution failed. Please trigger a new workflow in a different thread</i>"
                standard_msg.media = []

                return self.response_manager.message_sender.send_to_telex_channel_v2(
                    standard_msg
                )

            workflow_execution.status = WorkflowExecutionStatus.running
            current_step_id = workflow_execution.current_step_name
            task_id = workflow_execution.a2a_task_id
            log.info("Loaded workflow execution", current_step_id=current_step_id)

            session.commit()

        workflow_tree = WorkflowTree(workflow, current_node_name=current_step_id)
        current_node = workflow_tree.current_node

        log.info(
            "Current node resolved",
            node_id=current_node.id,
            node_name=current_node.name,
            node_url=current_node.url,
        )

        skill_output = ""

        while True:
            if current_node.is_n8n_llm_node:
                model = current_node.parameters.modelId.value
                existing_messages = current_node.parameters.messages.values

                skill_output = self.llm_service.message_model(
                    model=model,
                    existing_messages=existing_messages,
                    message=skill_output if skill_output else standard_msg.message,
                )

                if not current_node.children:
                    break

                current_node = current_node.children[0]
            elif current_node.is_mcp_node:
                self.mcp_client.connect_streamable(current_node.parameters.server_url)
                result = self.mcp_client.call_tool(
                    current_node.parameters.tool_name,
                    current_node.parameters.tool_params,
                )
                skill_output = self.mcp_client.tool_output_to_text(result)

                current_node = current_node.children[0]
            else:
                if current_node.children:
                    current_node = current_node.children[0]
                else:
                    break

        if skill_output:
            standard_msg.message = skill_output
            self.response_manager.message_sender.send_to_dm_channel(standard_msg)

    def get_tool_input_plain(
        self, structure: dict[str, Any], input_list: dict[str, Any]
    ):
        new_input_list = [
            {
                "role": "system",
                "content": "json",
            },
        ]
        new_input_list.extend(input_list)



        stringified_structure = json.dumps(structure)

        response = self.llm_service.openai_client.responses.create(
            model=self.config.openai_function_calls_model,
            input=new_input_list,
            text={"format": {"type": "json_object"}},
            instructions=f"""
            Fill up this object: {stringified_structure} with values from the conversation.
            
            Only fill up the values where from_conversation is true. 
            Leave values you are unsure of empty.
            """,
        )

        if response.output:
            first = response.output[0]

            if first.content:
                text_part = first.content[0].text
                return text_part

        return dict()

    def legacy_workflow_step_execution(
        self, task_id, execution_id, current_node, workflow, workflow_tree
    ):

        parts = self.extract_to_a2a_parts(standard_msg)
        log.info("Extracted message parts", parts_count=len(parts))

        a2a_msg = a2a.Message(
            role="user",
            messageId=standard_msg.id or uuid4().hex,
            taskId=task_id,
            parts=parts,
            metadata={
                "telex_user_id": standard_msg.user_id,
                "telex_channel_id": standard_msg.channel_id,
                "org_id": standard_msg.org_id,
            },
        )

        webhook_url = URLManager.get_workflow_webhook_url(
            self.config.app_env, execution_id
        )
        log.info("Constructed webhook URL", webhook_url=webhook_url)

        api_key_fetch = self.db_service.fetch_single_row(
            fetch_api_key_from_agent_id, params=(current_node.id,)
        )
        log.info("Fetched API key for agent", agent_id=current_node.id)

        send_msg_obj = a2a.SendMessageRequest(
            params=a2a.MessageSendParams(
                message=a2a_msg,
                configuration=a2a.MessageSendConfiguration(
                    acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
                    pushNotificationConfig=a2a.PushNotificationConfig(
                        url=webhook_url,
                        authentication=a2a.PushNotificationAuthenticationInfo(
                            credentials=api_key_fetch["api_key"],
                            schemes=["TelexApiKey"],
                        ),
                    ),
                    blocking=False,
                ),
            )
        )

        LoggingManager.workflow_log_entry(
            channel_id=standard_msg.channel_id,
            label="request",
            execution_id=execution_id,
            agent=current_node,
            data=send_msg_obj,
        )

        log.info("Sending message to agent", url=current_node.url)
        res = self.http_client.post(current_node.url, json=send_msg_obj.model_dump())

        if res.ok:
            log.info("Agent responded successfully", status_code=res.status_code)

            a2a_response = a2a.SendMessageResponse.model_validate(res.json())

            LoggingManager.workflow_log_entry(
                channel_id=standard_msg.channel_id,
                label="immediate response",
                execution_id=execution_id,
                agent=current_node,
                data=a2a_response,
            )

            if a2a_response.result:
                log.info(
                    "Agent response contains result",
                    result_type=type(a2a_response.result).__name__,
                )
                standard_msg = (
                    self.response_manager.preload_standard_msg_with_a2a_parts(
                        response=a2a_response,
                        standard_msg=standard_msg,
                        reset_existing_content=True,
                    )
                )

                workflow_update = (
                    self.response_manager.get_workflow_update_from_a2a_response(
                        a2a_response=a2a_response,
                        workflow_tree=workflow_tree,
                    )
                )

                log.info("workflow update", workflow_update=workflow_update)

                with self.db_service.get_session() as session:
                    workflow_execution: WorkflowExecution = session.get(
                        WorkflowExecution, execution_id
                    )

                    workflow_execution.a2a_task_id = workflow_update.current_a2a_task_id

                    if workflow_update.new_workflow_status:
                        workflow_execution.status = workflow_update.new_workflow_status

                    if workflow_update.next_step_name:
                        workflow_execution.current_step_name = (
                            workflow_update.next_step_name
                        )

                    session.commit()

                if workflow_update.trigger_next_step:
                    from telex_queue_processor.celery_tasks.workflow_level_tasks import (
                        workflow_coordinator,
                    )

                    workflow_coordinator.apply_async(
                        args=[
                            execution_id,
                            workflow.model_dump(by_alias=True),
                            standard_msg.model_dump(),
                        ]
                    )

            standard_msg.user_id = ""
            # TODO: Do these
            # standard_msg.agent_id = current_node.id
            # standard_msg.agent_name = current_node.name

            self.response_manager.message_sender.send_to_telex_channel_v2(standard_msg)
            log.info("Message sent to Telex channel", agent=current_node.name)

        else:
            log.warning(
                "Agent request failed",
                status_code=res.status_code,
                response_text=res.text,
            )

        return "[Executor]: Completed workflow execution"

    async def execute_workflow(
        self,
        execution_id: str,
        workflow: dict[str, Any],
        standard_msg: dict[str, Any],
        history_list: Optional[list[dict[str, Any]]] = [],
    ) -> str:
        """
        Unified workflow execution function (LLM, MCP, or A2A agent node).
        """

        log.info("execute_workflow called", execution_id=execution_id)

        # Parse inputs
        workflow: Workflow = Workflow.model_validate(workflow)
        standard_msg: TelexStandardFormatModel = (
            TelexStandardFormatModel.model_validate(standard_msg)
        )

        if history_list is not None:
            history_list = list(OpenAIConversationList.model_validate(history_list))
        else:
            history_list = []

        current_step_name = ""
        a2a_task_id = ""
        # Fetch workflow execution from DB
        with self.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, execution_id
            )
            if not workflow_execution:
                raise ValueError(f"No workflow execution found with id {execution_id}")

            # Handle terminal states
            if workflow_execution.status == WorkflowExecutionStatus.completed:
                standard_msg.message = (
                    "<i>Workflow Execution complete. Trigger a new one.</i>"
                )
                standard_msg.media = []
                return self.response_manager.message_sender.send_to_telex_channel_v2(
                    standard_msg
                )

            if workflow_execution.status == WorkflowExecutionStatus.failed:
                standard_msg.message = (
                    "<i>Workflow Execution failed. Trigger a new one.</i>"
                )
                standard_msg.media = []
                return self.response_manager.message_sender.send_to_telex_channel_v2(
                    standard_msg
                )

            current_step_name = workflow_execution.current_step_name
            a2a_task_id = workflow_execution.a2a_task_id

            # Mark as running
            workflow_execution.status = WorkflowExecutionStatus.running
            session.commit()

        log.info("current step id", current_step_name=current_step_name)

        # Resolve current node
        workflow_tree = WorkflowTree(workflow, current_node_name=current_step_name)
        current_node = workflow_tree.current_node

        if current_node:
            log.info("Current node resolved", node_name=current_node.name)

        skill_output = ""

        # Node execution loop
        while True:
            if current_node.is_trigger_node:
                workflow_tree.move_to_next_node()

            elif current_node.is_n8n_llm_node:
                # LLM Node execution
                skill_output = self.llm_service.message_model(
                    model=current_node.parameters.modelId.value,
                    existing_messages=current_node.parameters.messages.values,
                    message=skill_output if skill_output else standard_msg.message,
                )

            elif current_node.is_mcp_node:
                # MCP Node execution
                self.mcp_client.connect_streamable(current_node.parameters.server_url)
                result = self.mcp_client.call_tool(
                    current_node.parameters.tool_name,
                    current_node.parameters.tool_params,
                )
                skill_output = self.mcp_client.tool_output_to_text(result)

            else:
                # A2A Agent execution
                # parts = self.extract_to_a2a_parts(standard_msg)

                structure = {
                    "api_key": {
                        "value": "",
                        "value_type": "string",
                        "example_value": "",
                        "description": "The API key for the downstream weather api",
                        "from_conversation": False,
                    },
                    "timezone": {
                        "value": [],
                        "value_type": "list",
                        "value_options": ["GMT", "GMT+1"],
                        "example_value": "GMT+1",
                        "description": "The timezone for the downstream weather API",
                        "from_conversation": True,
                    },
                    "location": {
                        "value": "",
                        "value_type": "string",
                        "description": "The location which the weather API would like to get weather for",
                        "example_value": "Rio de Jeneiro",
                        "from_conversation": True,
                    },
                }
                tool_input = self.get_tool_input_plain(structure=structure, input_list=history_list)

                if isinstance(tool_input, str):
                    tool_input = strip_markdown_fences(tool_input)
                    log.info("the tool input is", tool_input=tool_input)
                    tool_input = json.loads(tool_input)

                msg_parts = [a2a.DataPart(data=tool_input)]

                a2a_msg = a2a.Message(
                    role="user",
                    messageId=standard_msg.id or uuid4().hex,
                    taskId=a2a_task_id,
                    parts=msg_parts,
                    metadata={
                        "telex_user_id": standard_msg.user_id,
                        "telex_channel_id": standard_msg.channel_id,
                        "org_id": standard_msg.org_id,
                    },
                )

                webhook_url = URLManager.get_workflow_webhook_url(
                    self.config.app_env, execution_id
                )
                log.info("agent id", agent_id=standard_msg.agent_id)
                api_key_fetch = self.db_service.fetch_single_row(
                    fetch_api_key_from_agent_id, params=(standard_msg.agent_id,)
                )

                send_msg_obj = a2a.SendMessageRequest(
                    params=a2a.MessageSendParams(
                        message=a2a_msg,
                        configuration=a2a.MessageSendConfiguration(
                            acceptedOutputModes=[
                                "text/plain",
                                "image/png",
                                "image/jpg",
                            ],
                            pushNotificationConfig=a2a.PushNotificationConfig(
                                url=webhook_url,
                                authentication=a2a.PushNotificationAuthenticationInfo(
                                    credentials=api_key_fetch.get("api_key", None),
                                    schemes=["TelexApiKey"],
                                ),
                            ),
                            blocking=False,
                        ),
                    )
                )

                res = self.http_client.post(
                    current_node.parameters.url, json=send_msg_obj.model_dump()
                )

                if res.ok:
                    a2a_response = a2a.SendMessageResponse.model_validate(res.json())

                    standard_msg = (
                        self.response_manager.preload_standard_msg_with_a2a_parts(
                            a2a_response, standard_msg, reset_existing_content=True
                        )
                    )

                    # Update workflow execution in DB
                    workflow_update = (
                        self.response_manager.get_workflow_update_from_a2a_response(
                            a2a_response=a2a_response,
                            workflow_tree=workflow_tree,
                        )
                    )

                    with self.db_service.get_session() as session:
                        workflow_execution: WorkflowExecution = session.get(
                            WorkflowExecution, execution_id
                        )
                        workflow_execution.a2a_task_id = (
                            workflow_update.current_a2a_task_id
                        )
                        if workflow_update.new_workflow_status:
                            workflow_execution.status = (
                                workflow_update.new_workflow_status
                            )
                        if workflow_update.next_step_name:
                            workflow_execution.current_step_name = (
                                workflow_update.next_step_name
                            )
                        session.commit()
                else:
                    log.warning(
                        "Agent request failed",
                        status_code=res.status_code,
                        response_text=res.text,
                    )

            # 5. Send skill output (if any)
            if standard_msg.message:
                thread_id = uuid4().__str__()
                try:
                    await self.centrifuge_service.connect(standard_msg.channel_id)
                    full_msg = standard_msg.message
                    async for char in iterated_string(full_msg):
                        standard_msg.message = char
                        await self.centrifuge_service.send_dm_message(standard_msg=standard_msg, thread_id=thread_id)
                        
                    standard_msg.message = full_msg
                    standard_msg.thread_id = thread_id
                    self.response_manager.message_sender.send_to_dm_channel(standard_msg)
                except Exception as e:
                    log.error("An error occured", error=str(e))
                finally:
                    await self.centrifuge_service.disconnect()

            # 6. Move to next node if children exist
            if current_node.children:
                current_node = current_node.children[0]
            else:
                break

        return "[Executor]: Completed workflow execution"

    def fetch_next_execution(self):
        rows_to_be_queued = self.db_service.fetch_rows(queue_pending_scheduled_tasks)
