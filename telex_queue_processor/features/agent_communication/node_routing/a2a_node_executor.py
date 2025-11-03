from pprint import pprint
import requests
from typing import Any, Optional
import json
from uuid import uuid4
from sqlmodel import select
from telex_queue_processor.core.helpers import (
    URLManager,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.orchestrator import (
    FullNodesOutput,
    NodeConfigList,
    WorkflowExecution,
)
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.config.structlogging import log
import telex_queue_processor.queries.integrations as integration_queries
import telex_queue_processor.queries.workflows as workflow_queries
from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext
from ..state_management.workflow import WorkflowExecutionDBStateManager
from telex_queue_processor.services.jwt_service import JWTService
from telex_queue_processor.core.helpers_dir.logging_manager import LoggingManager

class A2ANodeExecutor:
    """Handles execution of A2A agent nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context
        self.flow_logger = LoggingManager(context.channel_id)

    def execute(self):
        """Execute A2A node and update context"""
        node_input = self._prepare_node_input()
        a2a_message = self._create_a2a_message(node_input, self.context.history_list)
        send_request = self._create_send_request(a2a_message)

        self.flow_logger.http_request_log(message="making A2A request with data", data=send_request.model_dump_json(exclude_none=True))
        log.info("Send request", s=send_request.model_dump_json(exclude_none=True))

        try:
            response = self.context.http_client.post(
                self.context.current_node.url,
                json=send_request.model_dump(exclude_none=True),
                timeout=60,
            )

        except requests.exceptions.Timeout:
            err_msg = f"A2A request to {self.context.current_node.url} timed out after 15 seconds. Try using webhooks."
            log.error(err_msg)
            self.flow_logger.error_log_entry(err_msg)
            self.context.standard_msg.message = (
                f"Sorry, the request to {self.context.current_node.name} timed out. Please try using webhooks for your responses."
            )
            return

        except requests.exceptions.RequestException as e:
            err_msg = f"A2A request to {self.context.current_node.url} failed: {repr(e)}"
            log.error(err_msg)
            self.flow_logger.error_log_entry(err_msg)
            self.context.standard_msg.message = (
                f"Sorry, I could not complete the request to {self.context.current_node.name} in your workflow."
            )
            return
    
        if not response.ok:
            err_msg = "A2A request failed"
            log.warning(
                err_msg,
                status_code=response.status_code,
                response_text=response.text,
            )
            self.flow_logger.error_log_entry(f"{err_msg} - status code: {response.status_code} - response_text: {response.text}")

        if not response.text or response.text == "null":
            # let the agent know that we could not complete the A2A request
            err_msg = f"Sorry, I could not complete the request to the {self.context.current_node.name} in your workflow"
            self.context.standard_msg.message = err_msg
            self.flow_logger.error_log_entry(err_msg)
            return

        self.flow_logger.http_response_log(message="Got response", data=response.json())

        actual_response = self._process_a2a_response(response.json())

        with self.context.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, self.context.execution_id
            )
            if not workflow_execution:
                raise ValueError(
                    f"No workflow execution found with id {self.context.execution_id}"
                )

            current_val = workflow_execution.context
            new_entry = {
                "node": self.context.current_node.name,
                "value": actual_response,
            }

            if current_val:
                current_val.extend([new_entry])
            else:
                workflow_execution.context = [new_entry]

            session.commit()

    def _prepare_node_input(self) -> list:
        """Prepare node input from node settings and history"""
        # structure = self._get_node_settings()
        # node_input = self._extract_node_input_from_conversation(structure)

        node_input = self._extract_raw_data_inputs_from_history()
        log.info("NODE INPUT", node_input=node_input)

        return node_input

    def _extract_raw_data_inputs_from_history(self) -> list[str]:
        """Raw data inputs refer to the particular text in the users message that the tool would actually process or operate on"""
        data_inputs = []

        prompt = f"""
            You are extracting raw data inputs for an a2a agent tool based on conversation context and the workflow being executed.

            ## CONTEXT
            The tool parameters have already been configured. Now you need to identify the specific content/data that this tool should process.

            ## INPUT DATA
            CONVERSATION HISTORY:
            {self.context.history_list}

            ## WORKFLOW DETAILS
            {self.context.workflow.name}
            {self.context.workflow.description}

            ## TASK
            Extract the raw text/data from the conversation history that this specific a2a tool should operate on, based on its workflow.

            ## ANALYSIS STEPS
            1. **Understand Tool Operation**: Examine the workflow details to determine exactly what this tool does
            2. **Identify Target Content**: Find the part of the conversation history that matches the tool's expected input type
            3. **Extract Raw Data**: Pull only the actual content to be processed (no instructions or metadata)
            4. **Handle Multiple Inputs**: If tool processes multiple data pieces, extract each separately

            ## EXTRACTION GUIDELINES

            ### WHAT TO EXTRACT
            - **Direct Content**: Specific text, data, or values user wants processed
            - **User-Generated**: Content created or provided by the user
            - **Operation-Relevant**: Data that matches what the configured tool actually processes

            ### WHAT TO EXCLUDE
            - **Instructions**: User commands about what to do with the data
            - **Context**: Background information or explanations
            - **Agent Responses**: AI-generated content or suggestions
            - **Metadata**: Information about the data rather than the data itself

            ## EXAMPLES BY TOOL TYPE
            - **Text Processing**: Extract the actual text to transform/analyze
            - **Data Transformation**: Extract raw data values, JSON objects, arrays
            - **API Operations**: Extract data payloads, query parameters
            - **Code Tools**: Extract actual code snippets, not descriptions
            - **Translation Tools**: Extract source text, not language preferences

            ## RESPONSE FORMAT
            Return only a JSON array where each element is raw data for processing:
            ```json
            ["raw_data_item_1", "raw_data_item_2", ...]
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            instructions=prompt,
        )

        # log.info("AI response is: ", ai_response=response.output)

        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            data_inputs = json.loads(stripped_ai_response)
            return data_inputs

        except json.JSONDecodeError:
            pass

    def _get_node_settings(self) -> NodeConfigList:
        """Get node configuration settings

        The db stores it as a list of values
        However, Idara implemented it as a dictionary
        Now this is bringing great confusion to my lowly brain
        """

        row = self.context.db_service.fetch_single_row(
            query=workflow_queries.get_skill_config,
            params=(
                self.context.current_node.id,
                self.context.standard_msg.agent_id,
            ),
        )

        config = row.get("config")

        log.info("This is the config: ", config=config)

        if not config:
            config = list()

        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                config = list()

        return NodeConfigList(config_list=config)

    def _extract_node_input_from_conversation(
        self, structure: NodeConfigList
    ) -> dict[str, Any]:
        """Extract tool input from conversation history or context"""
        # input_list = [{"role": "system", "content": "json"}]

        if structure.uses_previous_node_output:
            workflow_execution_nodes_context = []

            with self.context.db_service.get_session() as session:
                statement = select(WorkflowExecution).where(
                    WorkflowExecution.id == self.context.execution_id
                )
                workflow_execution = session.exec(statement).first()

                if workflow_execution.context:
                    workflow_execution_nodes_context = workflow_execution.context

            full_nodes_output = FullNodesOutput(
                context=workflow_execution_nodes_context
            )
            last_output = full_nodes_output.last_output.value
            structure.load_previous_output(last_output)

            return structure

        system_prompt = f"""
            You are given an object schema like the one below:
            
            {structure.to_json()} 
            
            Instructions:

            1. Fill in only the fields where "from_conversation": true using information provided in the conversation.
                - If the user provides a matching value, insert it into the "value" field.
                - If the "value_type" is "list", select the closest matching option from "value_options".
                - Keep "value" empty if the conversation does not provide the required information.
            2. Always return the full object with updated values.
            3. Give priority to the latest entries in the conversation
            """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            # text={"format": {"type": "json_object"}},
            instructions=system_prompt,
        )

        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            json_form = json.loads(stripped_ai_response)
            return NodeConfigList(config_list=json_form)

        except json.JSONDecodeError:
            pass

    def _create_a2a_message(self, node_input, history_list: Optional[list]) -> a2a.Message:
        """Create A2A message with tool input"""
        # Normalize node_input to a string
        if isinstance(node_input, list):
            # join list items into a single string (handles multi-item lists)
            text = " ".join(str(item) for item in node_input if item is not None)
        elif node_input is None:
            text = ""
        else:
            text = str(node_input)

        msg_parts = [a2a.TextPart(text=text)]

        if history_list:
            data_list_part = [a2a.TextPart(text=item.content) for item in history_list]
            data_part = a2a.DataPart(data=data_list_part)
            msg_parts.append(data_part)

        return a2a.Message(
            role="user",
            messageId=self.context.standard_msg.id or uuid4().hex,
            taskId=self.context.a2a_task_id,
            parts=msg_parts,
            metadata={
                "telex_user_id": self.context.standard_msg.user_id,
                "telex_channel_id": self.context.standard_msg.channel_id,
                "org_id": self.context.standard_msg.org_id,
            },
        )

    def _create_send_request(self, a2a_message: a2a.Message) -> a2a.SendMessageRequest:
        """Create A2A send message request"""
        webhook_url = URLManager.get_agent_push_notification_webhook_url(
            self.context.config.app_env, self.context.channel_id
        )

        jwt = JWTService.create_agent_token(
            agent_id=self.context.standard_msg.agent_id,
            secret=self.context.config.a2a_jwt_secret,
            expiry_in_seconds=self.context.config.a2a_jwt_expiry_in_seconds,
        )

        # Persist JWT in Redis using channel_id as key. Context is guaranteed to have a redis service.
        try:
            redis_client = self.context.redis_service
            channel_id = self.context.standard_msg.channel_id

            redis_key = f"a2a_jwt:{channel_id}"
            expiry = self.context.config.a2a_jwt_expiry_in_seconds

            try:
                redis_client.sadd(redis_key, jwt)
                redis_client.expire(redis_key, expiry)
            except AttributeError:
                try:
                    redis_client.sadd(redis_key, jwt)
                    redis_client.expire(redis_key, expiry)
                except Exception:
                    redis_client.sadd(redis_key, jwt)

            log.info("Added A2A JWT to redis set", key=redis_key, expiry=expiry)
        except Exception as e:
            log.warning("Failed to persist A2A JWT to redis", error=str(e))

        return a2a.SendMessageRequest(
            params=a2a.MessageSendParams(
                message=a2a_message,
                configuration=a2a.MessageSendConfiguration(
                    acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
                    pushNotificationConfig=a2a.PushNotificationConfig(
                        url=webhook_url,
                        token=jwt,
                        authentication=a2a.PushNotificationAuthenticationInfo(
                            schemes=["Bearer"],
                        ),
                    ),
                    blocking=False,
                ),
            )
        )

    def _process_a2a_response(self, response_json: dict[str, Any]) -> str:
        """Process A2A response and update context"""
        log.info("A2A RESPONSE: ", res=response_json)
        a2a_response = a2a.SendMessageResponse.model_validate(response_json)

        self.context.standard_msg = (
            self.context.response_manager.preload_standard_msg_with_a2a_parts(
                a2a_response, self.context.standard_msg, reset_existing_content=True
            )
        )

        actual_response = self.context.standard_msg.message

        workflow_update = (
            self.context.response_manager.get_workflow_update_from_a2a_response(
                a2a_response=a2a_response,
                workflow_tree=self.context.workflow_tree,
            )
        )

        state_manager = WorkflowExecutionDBStateManager(self.context)
        state_manager.update_workflow_execution(workflow_update)

        return actual_response


if __name__ == "__main__":
    from telex_queue_processor.config.app_config import config
    from telex_queue_processor.config.container import ServiceContainer
    from telex_queue_processor.models.integrations import TelexStandardFormatModel

    container = ServiceContainer(config)

    response_manager = container.get_response_manager_service()

    a2a_response = {
        "jsonrpc": "2.0",
        "id": "6983964c-a1af-42b0-b099-6e409c734755",
        "result": {
            "id": "c7f076dd-9684-4b03-8090-bcec9c29cf8f",
            "contextId": "10574788-3324-4390-96a4-16f7ad2a869f",
            "status": {
                "state": "completed",
                "timestamp": "2025-10-23T06:28:19.899Z",
                "message": {
                    "messageId": "203f9c7c-12b4-4c70-85b8-4c1eb7320e6c",
                    "role": "agent",
                    "parts": [
                        {
                            "kind": "text",
                            "text": "The temperature in Lagos is 26.4 degrees Celsius, but it feels like 32.1 degrees. The humidity is 91%, with overcast conditions and a wind speed of 5.9 m/s.\n",
                        }
                    ],
                    "kind": "message",
                },
            },
            "artifacts": [],
            "history": [
                {
                    "kind": "message",
                    "role": "user",
                    "parts": [
                        {"kind": "text", "text": "Lagos State, Nigeria temperature"}
                    ],
                    "messageId": "378f645f37a64f2e883a583ffe27d545",
                }
            ],
            "kind": "task",
        },
    }

    send_msg_response = a2a.SendMessageResponse.model_validate(a2a_response)
    standard_msg = TelexStandardFormatModel(message="")
    response_manager.preload_standard_msg_with_a2a_parts(
        send_msg_response, standard_msg
    )

    print(standard_msg)
