# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
import sys
from typing import Any, Optional
import json
import copy
from uuid import uuid4
from sqlmodel import select, update
from dataclasses import dataclass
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
    NodeConfig,
    FullNodesOutput,
    NodeConfigList,
    N8nNodeConfigList,
    WorkflowNode,
    WorkflowExecution,
    WorkflowExecutionStatus,
)
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.models.integrations import TelexAgent
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.config.structlogging import log
import telex_queue_processor.queries.integrations as integration_queries
import telex_queue_processor.queries.workflows as workflow_queries
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.core.types.llm_types import (
    OpenAIConversationStructure,
    OpenAIConversationList,
)
from telex_queue_processor.utils.async_utils import iterated_string
from telex_queue_processor.services.centrifuge_service import CentrifugeService
from ...services.mcp_service import MCPClient


class AgentCommunicationError(Exception):
    """Base exception for agent communication errors"""

    pass


class A2AResponseError(AgentCommunicationError):
    """Raised when A2A agent call fails or returns empty response"""

    def __init__(self, message, *, node_id=None, url=None, status_code=None):
        super().__init__(message)
        self.node_id = node_id
        self.url = url
        self.status_code = status_code

    def __str__(self):
        details = []
        if self.node_id:
            details.append(f"node_id={self.node_id}")
        if self.url:
            details.append(f"url={self.url}")
        if self.status_code:
            details.append(f"status={self.status_code}")

        detail_str = f" ({', '.join(details)})" if details else ""
        return f"{super().__str__()}{detail_str}"


@dataclass
class WorkflowExecutionContext:
    """Shared context object passed between workflow execution components"""

    # Services
    http_client: HttpClient
    db_service: DatabaseService
    response_manager: ResponseManager
    llm_service: LLMService
    pika_service: PikaService
    centrifuge_service: Optional[CentrifugeService]
    mcp_client: MCPClient
    config: AppConfig
    logger: Any

    # Execution state
    execution_id: str
    workflow: Workflow
    standard_msg: TelexStandardFormatModel
    history_list: list[dict[str, Any]]
    workflow_tree: WorkflowTree
    current_node: WorkflowNode
    a2a_task_id: str
    skill_output: str = ""
    should_exit: bool = False


class WorkflowExecutionDBStateManager:
    """Manages workflow execution state and database operations"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def initialize_execution_state(self) -> WorkflowExecution:
        """Initialize and validate workflow execution state"""
        returned_workflow_execution = None

        with self.context.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, self.context.execution_id
            )
            if not workflow_execution:
                raise ValueError(
                    f"No workflow execution found with id {self.context.execution_id}"
                )

            # Handle terminal states
            if workflow_execution.status == WorkflowExecutionStatus.completed:
                log.info("Workflow Execution complete. Trigger a new one")
                self.context.should_exit = True
                returned_workflow_execution = copy.deepcopy(workflow_execution)

            elif workflow_execution.status == WorkflowExecutionStatus.failed:
                log.info("Workflow Execution failed. Trigger a new one.")
                self.context.should_exit = True
                returned_workflow_execution = copy.deepcopy(workflow_execution)
            else:
                # Mark as running
                workflow_execution.status = WorkflowExecutionStatus.running
                returned_workflow_execution = copy.deepcopy(workflow_execution)

            # Update context with current state
            self.context.a2a_task_id = workflow_execution.a2a_task_id
            session.commit()

        return returned_workflow_execution

    def update_workflow_execution(self, workflow_update: Any):
        """Update workflow execution in database"""
        with self.context.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, self.context.execution_id
            )
            workflow_execution.a2a_task_id = workflow_update.current_a2a_task_id
            if workflow_update.new_workflow_status:
                workflow_execution.status = workflow_update.new_workflow_status
            if workflow_update.next_step_name:
                workflow_execution.current_step_name = workflow_update.next_step_name
            session.commit()

    def _send_terminal_message(self, message: str):
        """Send terminal state message"""
        self.context.standard_msg.message = message
        self.context.standard_msg.media = []
        return self.context.response_manager.message_sender.send_to_telex_channel_v2(
            self.context.standard_msg
        )


class LLMNodeExecutor:
    """Handles execution of LLM nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self) -> str:
        """Execute LLM node and return output"""
        return self.context.llm_service.message_model(
            model=self.context.current_node.parameters.modelId.value,
            existing_messages=self.context.current_node.parameters.messages.values,
            message=(
                self.context.skill_output
                if self.context.skill_output
                else self.context.standard_msg.message
            ),
        )


class MCPNodeExecutor:
    """Handles execution of MCP nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self) -> str:
        """Execute MCP node and return output"""
        self.context.mcp_client.connect_streamable(
            self.context.current_node.parameters.server_url
        )
        result = self.context.mcp_client.call_tool(
            self.context.current_node.parameters.tool_name,
            self.context.current_node.parameters.tool_params,
        )
        return self.context.mcp_client.tool_output_to_text(result)


class A2ANodeExecutor:
    """Handles execution of A2A agent nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self):
        """Execute A2A node and update context"""
        node_input = self._prepare_node_input()
        a2a_message = self._create_a2a_message(node_input)
        send_request = self._create_send_request(a2a_message)

        response = self.context.http_client.post(
            self.context.current_node.parameters.url, json=send_request.model_dump()
        )

        if not response.ok:
            log.warning(
                "A2A request failed",
                status_code=response.status_code,
                response_text=response.text,
            )

        if not response.text or response.text == "null":
            # let the agent know that we could not complete the A2A request
            self.context.standard_msg.message = f"Sorry, I could not complete the request to the {self.context.current_node.name} in your workflow"
            return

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

    def _prepare_node_input(self) -> NodeConfigList:
        """Prepare node input from node settings and history"""
        structure = self._get_node_settings()
        node_input = self._extract_node_input_from_conversation(structure)

        return node_input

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

    def _create_a2a_message(self, node_input: NodeConfigList) -> a2a.Message:
        """Create A2A message with tool input"""
        msg_parts = (
            [a2a.DataPart(data=node_input.to_dict())]
            if node_input
            else [a2a.DataPart(data=dict())]
        )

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
        webhook_url = URLManager.get_workflow_webhook_url(
            self.context.config.app_env, self.context.execution_id
        )

        api_key_fetch = self.context.db_service.fetch_single_row(
            integration_queries.fetch_api_key_from_agent_id,
            params=(self.context.standard_msg.agent_id,),
        )

        return a2a.SendMessageRequest(
            params=a2a.MessageSendParams(
                message=a2a_message,
                configuration=a2a.MessageSendConfiguration(
                    acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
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


class N8NNodeExecutor:
    """Handles execution of N8N agent nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self):
        """Execute N8N node and update context"""
        log.info("Executing N8N node ", NODE_NAME=self.context.current_node.name)
        tool_operation, node_input = self._prepare_node_input()
        a2a_message = self._create_n8n_a2a_message(node_input, tool_operation)
        send_request = self._create_send_request(a2a_message)

        LoggingManager.workflow_log_entry(
            self.context.standard_msg.channel_id,
            self.context.execution_id,
            label="n8n_a2a_request",
            agent=None,
            data=send_request.model_dump(),
        )

        response = self.context.http_client.post(
            self.context.current_node.parameters.url, json=send_request.model_dump()
        )

        if not response.ok:
            log.warning(
                "A2A request failed",
                status_code=response.status_code,
                response_text=response.text,
            )

        if not response.text or response.text == "null":
            # let the agent know that we could not complete the A2A request
            self.context.standard_msg.message = f"Sorry, I could not complete the request to the {self.context.current_node.name} in your workflow"
            return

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

    def _prepare_node_input(self) -> NodeConfigList:
        """Prepare node input from node settings and history"""
        node_settings_structure = self._get_node_settings()
        skills_list = self._get_subskills_list(node_settings_structure=node_settings_structure)
        tool_operation = self._decipher_operation_to_be_carried_out(skills_list=skills_list)
        # next step, trim the parameters based on the operation, forming the node settings input. 
        #  we'd use the tool operation to get the raw user data input
        trimmed_node_input = self._trim_node_settings(
            operation=tool_operation, node_settings=node_settings_structure
        )
        # node_input = self._extract_node_input_from_conversation(node_settings_structure)

        return tool_operation, trimmed_node_input

    def _get_node_settings(self) -> N8nNodeConfigList:
        """Get node configuration settings(or parameters since it's n8n)

        The db stores it as a list of values
        However, Idara implemented it as a dictionary
        Now this is bringing great confusion to my lowly brain - Shush
        """

        row = self.context.db_service.fetch_single_row(
            query=workflow_queries.get_skill_config,
            params=(
                self.context.current_node.id,
                self.context.standard_msg.agent_id,
            ),
        )

        config = row.get("config")

        # log.info("This is the config: ", config=config)

        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                config = list()

        return N8nNodeConfigList(config_list=config)
    
    def _get_subskills_list(
        self, node_settings_structure: N8nNodeConfigList
    ) -> list[str]:
        """
        Proof of concept for using AI to extract skills from the parameters. Will be done at the point of skill creation subsequently.
        """

        system_prompt = f"""
            You are analyzing n8n node parameter definitions to extract actionable operations.

            TASK: Find all actions this node can perform on input data from the JSON structure below.

            JSON STRUCTURE TO ANALYZE:
            {node_settings_structure.to_json()}

            WHAT TO LOOK FOR:

            1. OPERATION PARAMETERS:
            - Find JSON objects where "name" equals "operation" 
            - Look inside their "options" array
            - Extract the "value" field from each option (these are actions)
            - Also check "displayName" field as backup

            2. ACTION PARAMETERS:
            - Find JSON objects where "name" equals "action"
            - Look inside their "options" array  
            - Extract the "value" field from each option

            3. NESTED STRUCTURES:
            - Look inside "fixedCollection" and "collection" type parameters
            - Check nested "options" arrays for actions
            - Look for "routing.request.method" values (GET, POST, PUT, DELETE indicate actions)

            4. SPECIFIC JSON PATTERNS:
            ```json
            {{"name": "operation", "type": "options", "options": [{{"value": "create"}}, {{"value": "update"}}]}}
            ```
            Extract: ["create", "update"]

            IGNORE THESE:
            - Parameters with names like: "units", "language", "encoding", "format", "version"
            - Configuration options that don't perform actions
            - Display/UI related parameters

            OUTPUT FORMAT:
            Return ONLY a JSON array of action strings:
            ["action1", "action2", "action3"]

            If no actions found, return: []

            EXAMPLES:
            - If you find operation values: "create", "update", "delete" → ["create", "update", "delete"]  
            - If you find action values: "concat", "replace", "trim" → ["concat", "replace", "trim"]
            - If you find routing methods: POST, GET, DELETE → ["post", "get", "delete"]
        """

        response = self.context.llm_service.openai_client.chat.completions.create(
            model=self.context.config.openai_model_for_n8n,
            messages=[{"role": "system", "content": system_prompt}]
        )

        # log.info("AI RESPONSE: ", AI_RESPONSE=response.choices[0].message.content)

        final_text = None
        if response.choices and response.choices[0].message.content:
            final_text = response.choices[0].message.content

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            json_form = json.loads(stripped_ai_response)
            log.info("NODE OPERATIONS: ", node_operations=json_form)
            return json_form

        except json.JSONDecodeError:
            pass

    def _extract_node_input_from_conversation(
        self, node_settings_structure: NodeConfigList
    ) -> dict[str, Any]:
        """Extract n8n node input from conversation history or context"""

        # if the node gets its input from the previous node , get the context(containing the previous input) from
        # the workflow execution instance in the db and use it
        if node_settings_structure.uses_previous_node_output:
            workflow_execution_nodes_context = []

            with self.context.db_service.get_session() as session:
                statement = select(WorkflowExecution).where(
                    WorkflowExecution.id == self.context.execution_id
                )
                workflow_execution = session.exec(statement).first()

                if workflow_execution.context:
                    workflow_execution_nodes_context = workflow_execution.context

            combined_node_outputs = FullNodesOutput(
                context=workflow_execution_nodes_context
            )
            last_output = combined_node_outputs.last_output.value
            node_settings_structure.load_previous_output(last_output)

            return node_settings_structure
        
        log.info("Node settings structure json", node_settings=node_settings_structure.to_json())

        system_prompt = f"""
            You are given an object schema like the one below:
            
            {node_settings_structure.to_json()} 
            
            Instructions:

            1. Fill in only the fields where "from_conversation": true using information provided in the conversation.
                - If the user provides a matching value, insert it into the "value" field.
                - If the "value_type" is "list", select the closest matching option from "value_options".
                - Keep "value" empty if the conversation does not provide the required information.
            2. Always return the full object with updated values(if any).
            3. Give priority to the latest entries in the conversation
            """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            instructions=system_prompt,
        )

        log.info("Extracted node input", populated_node_settings=response.output)

        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            json_form = json.loads(stripped_ai_response)
            return NodeConfigList(config_list=json_form)

        except json.JSONDecodeError:
            pass

    def _decipher_operation_to_be_carried_out(
        self, skills_list:  list[str]
    ):
        # log.info("Node settings structure json", node_settings=node_settings_structure.to_json())

        system_prompt = f"""
            You are analyzing conversation context and a list of tool operations to determine which tool operation to execute.

            CONVERSATION HISTORY:
            {self.context.history_list}

            TOOL OPERATIONS:
            {skills_list}

            TASK:
            Identify which specific operation the user wants based on their most recent messages.

            ANALYSIS STEPS:
            1. Review the latest user messages to understand their intent
            2. Match the user's request to one of the available operations in the list
            3. Suggest a suitable operation if theres is no explicit intent

            IMPORTANT RULES:
            - Prioritize the most recent conversation entries
            - Exclude any operations that don't match the user's intent

            RESPONSE FORMAT:
            Return ONLY the selected operation as valid string, with no extra text.

            Selected operation:
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            instructions=system_prompt,
        )

        # log.info("AI RESPONSE: ", response=response.output)


        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)

        log.info("TOOL OPERATION: ", operation=stripped_ai_response)
        return stripped_ai_response
    
    def _trim_node_settings(
        self, operation: str, node_settings: N8nNodeConfigList
    ):
        system_prompt = f"""
            You are an n8n workflow automation expert. Your task is to aggressively filter node parameter definitions based on the selected operation.

            OBJECTIVE:
            Remove ALL parameters and nested options that are not directly relevant to the user's selected operation "{operation}".

            CRITICAL FILTERING RULES:
            1. ALWAYS KEEP: Parameters without 'displayOptions' (base parameters)
            2. REMOVE COMPLETELY: Any parameter where displayOptions.show does NOT include "{operation}"
            3. REMOVE COMPLETELY: Any nested options/values where displayOptions.show does NOT include "{operation}"
            4. DEEP FILTERING: Apply filtering recursively to ALL nested levels (options.values, fixedCollection.values, etc.)
            5. REMOVE OPTIONS ARRAYS: In option lists, remove individual options where the value doesn't match "{operation}"
            6. NO EXCEPTIONS: If a parameter/option isn't explicitly shown for "{operation}", remove it entirely

            SELECTED OPERATION: {operation}

            NODE PARAMETERS TO FILTER:
            {node_settings.to_json()}

            EXAMPLES OF WHAT TO REMOVE:
            - If operation is "concat", remove ALL actions except "concat" 
            - Remove entire nested parameter trees if their displayOptions don't match

            REQUIREMENTS:
            • Be extremely aggressive - when in doubt, remove the parameter
            • Apply filtering at ALL nesting levels, not just top level
            • Maintain JSON structure but drastically reduce content
            • Remove unused options from dropdown lists
            • The result should be minimal and focused only on "{operation}"

            OUTPUT:
            Return the heavily filtered JSON containing ONLY parameters directly needed for operation "{operation}".
        """

        response = self.context.llm_service.openai_client.chat.completions.create(
            model=self.context.config.openai_model_for_n8n,
            messages=[{"role": "system", "content": system_prompt}]
        )

        # log.info("TRIMMED NODE AI RESPONSE: ", AI_RESPONSE=response.choices[0].message.content)

        final_text = None
        if response.choices and response.choices[0].message.content:
            final_text = response.choices[0].message.content

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            json_form = json.loads(stripped_ai_response)
            log.info("TRIMMED NODE OPERATIONS: ", node_operations=json_form)
            return json_form

        except json.JSONDecodeError:
            pass

        return
    

    def _create_n8n_a2a_message(
        self, populated_node_parameters: N8nNodeConfigList, tool_operation: str
    ) -> a2a.Message:
        """Create A2A message for the n8n node with the processed node input"""

        node_name = self.context.current_node.parameters.n8n_node_name
        log.info("n8n node name: ", name=node_name)

        # The n8n node executor is actually expecting 3 parts

        # 1. A text part containing the node name
        node_name_part = a2a.TextPart(text=node_name, metadata={"name": "node_name"})

        # 2. A data part containing the raw user input
        # i actually think i should just write a function to extract this from the message history, maybe combine it with the other llm calls in future
        user_inputs = self._extract_raw_data_inputs_from_history(
            populated_node_parameters=populated_node_parameters, tool_operation=tool_operation
        )
        user_input_data = [{"json": {"data": user_input}} for user_input in user_inputs]
        user_input_part = a2a.DataPart(data=user_input_data, metadata={"name": "input"})

        # log.info("Populated Node Parameters", populated_node_parameters=populated_node_parameters)

        # 3. A data part containing the AI populated parameters
        parameters_part = (
            a2a.DataPart(data=populated_node_parameters, metadata={"name": "parameters"})
            # if populated_node_parameters
            # else a2a.DataPart(data=dict())
        )

        msg_parts = [node_name_part, user_input_part, parameters_part]
        log.info("Message parts", parts=msg_parts)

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

    def _extract_raw_data_inputs_from_history(
        self, populated_node_parameters: N8nNodeConfigList, tool_operation: str
    ) -> list[str]:
        """Raw data inputs refer to the particular text in the users message that the tool would actually process or operate on"""
        data_inputs = []

        prompt = f"""
            You are extracting raw data inputs that a tool will process based on conversation context, tool settings 
            and the tool operation to be carried out on the data.

            TASK: Identify the specific text/data from the user's messages that the tool should operate on.

            CONVERSATION HISTORY:
            {self.context.history_list}

            TOOL_OPERATION:
            {tool_operation}

            TOOL SETTINGS:
            {populated_node_parameters}

            INSTRUCTIONS:
            1. Analyze the tool settings to understand what type of operation this tool performs
            2. Look through the conversation history to find content that matches what this tool should process
            3. Extract only the raw text/data that the tool will directly operate on (not metadata, instructions, or context)
            4. Focus on user-provided content, not agent responses
            5. If the tool processes multiple pieces of data, include each as a separate array item

            EXAMPLES OF WHAT TO EXTRACT:
            - For a translation tool: the specific text to translate
            - For a summary tool: the content to summarize  
            - For a code analysis tool: the actual code snippets
            - For a data processing tool: the raw data values

            RESPONSE FORMAT: Return a JSON array of strings, where each string is raw data the tool should process.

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

    def _create_send_request(self, a2a_message: a2a.Message) -> a2a.SendMessageRequest:
        """Create A2A send message request"""
        webhook_url = URLManager.get_workflow_webhook_url(
            self.context.config.app_env, self.context.execution_id
        )

        api_key_fetch = self.context.db_service.fetch_single_row(
            integration_queries.fetch_api_key_from_agent_id,
            params=(self.context.standard_msg.agent_id,),
        )

        return a2a.SendMessageRequest(
            params=a2a.MessageSendParams(
                message=a2a_message,
                configuration=a2a.MessageSendConfiguration(
                    acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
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

    def _process_a2a_response(self, response_json: dict[str, Any]) -> str:
        """Process A2A response and update context"""
        log.info("A2A RESPONSE: ", res=response_json)
        a2a_response = a2a.SendMessageResponse.model_validate(response_json)
        log.info("A2A RESPONSE AFTER: ", res=response_json)

        # A VERY HACKY HACK
        # DONT TRY THIS AT HOME
        # VICRADON IS SENDING ME Weird FORMAT FROM THE NODE EXECUTOR, SO TILL THAT'S FIXED, HERE WE GO

        initial_artifacts = a2a_response.result.artifacts[0].parts

        message = initial_artifacts[0].data[0][0]["json"]["data"]
        new_part_message = a2a.TextPart(text=message)
        a2a_response.result.artifacts[0].parts = [new_part_message]

        self.context.standard_msg = (
            self.context.response_manager.preload_standard_msg_with_a2a_parts(
                a2a_response, self.context.standard_msg, reset_existing_content=True
            )
        )

        actual_response = self.context.standard_msg.message

        log.info("The aactual A2A response message", response=actual_response)

        workflow_update = (
            self.context.response_manager.get_workflow_update_from_a2a_response(
                a2a_response=a2a_response,
                workflow_tree=self.context.workflow_tree,
            )
        )

        state_manager = WorkflowExecutionDBStateManager(self.context)
        state_manager.update_workflow_execution(workflow_update)

        return actual_response


class MessageOutputHandler:
    """Handles sending messages and streaming output"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    async def send_skill_output(self):
        """Send skill output with streaming if available"""
        log.info("i'm actually getting here")
        log.info("The message is: ", message=self.context.standard_msg.message)

        if not self.context.standard_msg.message:
            return

        thread_id = uuid4().__str__()
        try:
            log.info("IM ALSO GETTING HERE")
            await self.context.centrifuge_service.connect(
                self.context.standard_msg.channel_id
            )
            full_msg = self.context.standard_msg.message

            async for char in iterated_string(full_msg):
                self.context.standard_msg.message = char
                await self.context.centrifuge_service.send_dm_message(
                    standard_msg=self.context.standard_msg, thread_id=thread_id
                )

            self.context.standard_msg.message = full_msg
            self.context.standard_msg.thread_id = thread_id
            self.context.response_manager.message_sender.send_to_dm_channel(
                self.context.standard_msg
            )

        except Exception as e:
            log.error("An error occurred", error=str(e))
        finally:
            await self.context.centrifuge_service.disconnect()


class WorkflowNodeRouter:
    """Routes execution to appropriate node executor"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context
        self.llm_executor = LLMNodeExecutor(context)
        self.mcp_executor = MCPNodeExecutor(context)
        self.a2a_executor = A2ANodeExecutor(context)
        self.n8n_executor = N8NNodeExecutor(context)

    async def execute_current_node(self):
        """Execute the current node based on its type"""
        if self.context.current_node.is_trigger_node:
            self.context.workflow_tree.move_to_next_node()

        elif self.context.current_node.is_n8n_llm_node:
            self.context.skill_output = self.llm_executor.execute()

        elif self.context.current_node.is_mcp_node:
            self.context.skill_output = self.mcp_executor.execute()

        elif self.context.current_node.is_n8n_node:
            self.context.skill_output = self.n8n_executor.execute()

        else:
            # A2A Agent execution
            self.a2a_executor.execute()


class OrchestratorExecutorService:
    """Main orchestrator service - now simplified and focused on coordination"""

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
        """Convert standard message to A2A parts format"""
        text_parts = [a2a.TextPart(text=standard_msg.message)]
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

    async def execute_workflow(
        self,
        execution_id: str,
        workflow: dict[str, Any],
        standard_msg: dict[str, Any],
        history_list: Optional[list[dict[str, Any]]] = [],
    ) -> str:
        """Main workflow execution method - now orchestrates components"""

        log.info("execute_workflow called", execution_id=execution_id)

        # Initialize context
        context = self._create_execution_context(
            execution_id, workflow, standard_msg, history_list or []
        )

        # Initialize workflow state
        state_manager = WorkflowExecutionDBStateManager(context)
        workflow_execution = state_manager.initialize_execution_state()

        if context.should_exit:
            log.info("Exiting early... bye!")
            return

        # Set up workflow tree and current node
        context.workflow_tree = WorkflowTree(
            context.workflow, current_node_name=workflow_execution.current_step_name
        )
        context.current_node = context.workflow_tree.current_node

        if context.current_node:
            log.info("Current node resolved", node_name=context.current_node.name)

        # Execute workflow nodes
        node_router = WorkflowNodeRouter(context)
        message_handler = MessageOutputHandler(context)

        while True:
            await node_router.execute_current_node()
            await message_handler.send_skill_output()

            # Move to next node if children exist
            if context.current_node.children:
                self._update_current_node(context)
            else:
                break

        return "[Executor]: Completed workflow execution"

    def _update_current_node(self, context):
        context.current_node = context.current_node.children[0]

        with self.db_service.get_session() as session:
            statement = (
                update(WorkflowExecution)
                .where(WorkflowExecution.id == context.execution_id)
                .values(current_step_name=context.current_node.name)
            )
            session.exec(statement)

    def _create_execution_context(
        self,
        execution_id: str,
        workflow: dict[str, Any],
        standard_msg: dict[str, Any],
        history_list: list[dict[str, Any]],
    ) -> WorkflowExecutionContext:
        """Create and populate execution context"""

        # Parse and validate inputs
        parsed_workflow = Workflow.model_validate(workflow)
        parsed_standard_msg = TelexStandardFormatModel.model_validate(standard_msg)
        parsed_history = list(OpenAIConversationList.model_validate(history_list))

        if not parsed_standard_msg.agent_id:
            raise Exception("No agent id attached to the message object, aborting...")

        return WorkflowExecutionContext(
            http_client=self.http_client,
            db_service=self.db_service,
            response_manager=self.response_manager,
            llm_service=self.llm_service,
            pika_service=self.pika_service,
            centrifuge_service=self.centrifuge_service,
            mcp_client=self.mcp_client,
            config=self.config,
            logger=self.logger,
            execution_id=execution_id,
            workflow=parsed_workflow,
            standard_msg=parsed_standard_msg,
            history_list=parsed_history,
            workflow_tree=None,  # Will be set later
            current_node=None,  # Will be set later
            a2a_task_id="",  # Will be set from DB
        )

    def fetch_next_execution(self):
        """Fetch next pending execution from queue"""
        return self.db_service.fetch_rows(
            workflow_queries.queue_pending_scheduled_tasks
        )


if __name__ == "__main__":
    from ignored.workflow_execution_input import execution_input
    from telex_queue_processor.config.app_config import config
    from telex_queue_processor.config.orchestrator_container import (
        OrchestratorServiceContainer,
    )

    container = OrchestratorServiceContainer(config)
    orchestrator_execution_service = container.get_orchestrator_executor_service()

    execution_id, workflow, standard_msg, history_list = execution_input

    context = orchestrator_execution_service._create_execution_context(
        execution_id, workflow, standard_msg, history_list or []
    )

    a2a_node_executor = A2ANodeExecutor(context)

    node_input = a2a_node_executor._get_node_settings()

    print(node_input)
    # a2a_msg = a2a_node_executor._create_a2a_message(node_input)
    # send_request = a2a_node_executor._create_send_request(a2a_msg)
