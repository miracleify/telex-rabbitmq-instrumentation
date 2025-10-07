# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from pprint import pprint
import sys, re
from typing import Any, Optional
import json
import copy
from uuid import uuid4
from sqlmodel import select, update
from dataclasses import dataclass, field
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
    ParamsCheck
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

N8N_NODE_EXECUTOR_URL = "https://agents.telex.im/n8n-node-executor"
data_paths_for_nodes = {
    "n8n/n8n-nodes-pirate-weather.pirateWeather": ["json", "currently", "summary"],
    "n8n/n8n-nodes-text-manipulation.textManipulation": ["json", "processed"],
}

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
    previous_node: Optional[WorkflowNode] = None
    skill_output: str = ""
    should_exit: bool = False
    node_outputs: dict[str, Any] = field(default_factory=dict)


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
    """Handles execution of N8N nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self):
        """Execute N8N node and update context"""
        log.info("Executing N8N node ", NODE_NAME=self.context.current_node.name)

        node_params = self._prepare_node_input()
        
        a2a_message = self._create_n8n_a2a_message(node_params)
        send_request = self._create_send_request(a2a_message)
        log.info("N8N A2A request")
        pprint(send_request.model_dump(mode="json"))

        LoggingManager.workflow_log_entry(
            self.context.standard_msg.channel_id,
            self.context.execution_id,
            label="n8n_a2a_request",
            agent=None,
            data=send_request.model_dump(),
        )

        response = self.context.http_client.post(
            N8N_NODE_EXECUTOR_URL, json=send_request.model_dump()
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

        # save the node output to the workflow execution context column in the db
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
                "node": self.context.current_node.id,
                "value": actual_response,
            }

            if current_val:
                current_val.extend([new_entry])
            else:
                workflow_execution.context = [new_entry]

            session.commit()

    def _prepare_node_input(self) -> dict:
        """Prepare node input from node parameters, properties and conversation history and workflow context :-("""
        # New flow
        # First AI call to figure out if the parameters and the users request are the same
        # Second call, if the either build a new parameters object or populate the initial one with user values.

        node_parameters = self._get_node_parameters_and_properties()

        params = {}

        # Optionally inspect placeholders before execution
        placeholders = self.find_placeholders_in_node(self.context.current_node.model_dump())

        if placeholders:
            print(f"  Found placeholders: {placeholders}")
        else:
            log.info("No placeholders found.")
        

        # Get the previous node’s output (if any)
        previous_node = self.context.previous_node
        previous_output = self.context.node_outputs.get(previous_node.id) if previous_node else None

        # Resolve expressions inside parameters
        processed_params = self.resolve_expressions(
            node_parameters, previous_output, None
        )

        print(f"  Resolved parameters:")
        pprint(processed_params)

        # parameters_check: ParamsCheck = self._check_if_user_request_matches_parameters(node_properties, node_parameters)


        # if parameters_check.should_change_parameters:
        #     #call function to dynamically build parameters
        #     params = self._build_new_node_params(node_properties=node_properties, former_node_params=node_parameters)
        # else:
            #populate the existing parameters with relevant values

        params = self._populate_existing_params(node_parameters=processed_params)

        return params


    # def _get_node_parameters_and_properties(self) -> N8nNodeConfigList:
    #     """Get node parameters along with the node properties."""


        # later we'd be using the skill identifier to get properties, that doesnt sound right. commenting out for now...
        # skill_row = self.context.db_service.fetch_single_row(
        #     query=workflow_queries.get_skill_properties_and_parameters,
        #     params=(
        #         self.context.current_node.id,
        #         self.context.standard_msg.agent_id,
        #     ),
        # )

        # log.info("node id, agent id", node_id=[self.context.current_node.id, self.context.standard_msg.agent_id])
        # log.info("Fetched node properties", properties_row=properties_row)

        # requires_extra_input: bool = False
        # properties_config = skill_row.get("config")
        # parameters_config = skill_row.get("parameters")

        # if parameters_config and len(parameters_config) > 0:
        #     parameters_config = parameters_config[0]
        # else:
        #     parameters_config = {}

        #CHECK IF CREDENTIALS ARE PRESENT
        # if properties_config and parameters_config:
        #     for prop in properties_config:
        #         if prop.get("name", None) == "credentials":
                    
        #             credentials = prop.get("default", None)

        #             if not credentials and prop.get("required") == True:
        #                 log.error("N8N Node credentials are required but not set in properties")

        #                 # let the user know that we need credentials for the N8n node
        #                 self.context.standard_msg.message = f"Credentials are required but not set for the {self.context.current_node.name} skill in your workflow. Please set your credentials to continue"
        #                 self.context.should_exit = True
        #                 requires_extra_input = True

        #                 return parameters_config, N8nNodeConfigList(config_list=properties_config), requires_extra_input
                        

        # log.info("This is the config: ", config=config)

        # pprint(parameters_config)

        # return parameters_config, N8nNodeConfigList(config_list=properties_config), requires_extra_input
    

    def _get_node_parameters_and_properties(self) -> dict:
        """Get node parameters"""

        #now getting these from the workflow json
        node_parameters = self.context.current_node.parameters.model_dump()
        pprint(node_parameters)

        return node_parameters
    

    def _build_new_node_params(self, node_properties, former_node_params)-> dict[str, Any]:
        """Dynamically build n8n node parameters from conversation history or context"""
        
        # log.info("Node parameters json", node_params=former_node_params)

        system_prompt = f"""
            You are an n8n parameter constructor that dynamically builds a parameters object by adapting 
            the existing structure to support the user's intended operation.

            ## CONTEXT
            The existing parameters object doesn't match the user's intent. Use its structure as a 
            foundation but modify the operation, values, and schema to properly support their desired operation.

            ## INPUT DATA
            CONVERSATION HISTORY:
            {self.context.history_list}

            N8N NODE PROPERTIES:
            {node_properties.to_json()}

            CURRENT PARAMETERS STRUCTURE:
            {former_node_params}

            ## TASK
            Adapt the existing parameters structure to create a new object that enables the user's intended operation, 
            using the current structure as a structural template and the node properties as reference for information about other operations.

            ## CONSTRUCTION APPROACH

            ### 1. ANALYZE EXISTING STRUCTURE
            - Examine the current parameter schema and field organization
            - Identify which structural elements can be reused
            - Note the general pattern and nesting levels

            ### 2. IDENTIFY REQUIRED CHANGES
            - Determine the correct operation for user intent
            - Identify which parameters need different values
            - Find which new parameters must be added
            - Decide which existing parameters should be removed

            ### 3. STRUCTURAL ADAPTATION
            - **Keep compatible structure**: Maintain organization that works for the target operation
            - **Modify operation/resource**: Change to match user intent
            - **Update field values**: Replace with conversation-derived values
            - **Add missing fields**: Include any parameters required by the new operation
            - **Remove incompatible fields**: Drop parameters not supported by target operation

            ### 4. INTELLIGENT PRESERVATION
            - Preserve structural patterns that work for the target operation
            - Keep nested object organization where applicable
            - Maintain array structures if they suit the new operation
            - Retain compatible configuration sections

            ## ADAPTATION RULES

            ### STRUCTURE REUSE
            - Use the same nesting levels where possible
            - Keep field groupings that make sense for the new operation
            - Preserve object/array patterns that work

            ### OPERATION SWITCHING
            - Change resource/operation fields to match user intent
            - Update method/action parameters as needed
            - Modify endpoint or request type if applicable

            ### VALUE UPDATING
            - Replace all values with conversation-appropriate data
            - Convert formats as needed (city → coordinates, etc.)
            - Update nested object values while preserving structure

            ## EXAMPLE TRANSFORMATION
            FROM: {{"resource": "timeMachine", "latitude": 6.5244, ...}}
            TO:   {{"resource": "forecast", "latitude": 6.5244, ...}}  # Keep structure, change operation

            ## OUTPUT REQUIREMENTS
            - Adapt existing structure to new operation requirements
            - Update all values based on conversation context
            - Ensure compatibility with target operation from node properties
            - Maintain structural elegance of the original where possible

            ## RESPONSE FORMAT
            Return only valid JSON with no additional text
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            instructions=system_prompt,
        )


        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)
        # log.info("DYNAMICALLY BUILT node PARAMS", dynamic_node_params=stripped_ai_response)

        try:
            json_form = json.loads(stripped_ai_response)
            log.info("DYNAMICALLY BUILT node PARAMS", json_node_params=json_form)
            return json_form

        except json.JSONDecodeError as e:
            log.info("And the error is: ", err=e)
            pass


    def _populate_existing_params(
        self, node_parameters: dict
    ) -> dict[str, Any]:
        """Populate n8n node parameters with input from conversation history or context"""
        
        log.info("Node parameters json", node_params=node_parameters)

        system_prompt = f"""
            You are an n8n parameter populator. Given a parameter schema object, fill in values that can be derived from the conversation history.

            ## PARAMETER SCHEMA
            {node_parameters}

            ## CONVERSATION HISTORY
            {self.context.history_list}

            ## INSTRUCTIONS

            ### 1. PARAMETER ANALYSIS
            - Examine each field in the schema, including nested objects and arrays
            - Identify which parameters can be populated from conversation context
            - Handle both simple fields (strings, numbers) and complex nested structures

            ### 2. VALUE DERIVATION RULES
            - **Direct Mapping**: Use explicit values mentioned by the user
            - **Intelligent Conversion**: Convert related information (e.g., city → lat/lng coordinates)
            - **Context Inference**: Derive values from user intent and context
            - **Preserve Structure**: Maintain the exact schema structure and data types

            ### 3. PRIORITY RULES
            - Prioritize the most recent conversation entries
            - More specific/recent information overrides older/general information
            - Handle conflicting requests by prioritizing recency: if the user has made multiple different requests or provided different data inputs throughout the conversation, 
            focus exclusively on their most recent request and ignore any earlier conflicting instructions or data
            - Preserve existing values unless user explicitly requests changes

            ### 4. HANDLING COMPLEX STRUCTURES
            - For nested objects: populate individual fields while preserving structure
            - For arrays: add/modify array items as needed based on user input
            - For conditional fields: only populate if user intent supports that configuration

            ### 5. EXAMPLES OF INTELLIGENT CONVERSION
            - City name → latitude/longitude coordinates
            - Relative time ("tomorrow") → specific timestamps
            - Natural language → appropriate enum values
            - User descriptions → technical parameter names

            ## OUTPUT REQUIREMENTS
            - Return the COMPLETE parameter object with all original structure intact
            - Update only fields that can be derived from conversation
            - Maintain exact data types (strings, numbers, booleans, arrays, objects)
            - Preserve any existing values not mentioned in conversation

            ## RESPONSE FORMAT
            Return only valid JSON with no additional text:
            ```json
            {json.dumps(node_parameters)}
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=self.context.history_list,
            instructions=system_prompt,
        )


        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)
        # log.info("POPULATED node PARAMS", populated_node_settings=stripped_ai_response)

        try:
            json_form = json.loads(stripped_ai_response)
            # log.info("POPULATED node input", populated_node_settings=response.output)
            return json_form

        except json.JSONDecodeError as e:
            log.info("And the error is: ", err=e)
            pass


    def _check_if_user_request_matches_parameters(
        self, node_properties:  N8nNodeConfigList, node_parameters: dict
    )-> ParamsCheck:

        system_prompt = f"""
            You are an n8n operation matcher that analyzes conversation context to determine if a user's intent can be achieved using 
            the STRUCTURE and KEYS of the current parameters object, ignoring all parameter values.

            ## CONTEXT
            - N8N NODE PROPERTIES: Available operations for this node
            - CURRENT PARAMETERS: Current parameter structure (keys only - values will be populated separately)
            - CONVERSATION HISTORY: User's messages showing their intent

            ## INPUT DATA
            CONVERSATION HISTORY:
            {self.context.history_list}

            N8N NODE PROPERTIES:
            {node_properties.to_json()}

            CURRENT PARAMETERS OBJECT:
            {node_parameters}

            ## TASK
            Analyze user intent and determine if the KEYS and STRUCTURE in the current parameters can support the user's desired outcome. 
            COMPLETELY IGNORE all parameter values - focus only on whether the right fields/keys exist.

            ## ANALYSIS APPROACH

            ### DECLARATIVE NODES (HTTP Request, Database, API nodes, etc.)
            - Check if the parameter structure supports the user's intended operation
            - Verify required keys exist for the operation (ignore their current values)
            - Example: For weather data, check if latitude/longitude keys exist (not their values)

            ### PROGRAMMATIC NODES (Code, Function, Set, etc.)
            - Assess if parameter structure can achieve user's transformation goal
            - Check if necessary configuration keys are present

            ## ANALYSIS STEPS
            1. **Identify User Intent**: What specific outcome does the user want?
            2. **Check Parameter Structure**: Do the current parameter keys support this intent?
            3. **Ignore All Values**: Do not evaluate whether current values are correct - only check if the right keys exist
            4. **Match to Operations**: Identify which operation from properties matches the user's intent

            ## KEY PRINCIPLE
            **VALUES DON'T MATTER** - they will be populated later. Only evaluate:
            - Presence of required parameter keys
            - Parameter structure compatibility with user intent
            - Whether the current schema can support the desired operation

            ## DECISION LOGIC
            - `should_change_parameters = false`: Current parameter structure has the right keys for user intent
            - `should_change_parameters = true`: Need different parameter structure/keys or different operation

            ## OUTPUT FORMAT
            Return only valid JSON:
            ```json
            {{
                "should_change_parameters": boolean,
                "reason_for_changing_parameters": "explain based on structure/keys only, not values" | null,
                "operation": "operation_name_from_properties"
            }}

            CRITICAL RULE
            Never mention specific parameter values in your reasoning. Focus only on parameter structure and key availability.
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_model_for_n8n,
            input=self.context.history_list,
            instructions=system_prompt,
        )

        # log.info("AI MATCH PARAMS RESPONSE: ", response=response.output)


        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)

        try:
            json_form = json.loads(stripped_ai_response)
            log.info("AI MATCH PARAMS RESPONSE: ", response=json_form)
            return ParamsCheck.model_validate(json_form)

        except json.JSONDecodeError:
            pass

        return
    

    def _create_n8n_a2a_message(
        self, populated_node_parameters: dict
    ) -> a2a.Message:
        """Create A2A message for the n8n node with the processed node input"""

        node_name = self.context.current_node.type
        node_name = node_name.split('/')[1] if '/' in node_name else node_name
        log.info("n8n node name: ", name=node_name)

        # The n8n node executor is actually expecting 3 parts

        # 1. A text part containing the node name
        node_name_part = a2a.TextPart(text=f"{node_name}.js", metadata={"name": "node_name"})

        # 2. A data part containing the raw user input
        previous_node_output = {}
        if self.context.node_outputs and self.context.previous_node:
            previous_node_output = self.context.node_outputs.get(self.context.previous_node.id, {})

        user_inputs = self._extract_raw_data_inputs_from_history(
            populated_node_parameters=populated_node_parameters, previous_node_output=previous_node_output
        )
        user_input_data = [{"json": {"data": user_input}} for user_input in user_inputs]
        user_input_part = a2a.DataPart(data=user_input_data, metadata={"name": "input"})

        log.info("Populated Node Parameters", populated_node_parameters=populated_node_parameters)

        # 3. A data part containing the AI populated parameters
        parameters_part = (
            a2a.DataPart(data=populated_node_parameters, metadata={"name": "parameters"})
        )

        msg_parts = [node_name_part, user_input_part, parameters_part]
        # log.info("Message parts", parts=msg_parts)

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
        self, populated_node_parameters: dict, previous_node_output: dict
    ) -> list[str]:
        """Raw data inputs refer to the particular text in the users message that the tool would actually process or operate on"""
        data_inputs = []

        prompt = f"""
            You are extracting raw data inputs for an n8n tool based on conversation context, populated tool parameters and the outputs from the previous node.

            ## CONTEXT
            The tool parameters have already been configured. Now you need to identify the specific content/data that this tool should process.

            ## INPUT DATA
            CONVERSATION HISTORY:
            {self.context.history_list}

            PREVIOUS NODE OUTPUTS:
            {previous_node_output}

            POPULATED TOOL PARAMETERS:
            {populated_node_parameters}

            ## TASK
            Extract the raw text/data from the populated parameters that this specific n8n tool should operate on, based on its configured parameters

            ## ANALYSIS STEPS
            1. **Understand Tool Operation**: Examine the populated parameters to determine exactly what this tool does
            2. **Identify Target Content**: Find the part of the populated parameters that matches the tool's expected input type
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
        """Process n8n A2A response and update context"""

        a2a_response = a2a.SendMessageResponse.model_validate(response_json)
        log.info("A2A RESPONSE AFTER: ", res=response_json)

        parts = a2a_response.result.artifacts[0].parts

        try:
            message = parts[0].data[0][0]

            # SAVE THE RAW NODE OUTPUT TO THE CONTEXT
            self.context.node_outputs[self.context.current_node.id] = message.get("json", message)

        except Exception as e:
            message = [part for part in parts]

            if len(message) > 0 and isinstance(message[0], dict):
                self.context.node_outputs[self.context.current_node.id] = message[0]
            else:
                self.context.node_outputs[self.context.current_node.id] = message

            log.error("A terrible error occurred: ", error=e)

        log.info("NODE OUTPUTS SO FAR: ")
        pprint(self.context.node_outputs)
        
        try:
            node_type = self.context.current_node.type
            data_path = data_paths_for_nodes.get(node_type, None)
            actual_result = message

            if data_path:
                for key in data_path:
                    actual_result = actual_result[key]
                    # if isinstance(actual_result, dict) and key in actual_result:
                    # else:
                    #     break
            
        except Exception as e:
            log.error("Error orrcured", error = str(e))
            new_part_message = a2a.TextPart(text="There was a problem parsing your response")

        if isinstance(actual_result, str):
            new_part_message = a2a.TextPart(text=actual_result)
        elif isinstance(actual_result, (dict, list)):
            new_part_message = a2a.DataPart(data=actual_result)
        else:
            # Convert other types to string
            new_part_message = a2a.TextPart(text=str(actual_result))

        log.info("Final message extracted from response: ", final_message=new_part_message)
        
        a2a_response.result.artifacts[0].parts = [new_part_message]


        self.context.standard_msg = (
            self.context.response_manager.preload_standard_msg_with_a2a_parts(
                a2a_response, self.context.standard_msg, reset_existing_content=True
            )
        )

        actual_response = self.context.standard_msg.message

        log.info("The actual A2A response message", response=actual_response)

        workflow_update = (
            self.context.response_manager.get_workflow_update_from_a2a_response(
                a2a_response=a2a_response,
                workflow_tree=self.context.workflow_tree,
            )
        )

        state_manager = WorkflowExecutionDBStateManager(self.context)
        state_manager.update_workflow_execution(workflow_update)

        return actual_response
    
    
    def find_placeholders_in_node(self, node):
        """
        Recursively scan a node’s parameters for placeholders like {{ $json.key }}.
        """
        placeholders = []

        def traverse(obj, path=None):
            if path is None:
                path = []

            if isinstance(obj, dict):
                for key, value in obj.items():
                    current_path = path + [key]
                    if isinstance(value, str) and "{{" in value:
                        match = re.search(r"\$json\.(\w+)", value)
                        placeholders.append({
                            "path": current_path,
                            "expression": value,
                            "field": match.group(1) if match else None
                        })
                    elif isinstance(value, (dict, list)):
                        traverse(value, current_path)
            elif isinstance(obj, list):
                for index, item in enumerate(obj):
                    traverse(item, path + [index])

        traverse(node.get("parameters", {}))
        return placeholders
    

    def resolve_expressions_old(self, params, previous_output=None, initial_input=None):
        """
        Replace {{ $json.key }} expressions with data from the previous node’s output.
        """
        params_str = json.dumps(params)

        def replacer(match):
            key = match.group(1)
            if previous_output and key in previous_output:
                return json.dumps(previous_output[key])
            return match.group(0)  # Keep original text if value not found

        resolved = re.sub(r"\{\{\s*\$json\.(\w+)\s*\}\}", replacer, params_str)

        return json.loads(resolved)
    


    def resolve_expressions(self, params, previous_output=None, initial_input=None):

        # PLACEHOLDER_RE = re.compile(r"\{\{\s*\$json\.(\w+)\s*\}\}")
        PLACEHOLDER_RE = re.compile(r"=?\{\{\s*\$json\.([\w.]+)\s*\}\}")

        def _resolve(obj):
            if isinstance(obj, dict):
                return {k: _resolve(v) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_resolve(v) for v in obj]
            if isinstance(obj, str):
                # If the whole string is exactly a single placeholder, return the actual value (preserve type)
                m_full = PLACEHOLDER_RE.fullmatch(obj.strip())
                if m_full:
                    key = m_full.group(1)
                    log.info("PREV OUTPUT AND KEY", previous_output=previous_output, key=key)
                    if previous_output and key in previous_output:
                        return previous_output[key]
                    return obj

                # Otherwise replace any placeholders embedded in this string.
                def repl(match):
                    key = match.group(1)
                    if previous_output and key in previous_output:
                        val = previous_output[key]
                        # If value is complex, insert its JSON text, else insert string form
                        return json.dumps(val) if isinstance(val, (dict, list)) else str(val)
                    return match.group(0)

                return PLACEHOLDER_RE.sub(repl, obj)

            # non-str scalar (int, float, None, bool): return as-is
            return obj

        return _resolve(params)



class MessageOutputHandler:
    """Handles sending messages and streaming output"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    async def send_skill_output(self):
        """Send skill output with streaming if available"""

        log.info("i'm actually getting here, The message is: ", message=self.context.standard_msg.message)

        if not self.context.standard_msg.message:
            return

        thread_id = uuid4().__str__()
        try:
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
        if context.previous_node:
            log.info("Previous node: ", node_name=context.previous_node.name)

        # Execute workflow nodes
        node_router = WorkflowNodeRouter(context)
        message_handler = MessageOutputHandler(context)

        while True:
            await node_router.execute_current_node()
            await message_handler.send_skill_output()

            if context.should_exit:
                log.info("Exiting for some reason... bye!")
                return

            # Move to next node if children exist
            if context.current_node.children:
                self._update_current_node(context)
            else:
                break

        return "[Executor]: Completed workflow execution"

    def _update_current_node(self, context):
        context.previous_node = context.current_node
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
