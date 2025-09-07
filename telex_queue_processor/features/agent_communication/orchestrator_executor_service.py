# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from typing import Any, Optional
import json
import copy
from uuid import uuid4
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
    WorkflowExecution,
    WorkflowExecutionStatus,
)
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.models.integrations import TelexAgent
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.queries.integrations import fetch_api_key_from_agent_id
from telex_queue_processor.queries.workflows import queue_pending_scheduled_tasks, get_flaky_skill_config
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
        if self.node_id: details.append(f"node_id={self.node_id}")
        if self.url: details.append(f"url={self.url}")
        if self.status_code: details.append(f"status={self.status_code}")
        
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
    current_node: Any
    a2a_task_id: str
    skill_output: str = ""


class WorkflowExecutionStateManager:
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
                raise ValueError(f"No workflow execution found with id {self.context.execution_id}")
            
            # Handle terminal states
            if workflow_execution.status == WorkflowExecutionStatus.completed:
                self._send_terminal_message("<i>Workflow Execution complete. Trigger a new one.</i>")
                return workflow_execution
                
            if workflow_execution.status == WorkflowExecutionStatus.failed:
                self._send_terminal_message("<i>Workflow Execution failed. Trigger a new one.</i>")
                return workflow_execution
            
            # Update context with current state
            self.context.a2a_task_id = workflow_execution.a2a_task_id
            
            # Mark as running
            workflow_execution.status = WorkflowExecutionStatus.running
            returned_workflow_execution = copy.deepcopy(workflow_execution)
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
            message=self.context.skill_output if self.context.skill_output else self.context.standard_msg.message,
        )


class MCPNodeExecutor:
    """Handles execution of MCP nodes"""
    
    def __init__(self, context: WorkflowExecutionContext):
        self.context = context
    
    def execute(self) -> str:
        """Execute MCP node and return output"""
        self.context.mcp_client.connect_streamable(self.context.current_node.parameters.server_url)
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
        tool_input = self._prepare_tool_input()
        a2a_message = self._create_a2a_message(tool_input)
        send_request = self._create_send_request(a2a_message)
        
        response = self.context.http_client.post(
            self.context.current_node.parameters.url, 
            json=send_request.model_dump()
        )
        
        log.info("response is", status_code=response.status_code, text=response.text, type=type(response.text))
        
        if not response.ok:
            log.warning(
                "Agent request failed",
                status_code=response.status_code,
                response_text=response.text,
            )
        
        if not response.text or response.text == 'null':
            # let the agent know that we could not complete the A2A request
            self.context.standard_msg.message = f"Sorry, I could not complete the request to the {self.context.current_node.name} in your workflow"
            return

        self._process_a2a_response(response.json())
    
    def _prepare_tool_input(self) -> dict[str, Any]:
        """Prepare tool input from node settings and history"""
        structure = self._get_node_settings()
        tool_input = self._extract_tool_input_from_conversation(structure)
        
        if isinstance(tool_input, str):
            tool_input = strip_markdown_fences(tool_input)
            log.info("the tool input is", tool_input=tool_input)
            tool_input = json.loads(tool_input)
        
        return tool_input
    
    def _get_node_settings(self) -> dict[str, Any]:
        """Get node configuration settings"""
        row = self.context.db_service.fetch_single_row(
            query=get_flaky_skill_config, 
            params=(self.context.standard_msg.agent_id,)
        )
        config = row.get("config")
        
        if isinstance(config, memoryview):
            return dict()
        
        return config or dict()
    
    def _extract_tool_input_from_conversation(self, structure: dict[str, Any]) -> dict[str, Any]:
        """Extract tool input using LLM from conversation history"""
        input_list = [{"role": "system", "content": "json"}]
        input_list.extend(self.context.history_list)
        
        stringified_structure = json.dumps(structure)
        
        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_function_calls_model,
            input=input_list,
            text={"format": {"type": "json_object"}},
            instructions=f"""
            Fill up this object: {stringified_structure} with values from the conversation.
            
            Only fill up the values where from_conversation is true. 
            Leave values you are unsure of empty.
            """,
        )
        
        if response.output and response.output[0].content:
            return response.output[0].content[0].text
        
        return dict()
    
    def _create_a2a_message(self, tool_input: dict[str, Any]) -> a2a.Message:
        """Create A2A message with tool input"""
        msg_parts = [a2a.DataPart(data=tool_input)] if tool_input else [a2a.DataPart(data=dict())]
        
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
            fetch_api_key_from_agent_id, params=(self.context.standard_msg.agent_id,)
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
    
    def _process_a2a_response(self, response_json: dict[str, Any]):
        """Process A2A response and update context"""
        a2a_response = a2a.SendMessageResponse.model_validate(response_json)
        
        self.context.standard_msg = (
            self.context.response_manager.preload_standard_msg_with_a2a_parts(
                a2a_response, self.context.standard_msg, reset_existing_content=True
            )
        )
        
        workflow_update = (
            self.context.response_manager.get_workflow_update_from_a2a_response(
                a2a_response=a2a_response,
                workflow_tree=self.context.workflow_tree,
            )
        )
        
        state_manager = WorkflowExecutionStateManager(self.context)
        state_manager.update_workflow_execution(workflow_update)


class MessageOutputHandler:
    """Handles sending messages and streaming output"""
    
    def __init__(self, context: WorkflowExecutionContext):
        self.context = context
    
    async def send_skill_output(self):
        """Send skill output with streaming if available"""
        if not self.context.standard_msg.message:
            return
        
        thread_id = uuid4().__str__()
        try:
            await self.context.centrifuge_service.connect(self.context.standard_msg.channel_id)
            full_msg = self.context.standard_msg.message
            
            async for char in iterated_string(full_msg):
                self.context.standard_msg.message = char
                await self.context.centrifuge_service.send_dm_message(
                    standard_msg=self.context.standard_msg, 
                    thread_id=thread_id
                )
            
            self.context.standard_msg.message = full_msg
            self.context.standard_msg.thread_id = thread_id
            self.context.response_manager.message_sender.send_to_dm_channel(self.context.standard_msg)
            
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
    
    async def execute_current_node(self):
        """Execute the current node based on its type"""
        if self.context.current_node.is_trigger_node:
            self.context.workflow_tree.move_to_next_node()
            
        elif self.context.current_node.is_n8n_llm_node:
            self.context.skill_output = self.llm_executor.execute()
            
        elif self.context.current_node.is_mcp_node:
            self.context.skill_output = self.mcp_executor.execute()
            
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

    def extract_to_a2a_parts(self, standard_msg: TelexStandardFormatModel) -> list[a2a.Part]:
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
        state_manager = WorkflowExecutionStateManager(context)
        workflow_execution = state_manager.initialize_execution_state()

        # Set up workflow tree and current node
        context.workflow_tree = WorkflowTree(context.workflow, current_node_name=workflow_execution.current_step_name)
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
                context.current_node = context.current_node.children[0]
            else:
                break
        
        return "[Executor]: Completed workflow execution"
    
    def _create_execution_context(
        self, 
        execution_id: str, 
        workflow: dict[str, Any], 
        standard_msg: dict[str, Any], 
        history_list: list[dict[str, Any]]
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
            current_node=None,   # Will be set later
            a2a_task_id="",      # Will be set from DB
        )

    def fetch_next_execution(self):
        """Fetch next pending execution from queue"""
        return self.db_service.fetch_rows(queue_pending_scheduled_tasks)