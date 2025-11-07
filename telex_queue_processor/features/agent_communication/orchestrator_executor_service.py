# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from typing import Any, Optional
from sqlmodel import update
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers import (
    ResponseManager,
)
from telex_queue_processor.services.http_client import HttpClient
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models.orchestrator import (
    Workflow,
    WorkflowExecution,
)
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.config.structlogging import log
import telex_queue_processor.queries.workflows as workflow_queries
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.core.types.llm_types import (
    OpenAIConversationList,
)
from telex_queue_processor.services.redis import RedisService
from telex_queue_processor.services.centrifuge_service import CentrifugeService

from telex_queue_processor.features.agent_communication.helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext
from ...services.mcp_service import MCPClient
from .state_management.workflow import WorkflowExecutionDBStateManager
from .node_routing.node_router import WorkflowNodeRouter
from .helper_classes.message_output_handler import MessageOutputHandler
from telex_queue_processor.core.helpers_dir.logging_manager import LoggingManager
from telex_queue_processor.core.helpers_dir.error_handlers import ErrorHandler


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
        redis_service: RedisService,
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
        self.redis_service = redis_service
        self.pika_service = pika_service
        self.logger = logger
        self.mcp_client = MCPClient()

        self.error_handler = ErrorHandler()
        self.flow_logger: LoggingManager = None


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

        log.info("Execution context created")


        # Initialize workflow state
        state_manager = WorkflowExecutionDBStateManager(context)
        workflow_execution = state_manager.initialize_execution_state()

        self.flow_logger = LoggingManager(workflow_execution.channel_id)

        if context.should_exit:
            self.flow_logger.workflow_already_completed()
            log.info("Exiting early... bye!")
            return
        
        self.flow_logger.generic_log_entry("Now running workflow")

        # Set up workflow tree and current node
        context.workflow_tree = WorkflowTree(
            context.workflow, current_node_name=workflow_execution.current_step_name
        )
        context.current_node = context.workflow_tree.current_node

        log.info("Current node", n=context.current_node)

        if not context.current_node:
            self.flow_logger.error_log_entry("Could not find any nodes in your workflow. Please ensure your workflow json is in the right format")
            return
        
        if context.current_node:
            log.info("Current node resolved", node_name=context.current_node.name)
        if context.previous_node:
            log.info("Previous node: ", node_name=context.previous_node.name)

        # Execute workflow nodes
        node_router = WorkflowNodeRouter(context)
        message_handler = MessageOutputHandler(context)

        while True:
            print(f"CURRENT STEP NAME: {context.current_node.name}")
            await node_router.execute_current_node()
            await message_handler.send_skill_output()

            if context.should_exit:
                log.info("Exiting for some reason... bye!")
                self.flow_logger.exiting_for_some_reason()
                return

            # Move to next node if children exist
            if context.current_node.children:
                self._update_current_node(context)
            else:
                break

        self.flow_logger.generic_log_entry("Workflow execution completed ✅")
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
        parsed_standard_msg = TelexStandardFormatModel.model_validate(standard_msg)


        channel_id = ""
        if parsed_standard_msg.channel_id:
            channel_id = parsed_standard_msg.channel_id

        if not parsed_standard_msg.agent_id:
            err_msg = "No agent id attached to the message object, aborting..."
            raise Exception(err_msg)
    
        self.flow_logger = LoggingManager(channel_id)

        try:
            parsed_workflow = Workflow.model_validate(workflow)
        except Exception as e:
            ve = self.error_handler.get_validation_error(e)
            self.flow_logger.error_log_entry(ve)
            raise Exception(ve)

        try:
            parsed_workflow = Workflow.model_validate(workflow)
        except Exception as e:
            ve = self.error_handler.get_validation_error(e)
            self.flow_logger.error_log_entry(ve)
            raise Exception(ve)
        
        self.flow_logger.generic_log_entry("Successfully parsed saved workflow")

        parsed_history = list(OpenAIConversationList.model_validate(history_list))
        return WorkflowExecutionContext(
            http_client=self.http_client,
            db_service=self.db_service,
            response_manager=self.response_manager,
            llm_service=self.llm_service,
            pika_service=self.pika_service,
            centrifuge_service=self.centrifuge_service,
            mcp_client=self.mcp_client,
            redis_service=self.redis_service,
            channel_id=channel_id,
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



async def main():
    from ignored.workflow_execution_input import execution_input
    from telex_queue_processor.config.app_config import config
    from telex_queue_processor.config.orchestrator_container import (
        OrchestratorServiceContainer,
    )

    container = OrchestratorServiceContainer(config)
    orchestrator_execution_service = container.get_orchestrator_executor_service()

    execution_id, workflow, standard_msg, history_list = execution_input
    await orchestrator_execution_service.execute_workflow(execution_id, workflow, standard_msg, history_list)

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
    # context = orchestrator_execution_service._create_execution_context(
    #     execution_id, workflow, standard_msg, history_list or []
    # )

    # a2a_node_executor = A2ANodeExecutor(context)

    # node_input = a2a_node_executor._get_node_settings()

    # print(node_input)
    # a2a_msg = a2a_node_executor._create_a2a_message(node_input)
    # send_request = a2a_node_executor._create_send_request(a2a_msg)
