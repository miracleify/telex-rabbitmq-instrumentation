from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.http_client import HttpClient
from pydantic_ai import Agent
from uuid import uuid4
from sqlmodel import select
from pydantic import BaseModel, ConfigDict, TypeAdapter
from pydantic_ai.models.gemini import GeminiModel
from pydantic_ai.providers.google_gla import GoogleGLAProvider
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.models.orchestrator import Workflow
from typing import Any, Union, Optional
from telex_queue_processor.models.orchestrator import WorkflowExecution
from telex_queue_processor.core.helpers import ResponseManager, LoggingManager
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
)
from telex_queue_processor.core.helpers_dir.helper_types import DMContext
from telex_queue_processor.core.types.llm_types import OpenAIConversationStructure
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.models.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.celery_app import app
from telex_queue_processor.celery_tasks.workflow_level_tasks import workflow_coordinator
from telex_queue_processor.models.orchestrator import WorkflowExecutionStatus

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

    async def register_workflow(
        self,
        validated_workflow: Workflow,
        standard_msg: TelexStandardFormatModel,
        message_history: Optional[list[OpenAIConversationStructure]]
    ) -> str:
        workflow_tree = WorkflowTree(validated_workflow)

        # TODO: Modify this when we are replying in a thread
        with self.db_service.get_session() as session:
            get_workflow_by_thread_id = select(WorkflowExecution).where(
                WorkflowExecution.thread_id == standard_msg.thread_id
            )
            workflow_execution = session.exec(get_workflow_by_thread_id).first()

            if not workflow_execution or workflow_execution.status == WorkflowExecutionStatus.completed:
                workflow_execution = WorkflowExecution(
                    workflow_id=validated_workflow.id,
                    channel_id=standard_msg.channel_id,
                    thread_id=standard_msg.thread_id,
                    org_id=standard_msg.org_id,
                    current_step_name=workflow_tree.root_node.name,
                )

                session.add(workflow_execution)

            session.commit()

            execution_id = workflow_execution.id

        standard_msg_dump = standard_msg.model_dump()

        adapter = TypeAdapter(list[OpenAIConversationStructure])
        message_history_dump = (
            adapter.dump_python(adapter.validate_python(message_history))
            if message_history is not None else None
        )

        # async with app.setup():
        #     await workflow_coordinator.apply_async(
        #         args=[execution_id, validated_workflow.model_dump(), standard_msg_dump, message_history_dump], 
        #         queue="workflows_queue_staging"
        #     )

        #     if self.config.is_staging:
        #         await workflow_coordinator.apply_async(
        #             args=[execution_id, validated_workflow.model_dump(), standard_msg_dump, message_history_dump],
        #             queue="workflows_dummy_queue" 
        #         )

        LoggingManager.workflow_log_entry(
            channel_id=standard_msg.channel_id,
            label="initiation",
            execution_id=execution_id,
            data=validated_workflow,
        )

        return execution_id
