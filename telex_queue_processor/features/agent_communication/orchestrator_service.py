from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.http_client import HttpClient
from pydantic_ai import Agent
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

        with self.db_service.get_session() as session:
            execution = WorkflowExecution(
                workflow_id=validated_workflow.id,
            )
            session.add(execution)
            session.commit()
            execution_id = execution.id


        message_data = standard_msg.model_dump()
        workflow_coordinator.delay(execution_id, workflow_json, message_data)

        return f"Workflow {validated_workflow.id} started with execution ID: {execution_id}"
    

        '''
        agents = validated_workflow.agents

        file_parts = [
            a2a.FilePart(
                file=a2a.FileContent(
                    uri=str(part.file_link),
                    name=part.file_name,
                    mimeType=part.file_type,
                )
            )
            for part in standard_msg.media
        ]

        a2a_msg = a2a.Message(
            role="user",
            messageId=standard_msg.id,
            parts=[
                a2a.TextPart(text=standard_msg.message),
            ].extend(file_parts)
        )

        for agent in agents:
            res = self.http_client.post(agent.url, json=a2a_msg.model_dump())

            a2a_response = a2a.SendMessageResponse.model_validate(res.text)
        '''

    def coordinate_workflow_execution(
        self, 
        execution_id: str, 
        workflow_json: dict[str, Any], 
        message_data: dict[str, Any]
    ) -> str:
        """
        Main coordination logic:
        1. Load current execution state
        2. Determine next ready steps based on dependencies
        3. Launch agent_executor tasks for ready steps
        4. Update workflow status
        """
        print("coordinator workflow execution")
        pass
    
    def execute_agent_step(
        self, 
        step_execution_id: str, 
        agent_config: dict[str, Any], 
        input_data: dict[str, Any]
    ) -> str:
        """
        Execute individual agent:
        1. Update step status to 'executing'
        2. Make HTTP call to agent
        3. Handle different response modes (webhook/polling/streaming)
        4. Update step with results
        5. Trigger coordinator to continue workflow
        """
        print("execute agent step")

        pass

        # now build a durable workflow engine runner

        """
        Need
        1. workflow_execution table on the Telex db (execution_id, workflow_id, current_step, status, context_data, and created_at, updated_at)
        2. WorkflowCoordinator and AgentExecutor celery tasks
        3. State persistence after a step completes
        4. Workflow graph traversal 
        """



