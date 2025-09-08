"""
Orchestrator tasks
A module with celery tasks for the orchestrator
"""
from telex_queue_processor.celery_app import app
from typing import Any
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models.orchestrator import Workflow
from telex_queue_processor.core.types.llm_types import OpenAIConversationStructure
from telex_queue_processor.config.orchestrator_container import OrchestratorServiceContainer

config = AppConfig()
container = OrchestratorServiceContainer(config)
   
@app.task(name="telex_queue_processor.workflow_coordinator")
async def workflow_coordinator(execution_id: str, workflow: Workflow, message_obj: TelexStandardFormatModel, history_list: list[OpenAIConversationStructure]) -> str:
    """
    Coordinate workflow execution - determine next steps and manage state transitions
    
    Args:
        execution_id: Workflow execution ID
        workflow_json: Complete workflow definition
        message_data: Original message data that triggered the workflow

    Returns:
        Success message
    """
    try:
        executor_service = container.get_orchestrator_executor_service()

        result = await executor_service.execute_workflow(execution_id, workflow, message_obj, history_list)
        logger.info(f"Workflow coordination completed for execution: {execution_id}")
        return result
    except Exception as e:
        logger.error(f"Error in workflow_coordinator task: {e}")
        raise



@safe_execution
@app.task(name="telex_queue_processor.fetch_scheduled_tasks")
async def fetch_scheduled_tasks():
    executor_service = container.get_orchestrator_executor_service()
    executor_service.fetch_next_execution()
