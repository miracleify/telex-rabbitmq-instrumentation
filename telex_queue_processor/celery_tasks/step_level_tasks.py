"""
Orchestrator step tasks
A module with celery tasks for step execution
"""
from telex_queue_processor.celery_app import app
from typing import Any
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.logger import logger
from telex_queue_processor.config.step_service_container import StepServiceContainer

config = AppConfig()
container = StepServiceContainer(config)

@app.task(name="telex_queue_processor.run_agent_step", bind=True, autoretry_for=(Exception,))
@safe_execution
async def run_agent_step(self, step_execution_id: str, agent_config: dict[str, Any], input_data: dict[str, Any]) -> str:
    """
    Execute individual agent step with retry logic
    
    Args:
        step_execution_id: Step execution record ID
        agent_config: Agent configuration from workflow
        input_data: Input data for the agent
        
    Returns:
        Success message
    """
    try:
        executor_service = container.get_step_executor_service()

        result = executor_service.execute_agent_step(step_execution_id, agent_config, input_data)
        logger.info(f"Agent execution completed for step: {step_execution_id}")
        return result
    except Exception as e:
        logger.error(f"Error in agent_executor task for step {step_execution_id}: {e}")
        # Let Celery handle retries based on agent's maxRetries config
        raise self.retry(countdown=60, max_retries=agent_config.get('maxRetries', 3))