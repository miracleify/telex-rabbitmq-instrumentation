from celery import Celery
from datetime import timedelta
from typing import Optional, Any, Dict
from dotenv import load_dotenv

from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.container import ServiceContainer
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.logger import logger

load_dotenv()
config = AppConfig()
container = ServiceContainer(config)

app = Celery("telex_queue_processor", broker=config.celery_broker_url)
app.conf.timezone = "Africa/Lagos"
app.conf.task_ignore_result = True
app.conf.task_default_queue = config.main_queue

# Configure beat schedule
app.conf.beat_schedule = {
    "poll-pending-tasks": {
        "task": "telex_queue_processor.workers.celery_tasks.poll_pending_tasks",
        "schedule": timedelta(seconds=5),
    },
    # Uncomment these when ready to enable
    # "refetch-interval-integrations": {
    #     "task": "telex_queue_processor.workers.celery_tasks.refetch_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
    # "execute-interval-integrations": {
    #     "task": "telex_queue_processor.workers.celery_tasks.execute_interval_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
}


@app.task(name="telex_queue_processor.workers.celery_tasks.refetch_integrations")
@safe_execution
def refetch_integrations(limit: Optional[int] = None) -> str:
    """
    Refetch and reschedule interval integrations
    
    Args:
        limit: Optional limit on number of integrations to process
        
    Returns:
        Success message
    """
    try:
        integration_service = container.get_integration_service()
        result = integration_service.refetch_and_schedule_integrations(limit)
        logger.info(f"Refetch integrations completed: {result}")
        return result
    except Exception as e:
        logger.error(f"Error in refetch_integrations task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.execute_interval_integrations")
@safe_execution
def execute_interval_integrations() -> str:
    """
    Execute due interval integrations
    
    Returns:
        Success message
    """
    try:
        integration_service = container.get_integration_service()
        result = integration_service.execute_due_integrations()
        logger.info(f"Execute interval integrations completed: {result}")
        return result
    except Exception as e:
        logger.error(f"Error in execute_interval_integrations task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.handle_new_message")
@safe_execution
def handle_new_message(data: Dict[str, Any]) -> str:
    """
    Handle new message from webhook or user channel
    
    Args:
        data: Message data containing channel_id, message_content, return_url, etc.
        
    Returns:
        Success message
    """
    try:
        message_service = container.get_message_service()
        result = message_service.process_new_message(data)
        logger.info(f"Handle new message completed for channel: {data.get('channel_id')}")
        return result
    except Exception as e:
        logger.error(f"Error in handle_new_message task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.handle_direct_message")
@safe_execution
def handle_direct_message(data: Dict[str, Any]) -> str:
    """
    Handle direct message to an agent
    
    Args:
        data: DM data containing channel_id, agent_id, message_content, etc.
        
    Returns:
        Success message
    """
    try:
        message_service = container.get_message_service()
        result = message_service.process_direct_message(data)
        logger.info(f"Handle direct message completed for channel: {data.get('channel_id')}")
        return result
    except Exception as e:
        logger.error(f"Error in handle_direct_message task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.handle_processed_intervals_message")
@safe_execution
def handle_processed_intervals_message(data: Dict[str, Any]) -> str:
    """
    Handle message from processed intervals (push notifications from agents)
    
    Args:
        data: Processed message data from agent
        
    Returns:
        Success message
    """
    try:
        message_service = container.get_message_service()
        result = message_service.process_intervals_message(data)
        logger.info(f"Handle processed intervals message completed for channel: {data.get('channel_id')}")
        return result
    except Exception as e:
        logger.error(f"Error in handle_processed_intervals_message task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.poll_pending_tasks")
@safe_execution
def poll_pending_tasks() -> str:
    """
    Poll and update pending tasks
    
    Returns:
        Success message
    """
    try:
        task_service = container.get_task_service()
        result = task_service.poll_and_update_pending_tasks()
        logger.info(f"Poll pending tasks completed")
        return result
    except Exception as e:
        logger.error(f"Error in poll_pending_tasks task: {e}")
        raise


@app.task(name="telex_queue_processor.workers.celery_tasks.health_check")
def health_check() -> Dict[str, Any]:
    """
    Health check task for monitoring system status
    
    Returns:
        System health information
    """
    try:
        # Test basic services
        redis_client = container.get_redis_client()
        redis_info = redis_client.ping()
        
        return {
            "status": "healthy",
            "redis": "connected" if redis_info else "disconnected",
            "timestamp": container.get_current_time().isoformat(),
            "services": {
                "integration_service": "available",
                "message_service": "available", 
                "task_service": "available",
                "agent_service": "available"
            }
        }
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return {
            "status": "unhealthy",
            "error": str(e),
            "timestamp": container.get_current_time().isoformat()
        }