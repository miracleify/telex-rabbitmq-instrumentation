
from typing import Optional, Any, Dict

from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.container import ServiceContainer
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.logger import logger
from telex_queue_processor.celery_app import app

config = AppConfig()
container = ServiceContainer(config)

@safe_execution
@app.task(name="telex_queue_processor.refetch_integrations")
async def refetch_integrations(limit: Optional[int] = None) -> str:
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


@safe_execution
@app.task(name="telex_queue_processor.execute_interval_integrations")
async def execute_interval_integrations() -> str:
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


@safe_execution
@app.task(name="telex_queue_processor.handle_new_message")
async def handle_new_message(data: Dict[str, Any]) -> str:
    """
    Handle new message from webhook or user channel
    
    Args:
        data: Message data containing channel_id, message_content, return_url, etc.
        
    Returns:
        Success message
    """
    message_service = container.get_message_service()
    result = message_service.process_new_message(data)
    logger.info(f"Handle new message completed for channel: {data.get('channel_id')}")
    return result


@safe_execution
@app.task(name="telex_queue_processor.handle_direct_message")
async def handle_direct_message(data: Dict[str, Any]) -> str:
    """
    Handle direct message to an agent
    
    Args:
        data: DM data containing channel_id, agent_id, message_content, etc.
        
    Returns:
        Success message
    """
    message_service = container.get_message_service()
    result = await message_service.process_direct_message(data)
    logger.info(f"Handle direct message completed for channel: {data.get('channel_id')}")
    return result

@safe_execution
@app.task(name="telex_queue_processor.handle_a2a_push_notification")
async def handle_a2a_push_notification(data: Dict[str, Any]) -> str:
    """
    Handle an a2a push notification
    
    Args:
        data: A2A response containing the agent think
        
    Returns:
        Success message
    """
    message_service = container.get_message_service()
    result = await message_service.process_push_notification(data)
    logger.info(f"Handle push notification completed for channel: {data.get('channel_id')}")
    return result

@safe_execution
@app.task(name="telex_queue_processor.handle_processed_intervals_message")
async def handle_processed_intervals_message(data: Dict[str, Any]) -> str:
    """
    Handle message from processed intervals (push notifications from agents)
    
    Args:
        data: Processed message data from agent
        
    Returns:
        Success message
    """
    message_service = container.get_message_service()
    result = message_service.process_intervals_message(data)
    logger.info(f"Handle processed intervals message completed for channel: {data.get('channel_id')}")
    return result


@safe_execution
@app.task(name="telex_queue_processor.poll_pending_tasks")
async def poll_pending_tasks() -> str:
    """
    Poll and update pending tasks
    
    Returns:
        Success message
    """
    task_service = container.get_task_service()
    result = task_service.poll_and_update_pending_tasks()
    logger.info(f"Poll pending tasks completed")
    return result


@app.task(name="telex_queue_processor.health_check")
async def health_check() -> Dict[str, Any]:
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
    
