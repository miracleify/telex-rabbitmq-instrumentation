"""
Task Management Service
Manages task lifecycle and polling
"""

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import TaskManagementError
from telex_queue_processor.features.task_management.poller import TaskPoller
from telex_queue_processor.core.database import DatabaseService


class TaskService:
    """Main service for task management operations"""
    
    def __init__(self, redis_client, http_client, db_service: DatabaseService, integration_manager, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        
        # Initialize task poller
        self.task_poller = TaskPoller(redis_client, http_client, db_service, integration_manager, config, logger)
    
    def poll_and_update_pending_tasks(self) -> str:
        """
        Poll and update all pending tasks
        
        Returns:
            Success message
        """
        try:
            return self.task_poller.poll_and_update_pending_tasks()
            
        except Exception as e:
            self.logger.error(f"Error in poll_and_update_pending_tasks: {e}")
            raise TaskManagementError(f"Failed to poll and update pending tasks: {str(e)}")