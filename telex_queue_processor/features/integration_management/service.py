"""
Integration Management Service
Coordinates integration fetching, scheduling, and execution
"""

from typing import Optional

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import IntegrationError
from telex_queue_processor.features.integration_management.fetcher import IntegrationFetcher
from telex_queue_processor.features.integration_management.scheduler import IntegrationScheduler


class IntegrationService:
    """Main service for integration management operations"""
    
    def __init__(self, redis_client, db_service, http_client, parallel_processing_service, config, logger):
        self.redis_client = redis_client
        self.db_service = db_service
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.parallel_processing_service = parallel_processing_service
        
        # Initialize components
        self.fetcher = IntegrationFetcher(redis_client, db_service, config, logger, parallel_processing_service)
        self.scheduler = IntegrationScheduler(redis_client, http_client, config, logger)
    
    def refetch_and_schedule_integrations(self, limit: Optional[int] = None) -> str:
        """
        Refetch integrations and update their schedules
        
        Args:
            limit: Optional limit on number of integrations to process
            
        Returns:
            Success message
        """
        try:
            processed_integrations, count = self.fetcher.fetch_and_process_integrations(limit)
            
            self.logger.info(f"Refetched and scheduled {count} integrations")
            return f"Completed refetch and scheduling of {count} integrations"
            
        except Exception as e:
            self.logger.error(f"Error in refetch_and_schedule_integrations: {e}")
            raise IntegrationError(f"Failed to refetch and schedule integrations: {str(e)}")
    
    def execute_due_integrations(self) -> str:
        """
        Execute integrations that are due for execution
        
        Returns:
            Success message
        """
        try:
            executed_count = self.scheduler.execute_due_integrations()
            
            self.logger.info(f"Executed {executed_count} due integrations")
            return f"Completed execution of {executed_count} due integrations"
            
        except Exception as e:
            self.logger.error(f"Error in execute_due_integrations: {e}")
            raise IntegrationError(f"Failed to execute due integrations: {str(e)}")