"""
Dependency Injection Container
Manages service instances and their dependencies
"""
from datetime import datetime
from functools import lru_cache

# Import existing services and clients
from telex_queue_processor.services.redis import RedisService 
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.core.helpers import ResponseManager
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.logger import logger

from telex_queue_processor.features.integration_management.service import IntegrationService
from telex_queue_processor.features.message_processing.service import MessageService
from telex_queue_processor.features.task_management.service import TaskService
from telex_queue_processor.core.helpers import IntegrationManager, ChannelManager
from telex_queue_processor.features.agent_communication.orchestrator_service import OrchestratorService
from telex_queue_processor.services.parallel_processing import ParallelProcessing
from telex_queue_processor.services.sequential_processing import SequentialProcessing
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.services.centrifuge_service import CentrifugeService

class ServiceContainer:
    """
    Dependency Injection Container
    Manages service lifecycle and dependencies
    """
    
    def __init__(self, config: AppConfig):
        """
        Initialize the container with configuration
        
        Args:
            config: Application configuration
        """
        self.config = config
        self._http_client = None
        self._redis_client = None
        
        # Service instances (lazy loaded)
        self._integration_service = None
        self._channel_manager = None
        self._integration_manager = None
        self._message_service = None
        self._task_service = None
        self._response_manager_service = None
        self._database_service = None
        self._sequential_processing_service = None
        self._parallel_processing_service = None
        self._orchestrator_service = None
        self._llm_service = None
        self._centrifuge_service = None
    
    @lru_cache(maxsize=1)
    def get_redis_client(self):
        """
        Get Redis client instance (cached)
        
        Returns:
            Redis client
        """
        if self._redis_client is None:
            self._redis_client = RedisService(self.config).get_client()
        return self._redis_client
    
    def get_http_client(self) -> HttpClient:
        """
        Get HTTP client for external requests
        
        Returns:
            HTTP client
        """
        if self._http_client is None:
            self._http_client = HttpClient()
        return self._http_client

    @lru_cache(maxsize=1)
    def get_database_service(self) -> DatabaseService:
        """
        Get DatabaseService instance (lazy loaded)
        """
        if self._database_service is None:
            self._database_service = DatabaseService(self.config)
        return self._database_service
    
    @lru_cache()
    def get_pika_service(self) -> PikaService:
        """
        Get PikaService instance
        """
        if self._pika_service is None:
            self._pika_service = PikaService(self.config)
        return self._pika_service
    
    @lru_cache()
    def get_centrifuge_service(self) -> CentrifugeService:
        """
        Get the centrifuge service
        """
        if self._centrifuge_service is None:
            self._centrifuge_service = CentrifugeService(self.config)
        return self._centrifuge_service

    def get_current_time(self) -> datetime:
        """
        Get current datetime (useful for testing)
        
        Returns:
            Current datetime
        """
        return datetime.now()
    
    def get_llm_service(self) -> LLMService:
        """
        Get the LLM Service
        """
        if self._llm_service is None:
            self._llm_service = LLMService(config=self.config)
        return self._llm_service
    
    def get_integration_service(self):
        """
        Get IntegrationService instance (lazy loaded)
        
        Returns:
            IntegrationService instance
        """
        if self._integration_service is None:
            self._integration_service = IntegrationService(
                redis_client=self.get_redis_client(),
                db_service=self.get_database_service(),
                http_client=self.get_http_client(),
                parallel_processing_service=self.get_parallel_processing_service(),
                config=self.config,
                logger=logger,
            )
        return self._integration_service
    
    def get_parallel_processing_service(self):
        if self._parallel_processing_service is None:
            self._parallel_processing_service = ParallelProcessing(
                http_client=self.get_http_client(),
                db_service=self.get_database_service(),
                config=self.config,
                integration_manager=self.get_integration_manager()
            )
        return self._parallel_processing_service

    def get_sequential_processing_service(self):
        if self._sequential_processing_service is None:
            self._sequential_processing_service = SequentialProcessing(
                http_client=self.get_http_client(),
                db_service=self.get_database_service(),
                config=self.config,
                integration_manager=self.get_integration_manager()
            )
        return self._sequential_processing_service
    

    def get_response_manager_service(self):
        if self._response_manager_service is None:
            self._response_manager_service = ResponseManager(
                redis_client=self.get_redis_client(),
                db_service=self.get_database_service(),
                config=self.config
            )
        return self._response_manager_service
    

    def get_integration_manager(self):
        """
        Get IntegrationManager instance (lazy loaded)

        Returns:
            IntegrationManger instance
        """
        if self._integration_manager is None:
            self._integration_manager = IntegrationManager(db_service=self.get_database_service(), http_client=self.get_http_client())

        return self._integration_manager
    
    def get_channel_manager(self):
        if self._channel_manager is None:
            self.channel_manager = ChannelManager(redis_client=self.get_redis_client(), db_service=self.get_database_service())
        return self.channel_manager
    
    def get_message_service(self):
        """
        Get MessageService instance (lazy loaded)
        
        Returns:
            MessageService instance
        """
        if self._message_service is None:
            self._message_service = MessageService(
                redis_client=self.get_redis_client(),
                integration_manager=self.get_integration_manager(),
                db_service=self.get_database_service(),
                http_client=self.get_http_client(),
                centrifuge_service=self.get_centrifuge_service(),
                response_manager=self.get_response_manager_service(),
                orchestrator_service=self.get_orchestrator_service(),
                llm_service=self.get_llm_service(),
                channel_manager=self.get_channel_manager(),
                config=self.config,
                logger=logger,
                # integration_service=self.get_integration_service()
            )
        return self._message_service
    
    def get_task_service(self):
        """
        Get TaskService instance (lazy loaded)
        
        Returns:
            TaskService instance
        """
        if self._task_service is None:
            self._task_service = TaskService(
                redis_client=self.get_redis_client(),
                http_client=self.get_http_client(),
                db_service=self.get_database_service(),
                integration_manager=self.get_integration_manager(),
                config=self.config,
                logger=logger,
            )
        return self._task_service
    
    def get_orchestrator_service(self):
        """
        Gets the orchestrator service.

        This service handles the choice of AI agent that handles a task from a user
        """
        if self._orchestrator_service is None:
            self._orchestrator_service = OrchestratorService(
                http_client=self.get_http_client(),
                db_service=self.get_database_service(),
                response_manager=self.get_response_manager_service(),
                config=self.config,
                logger=logger
            )
        return self._orchestrator_service
    
    def shutdown(self):
        """
        Clean shutdown of all services
        """
        logger.info("Shutting down service container")
        
        # Close Redis connection if exists
        if self._redis_client:
            self._redis_client.close()
        
        # Reset all service instances
        self._integration_service = None
        self._message_service = None
        self._task_service = None


