"""
Orchestrator Service Dependency Container
Provides only dependencies required by orchestrator tasks,
without importing the OrchestratorService itself.
"""

from functools import lru_cache
from datetime import datetime
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.logger import logger

from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.services.redis import RedisService
from telex_queue_processor.core.helpers import ResponseManager
from telex_queue_processor.features.agent_communication.orchestrator_executor_service import OrchestratorExecutorService
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.services.centrifuge_service import CentrifugeService

class OrchestratorServiceContainer:
    def __init__(self, config: AppConfig):
        self.config = config
        self._http_client = None
        self._redis_client = None
        self._database_service = None
        self._response_manager = None
        self._pika_service = None
        self._orchestrator_executor_service = None
        self._llm_service = None
        self._centrifuge_service = None

    @lru_cache(maxsize=1)
    def get_redis_service(self):
        if self._redis_client is None:
            self._redis_client = RedisService(self.config).get_client()
        return self._redis_client

    def get_http_client(self) -> HttpClient:
        if self._http_client is None:
            self._http_client = HttpClient()
        return self._http_client

    @lru_cache()
    def get_centrifuge_service(self) -> CentrifugeService:
        """
        Get the centrifuge service
        """
        if self._centrifuge_service is None:
            self._centrifuge_service = CentrifugeService(self.config)
        return self._centrifuge_service


    @lru_cache(maxsize=1)
    def get_database_service(self) -> DatabaseService:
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


    def get_response_manager(self) -> ResponseManager:
        if self._response_manager is None:
            self._response_manager = ResponseManager(
                redis_client=self.get_redis_service(),
                db_service=self.get_database_service(),
                config=self.config
            )
        return self._response_manager

    def get_current_time(self) -> datetime:
        return datetime.now()
    
    def get_llm_service(self) -> LLMService:
        """
        Get the LLM Service
        """
        if self._llm_service is None:
            self._llm_service = LLMService(config=self.config)
        return self._llm_service
    
    def get_orchestrator_executor_service(self) -> OrchestratorExecutorService:
        if self._orchestrator_executor_service is None:
            self._orchestrator_executor_service = OrchestratorExecutorService(
                http_client=self.get_http_client(),
                db_service=self.get_database_service(),
                llm_service=self.get_llm_service(),
                centrifuge_service=self.get_centrifuge_service(),
                response_manager=self.get_response_manager(),
                redis_service=self.get_redis_service(),
                pika_service=self.get_pika_service(),
                config=self.config,
                logger=logger
            )
        return self._orchestrator_executor_service

    def shutdown(self):
        logger.info("Shutting down orchestrator container")
        if self._redis_client:
            self._redis_client.close()
