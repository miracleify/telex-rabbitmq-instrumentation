# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py

from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers import ResponseManager
from telex_queue_processor.services.http_client import HttpClient


class OrchestratorExecutorService:
    def __init__(
        self,
        http_client: HttpClient,
        db_service: DatabaseService,
        response_manager: ResponseManager,
        config: AppConfig,
        logger,
    ):
        self.http_client = http_client
        self.db_service = db_service
        self.response_manager = response_manager
        self.config = config
        self.logger = logger

