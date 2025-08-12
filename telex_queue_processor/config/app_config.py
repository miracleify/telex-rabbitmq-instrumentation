"""
Centralized application configuration
"""

import os
from typing import Optional
from dataclasses import dataclass
from dotenv import load_dotenv
from pathlib import Path
from telex_queue_processor.interfaces.general_types import env_type

@dataclass
class AppConfig:
    """
    Application configuration container
    Centralizes all environment variables and settings
    """

    def __init__(self, env_path: Optional[str] = None):
        """Initialize configuration from environment variables"""
        if env_path:
            env_file_path = Path(env_path)
        else:
            env_file_path = self._find_env_file()

        self.env_vars = self._validate_environment(str(env_file_path))

        # Celery Configuration
        self.celery_broker_url: str = self.env_vars["CELERY_BROKER_URL"]
        self.celery_backend_url: str = self.env_vars["CELERY_BACKEND_URL"]
        self.main_queue: str = self.env_vars["MAIN_QUEUE"]

        # Application Environment
        self.app_env: env_type = self.env_vars["APP_ENV"]

        # Database Configuration
        self.database_hostname: str = self.env_vars["DB_HOSTNAME"]
        self.database_port: str = self.env_vars["DB_PORT"]
        self.database_name: str = self.env_vars["DB_DATABASE"]
        self.database_username: str = self.env_vars["DB_USERNAME"]
        self.database_password: str = self.env_vars["DB_PASSWORD"]

        self.elastic_search_url: str = self.env_vars["ES_URL"]
        self.elastic_search_api_key = self.env_vars["ES_API_KEY"]

        self.workflows_db_url: str = self.env_vars["WORKFLOWS_DB_URL"]

        self.gemini_model: str = self.env_vars["GEMINI_MODEL"]
        self.gemini_api_key: str = self.env_vars["GEMINI_API_KEY"]

        # Redis Configuration
        self.redis_url: Optional[str] = self.env_vars.get("REDIS_URL", "127.0.0.1")
        self.redis_port: str = self.env_vars["REDIS_PORT"]
        self.redis_db: str = self.env_vars["REDIS_DB"]

        # RabbitMQ Config
        self.celery_broker_url = self.env_vars["CELERY_BROKER_URL"]

        # Concurrency Settings
        self.main_queue_concurrency: str = self.env_vars["MAIN_QUEUE_CONCURRENCY"]
        self.processed_intervals_queue: str = self.env_vars["PROCESSED_INTERVALS_QUEUE"]
        self.processed_intervals_queue_concurrency: str = self.env_vars[
            "PROCESSED_INTERVALS_QUEUE_CONCURRENCY"
        ]

        # Encryption Key
        self.telex_encryption_key: str = self.env_vars["TELEX_ENCRYPTION_KEY"]

        # Agent URLs
        self.agent_urls = {
            "ca": "https://system-integration.telex.im/chessagent",
            "debug_agent": "https://system-integration.telex.im/agents/debug_agent",
            "langgraph": "https://system-integration.telex.im/agents/langgraph",
            "mindsdb": "https://system-integration.telex.im/agents/mindsdb",
            "marvin": "https://system-integration.telex.im/agents/marvin",
        }

        # Push Notification Configuration
        self.ping_environment = (
            "ping.staging" if self.app_env == "staging" else "ping"
        )
        self.ping_base_url = f"https://{self.ping_environment}.telex.im"

        # Task Configuration
        self.max_workers: int = int(os.getenv("MAX_WORKERS", "100"))
        self.task_poll_interval: int = int(os.getenv("TASK_POLL_INTERVAL", "5"))

        # Integration Configuration
        self.integration_refetch_interval: int = int(
            os.getenv("INTEGRATION_REFETCH_INTERVAL", "60")
        )
        self.integration_execute_interval: int = int(
            os.getenv("INTEGRATION_EXECUTE_INTERVAL", "60")
        )

        # Timezone
        self.timezone: str = "Africa/Lagos"

        # Logging Configuration
        self.log_level: str = os.getenv("LOG_LEVEL", "INFO")

    def _find_env_file(self) -> Path:
        """Find .env file by walking up the directory tree from current working directory"""
        current_dir = Path.cwd()
        
        # Walk up the directory tree looking for .env file
        for parent in [current_dir] + list(current_dir.parents):
            env_file = parent / ".env"
            if env_file.exists():
                return env_file
        
        # If not found, try some common relative paths
        common_paths = [
            Path(".env"),
            Path("../.env"),
        ]
        
        for path in common_paths:
            if path.exists():
                return path.resolve()
        
        raise FileNotFoundError(
            f"Could not find .env file. Searched in: {current_dir} and its parents, "
            f"and common relative paths: {[str(p) for p in common_paths]}"
        )
    
    @staticmethod
    def _validate_environment(env_path) -> dict:
        loaded = load_dotenv(env_path)
        if not loaded:
            raise ValueError("cannot load .env path")
            
        """Ensure all required environment variables are set"""
        required_vars = {
            "CELERY_BROKER_URL": os.getenv("CELERY_BROKER_URL"),
            "CELERY_BACKEND_URL": os.getenv("CELERY_BACKEND_URL"),
            "MAIN_QUEUE": os.getenv("MAIN_QUEUE"),
            "PROCESSED_INTERVALS_QUEUE": os.getenv("PROCESSED_INTERVALS_QUEUE"),
            "REDIS_PORT": os.getenv("REDIS_PORT"),
            "REDIS_DB": os.getenv("REDIS_DB"),
            "APP_ENV": os.getenv("APP_ENV"),
            "MAIN_QUEUE_CONCURRENCY": os.getenv("MAIN_QUEUE_CONCURRENCY"),
            "PROCESSED_INTERVALS_QUEUE_CONCURRENCY": os.getenv(
                "PROCESSED_INTERVALS_QUEUE_CONCURRENCY"
            ),
            "TELEX_ENCRYPTION_KEY": os.getenv("TELEX_ENCRYPTION_KEY"),
            "DB_HOSTNAME": os.getenv("DB_HOSTNAME"),
            "DB_DATABASE": os.getenv("DB_DATABASE"),
            "DB_USERNAME": os.getenv("DB_USERNAME"),
            "DB_PASSWORD": os.getenv("DB_PASSWORD"),
            "DB_PORT": os.getenv("DB_PORT"),
            "WORKFLOWS_DB_URL": os.getenv("WORKFLOWS_DB_URL"),
            "GEMINI_API_KEY": os.getenv("GEMINI_API_KEY"),
            "GEMINI_MODEL": os.getenv("GEMINI_MODEL"),
            "ES_URL": os.getenv("ES_URL"),
            "ES_API_KEY": os.getenv("ES_API_KEY"),
        }

        missing_vars = [key for key, value in required_vars.items() if value is None]

        if missing_vars:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing_vars)}"
            )

        return required_vars

    @property
    def is_production(self) -> bool:
        """Check if running in production environment"""
        return self.app_env.lower() == "production"

    @property
    def is_staging(self) -> bool:
        """Check if running in staging environment"""
        return self.app_env.lower() == "staging"

    @property
    def is_development(self) -> bool:
        """Check if running in development environment"""
        return self.app_env.lower() in ["development", "dev", "local"]

    def get_ping_return_url(self, channel_id: str) -> str:
        """
        Get the ping return URL for a given channel

        Args:
            channel_id: The channel ID

        Returns:
            Formatted ping return URL
        """
        return f"{self.ping_base_url}/v1/a2a/return/{channel_id}"

    def get_agent_url(self, agent_name: str) -> Optional[str]:
        """
        Get agent URL by name

        Args:
            agent_name: Name of the agent

        Returns:
            Agent URL or None if not found
        """
        return self.agent_urls.get(agent_name)

    def __repr__(self) -> str:
        """String representation of config (excluding sensitive data)"""
        return f"AppConfig(app_env={self.app_env}, main_queue={self.main_queue})"
