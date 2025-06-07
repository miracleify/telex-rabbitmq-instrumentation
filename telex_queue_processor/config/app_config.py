"""
Centralized application configuration
"""
import os
from typing import Optional
from dataclasses import dataclass
from telex_queue_processor.services.env import validate_environment


@dataclass
class AppConfig:
    """
    Application configuration container
    Centralizes all environment variables and settings
    """
    
    def __init__(self):
        """Initialize configuration from environment variables"""
        env_vars = validate_environment()
        
        # Celery Configuration
        self.celery_broker_url: str = env_vars["CELERY_BROKER_URL"]
        self.celery_backend_url: str = env_vars["CELERY_BACKEND_URL"]
        self.main_queue: str = env_vars["MAIN_QUEUE"]
        
        # Application Environment
        self.app_env: str = env_vars["APP_ENV"]
        
        # Database Configuration (if you have DB config in env)
        self.database_url: Optional[str] = env_vars.get("DATABASE_URL")
        
        # Redis Configuration (if separate from Celery)
        self.redis_url: Optional[str] = env_vars.get("REDIS_URL")
        
        # Agent URLs
        self.agent_urls = {
            "ca": "https://system-integration.telex.im/chessagent",
            "debug_agent": "https://system-integration.telex.im/agents/debug_agent",
            "langgraph": "https://system-integration.telex.im/agents/langgraph",
            "mindsdb": "https://system-integration.telex.im/agents/mindsdb",
            "marvin": "https://system-integration.telex.im/agents/marvin",
        }
        
        # Push Notification Configuration
        self.ping_environment = "ping.staging" if self.app_env == "staging" else "ping"
        self.ping_base_url = f"https://{self.ping_environment}.telex.im"
        
        # Task Configuration
        self.max_workers: int = int(os.getenv("MAX_WORKERS", "100"))
        self.task_poll_interval: int = int(os.getenv("TASK_POLL_INTERVAL", "5"))
        
        # Integration Configuration
        self.integration_refetch_interval: int = int(os.getenv("INTEGRATION_REFETCH_INTERVAL", "60"))
        self.integration_execute_interval: int = int(os.getenv("INTEGRATION_EXECUTE_INTERVAL", "60"))
        
        # Timezone
        self.timezone: str = "Africa/Lagos"
        
        # Logging Configuration
        self.log_level: str = os.getenv("LOG_LEVEL", "INFO")
        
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