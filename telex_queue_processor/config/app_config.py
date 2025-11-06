import sys
from typing import Optional, Dict
from pathlib import Path
from pydantic import ValidationError, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from telex_queue_processor.core.types.general_types import env_type

class AppConfig(BaseSettings):
    # Celery
    celery_broker_url: str
    celery_backend_url: str
    main_queue: str
    workflows_queue: str
    dummy_workflows_queue: str = "workflows_dummy_queue"

    # Environment
    app_env: env_type

    # Database
    database_hostname: str = Field(alias="DB_HOSTNAME")
    database_port: str = Field(alias="DB_PORT")
    database_name: str = Field(alias="DB_DATABASE")
    database_username: str = Field(alias="DB_USERNAME")
    database_password: str = Field(alias="DB_PASSWORD")
    workflows_db_url: str = Field(alias="WORKFLOWS_DB_URL")

    # Centrifugo
    centrifuge_url: str
    centrifuge_api_key: str
    centrifuge_ws_url: str = Field(alias="CENTRIFUGE_WEBSOCKET_URL") 
    centrifuge_hmac_secret: str
    centrifuge_generic_user_id: str = "bot-123"

    # Elasticsearch
    elastic_search_url: str = Field(alias="ES_URL")
    elastic_search_api_key: str = Field(alias="ES_API_KEY")
    dm_chat_history_length: int = 20

    # Gemini
    gemini_url: str = "https://generativelanguage.googleapis.com/v1beta/openai/"
    gemini_model: str
    gemini_api_key: str

    # OpenAI
    openai_model:str = "gpt-4o"
    openai_function_calls_model: str = "gpt-4o-mini"
    openai_model_for_n8n: str = "gpt-4.1-mini"
    openai_api_key: Optional[str] = None

    # OpenRouter
    use_openrouter: bool = True
    openrouter_api_key: str
    openrouter_base_url: str = "https://openrouter.ai/api/v1"

    # Redis
    redis_url: Optional[str] = "127.0.0.1"
    redis_port: str
    redis_db: str

    # Concurrency
    main_queue_concurrency: str
    processed_intervals_queue: str
    processed_intervals_queue_concurrency: str

    # Encryption
    telex_encryption_key: str
    credential_encryption_key: str = Field(alias="CREDENTIAL_ENCRYPTION_KEY")
    a2a_jwt_secret: str
    a2a_jwt_expiry_in_seconds: int = 3600 * 24 # 1 day

    # Agent URLs
    agent_urls: Dict[str, str] = {
        "ca": "https://system-integration.telex.im/chessagent",
        "debug_agent": "https://system-integration.telex.im/agents/debug_agent",
        "langgraph": "https://system-integration.telex.im/agents/langgraph",
        "mindsdb": "https://system-integration.telex.im/agents/mindsdb",
        "marvin": "https://system-integration.telex.im/agents/marvin",
    }

    # Task settings
    max_workers: int = 100
    task_poll_interval: int = 5

    # Integration
    integration_refetch_interval: int = 60
    integration_execute_interval: int = 60

    # HTTP
    http_timeout: int = 120



    # Timezone & Logging
    timezone: str = "Africa/Lagos"
    log_level: str = "INFO"

    # A2A
    consider_a2a_status_parts: bool = False

    #N8N
    n8n_node_executor_url: str = "https://agents.telex.im/n8n-node-executor"

    model_config = SettingsConfigDict(
        env_file=".env",  # overridden dynamically in __init__
        env_file_encoding="utf-8",
        extra="ignore"
    )

    def __init__(self, env_path: Optional[str] = None, **kwargs):
        # Determine env file path (passed or found automatically)
        env_file_path = Path(env_path) if env_path else self._find_env_file()

        # Override env_file in model_config dynamically
        object.__setattr__(
            self,
            "model_config",
            {**self.model_config, "env_file": str(env_file_path)}
        )

        super().__init__(**kwargs)

    def _find_env_file(self) -> Path:
        """Find .env file by walking up the directory tree from current working directory"""
        current_dir = Path.cwd()
        for parent in [current_dir] + list(current_dir.parents):
            env_file = parent / ".env"
            if env_file.exists():
                return env_file

        common_paths = [Path(".env"), Path("../.env")]
        for path in common_paths:
            if path.exists():
                return path.resolve()

        raise FileNotFoundError(
            f"Could not find .env file. Searched in: {current_dir} and its parents, "
            f"and common relative paths: {[str(p) for p in common_paths]}"
        )

    @property
    def ping_environment(self) -> str:
        return "ping.staging" if self.app_env == "staging" else "ping"

    @property
    def ping_base_url(self) -> str:
        return f"https://{self.ping_environment}.telex.im"

    @property
    def is_production(self) -> bool:
        return self.app_env.lower() == "production"

    @property
    def is_staging(self) -> bool:
        return self.app_env.lower() == "staging"

    @property
    def is_development(self) -> bool:
        return self.app_env.lower() in ["development", "dev", "local"]

    def get_ping_return_url(self, channel_id: str) -> str:
        return f"{self.ping_base_url}/v1/a2a/return/{channel_id}"

    def get_agent_url(self, agent_name: str) -> Optional[str]:
        return self.agent_urls.get(agent_name)

    def __repr__(self) -> str:
        return f"Settings(app_env={self.app_env}, main_queue={self.main_queue})"


def create_config(env_path: Optional[str] = None) -> AppConfig:
    try:
        return AppConfig(env_path=env_path)
    except ValidationError as e:
        missing = [
            ".".join(map(str, err["loc"])).upper()
            for err in e.errors()
            if err["type"] == "missing"
        ]
        print(f"Missing required environment variables: {', '.join(missing)}")
        sys.exit(1)


config = create_config()
