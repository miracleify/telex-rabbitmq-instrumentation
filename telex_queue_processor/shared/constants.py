"""
Shared constants used across the application
"""

# Redis Key Constants (already defined in services/redis.py but duplicated here for shared access)
REDIS_KEYS = {
    "DIRECT_MESSAGE_CHANNELS": "direct_message_channels",
    "CHANNEL_ID_ORG_ID_MAPPING": "channel_id_org_id_mapping", 
    "INTEGRATION_SCHEDULE": "integration_schedule",
    "WEBHOOK_TO_CHANNEL_MAPPING": "webhook_to_channel_mapping",
    "AGENTS_IN_CHANNEL": "agents_in_channel",
    "CHANNEL_TASKS_PREFIX": "channel_tasks_",
    "CHANNEL_META_PREFIX": "channel_meta_",
    "DEBUG_MODE": "debug_mode",
    "TASK_LIST": "task_list"
}

# Agent URLs
AGENT_URLS = {
    "ca": "https://system-integration.telex.im/chessagent",
    "debug_agent": "https://system-integration.telex.im/agents/debug_agent",
    "langgraph": "https://system-integration.telex.im/agents/langgraph",
    "mindsdb": "https://system-integration.telex.im/agents/mindsdb",
    "marvin": "https://system-integration.telex.im/agents/marvin",
}

# Integration Types
INTEGRATION_TYPES = {
    "MODIFIER": "modifier",
    "OUTPUT": "output", 
    "INTERVAL": "interval"
}

# Default Configuration Values
DEFAULT_CONFIG = {
    "MAX_WORKERS": 100,
    "TASK_POLL_INTERVAL_SECONDS": 5,
    "INTEGRATION_REFETCH_INTERVAL_MINUTES": 1,
    "INTEGRATION_EXECUTE_INTERVAL_MINUTES": 1,
    "TIMEZONE": "Africa/Lagos",
    "CACHE_TTL_SECONDS": 300,  # 5 minutes
    "CACHE_MAX_SIZE": 10000
}

# HTTP Timeouts
HTTP_TIMEOUTS = {
    "DEFAULT": 5,
    "DEVELOPMENT": 10,
    "STAGING": 5,
    "PRODUCTION": 5
}

# Chess Agent Pattern
CHESS_MOVE_PATTERN = r"ca:\s*([a-zA-Z0-9=+#-]+)"

# Debug Command
DEBUG_COMMAND = "!debug"