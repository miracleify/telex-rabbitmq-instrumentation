"""
Custom exceptions for the telex queue processor
"""

class TelexQueueProcessorError(Exception):
    """Base exception for all telex queue processor errors"""
    pass

class IntegrationError(TelexQueueProcessorError):
    """Raised when there are issues with integration processing"""
    pass

class IntegrationFetchError(IntegrationError):
    """Raised when fetching integration data fails"""
    pass

class IntegrationValidationError(IntegrationError):
    """Raised when integration data validation fails"""
    pass

class MessageProcessingError(TelexQueueProcessorError):
    """Raised when message processing fails"""
    pass

class MessageValidationError(MessageProcessingError):
    """Raised when message validation fails"""
    pass

class ChannelNotFoundError(MessageProcessingError):
    """Raised when a channel cannot be found"""
    pass

class TaskManagementError(TelexQueueProcessorError):
    """Raised when task management operations fail"""
    pass

class TaskNotFoundError(TaskManagementError):
    """Raised when a task cannot be found"""
    pass

class TaskStateError(TaskManagementError):
    """Raised when task state transitions are invalid"""
    pass

class AgentCommunicationError(TelexQueueProcessorError):
    """Raised when agent communication fails"""
    pass

class AgentNotFoundError(AgentCommunicationError):
    """Raised when an agent cannot be found"""
    pass

class AgentResponseError(AgentCommunicationError):
    """Raised when an agent returns an error response"""
    pass

class RedisError(TelexQueueProcessorError):
    """Raised when Redis operations fail"""
    pass

class DatabaseError(TelexQueueProcessorError):
    """Raised when database operations fail"""
    pass

class ConfigurationError(TelexQueueProcessorError):
    """Raised when configuration is invalid"""
    pass

class EnvironmentError(ConfigurationError):
    """Raised when required environment variables are missing"""
    pass