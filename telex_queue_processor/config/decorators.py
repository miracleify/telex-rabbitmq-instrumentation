import functools
from telex_queue_processor.config.logger import logger

def safe_execution(func):
    """Decorator to catch and log unexpected exceptions without crashing the function."""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            logger.error(f"Unexpected error in {func.__name__}: {e}")
            return "Error encountered during processing"
    return wrapper
