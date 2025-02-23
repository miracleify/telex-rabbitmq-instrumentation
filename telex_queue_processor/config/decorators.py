import functools
import json
from pydantic import ValidationError
from telex_queue_processor.config.logger import logger

def safe_execution(func):
    """Decorator to catch and log common validation and execution errors without crashing the function."""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        
        except ValidationError as e:
            logger.error(f"Validation error in {func.__name__}: {e.errors()}")
            return "Validation error occurred"

        except KeyError as e:
            logger.error(f"Missing expected key in {func.__name__}: {e}")
            return f"Missing key error: {str(e)}"

        except TypeError as e:
            logger.error(f"Type error in {func.__name__}: {e}")
            return f"Type error encountered: {str(e)}"

        except ValueError as e:
            logger.error(f"Value error in {func.__name__}: {e}")
            return f"Invalid value provided: {str(e)}"
        
        except json.JSONDecodeError as e:
            logger.error(f"JSON decoding error in {func.__name__}: {e}")
            return "Invalid JSON format"

        except Exception as e:
            logger.error(f"Unexpected error in {func.__name__}: {e.__class__.__name__} - {e}")
            return f"Unexpected error occurred in {func.__name__}"

    return wrapper
