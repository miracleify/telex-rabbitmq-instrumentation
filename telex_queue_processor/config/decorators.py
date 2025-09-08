# decorators.py
import functools
import traceback
from pydantic import ValidationError
from telex_queue_processor.config.structlogging import log

def safe_execution(func):
    """Decorator to catch and log common validation and execution errors without crashing the function."""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)

        except ValidationError as e:
            log.error(
                f"Validation error in {func.__name__}: {e.errors()}",
                exc_info=True
            )
            return "Validation error occurred"

        except (KeyError, TypeError, ValueError) as e:
            log.error(
                f"{e.__class__.__name__} in {func.__name__}: {e}",
                exc_info=True  # <-- shows where in *your code* it failed
            )
            return f"{e.__class__.__name__} occurred: {str(e)}"

        except Exception as e:
            log.error(
                f"Unexpected error in {func.__name__}: {e.__class__.__name__} - {e}",
                exc_info=True  # <-- full traceback
            )
            return f"Unexpected error occurred in {func.__name__}"

    return wrapper
