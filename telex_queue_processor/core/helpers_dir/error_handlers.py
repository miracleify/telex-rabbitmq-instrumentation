from pydantic import ValidationError

class ErrorHandler:
    def __init__(self):
        pass

    def get_validation_error(self, exception: Exception):
        plain = ""

        if self.check_is_validation_error(exception):
            plain = self.convert_validation_error_to_human_readable(exception)

        return plain

    def check_is_validation_error(self, e: Exception) -> bool:
        return isinstance(e, ValidationError)

    def convert_validation_error_to_human_readable(self, e: ValidationError) -> str:
        """Convert Pydantic ValidationError to human-readable format.
        
        Args:
            e: Pydantic ValidationError instance
            
        Returns:
            Formatted error message string
        """
        def format_location(error: dict) -> str:
            return ' -> '.join(str(loc) for loc in error['loc'])
        
        def format_error(error: dict) -> str:
            location = format_location(error)
            message = error['msg']
            input_value = error.get('input')
            
            if input_value is not None:
                return f"{location}:\n  - {message}\n  - Got: {input_value}"
            return f"{location}:\n  - {message}"
        try:
            error_lines = [format_error(err) for err in e.errors()]
            return "Validation Errors:\n\n" + "\n\n".join(error_lines)
        except:
            return "failed to run validation check"