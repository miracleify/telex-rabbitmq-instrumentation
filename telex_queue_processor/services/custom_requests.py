import requests

class CustomRequests:
    def __init__(self, timeout=1):
        self.timeout = timeout

    def __getattr__(self, name):
        """Delegate attribute access to the requests module, but inject default timeout where applicable."""
        attr = getattr(requests, name)

        if callable(attr):  
            def wrapper(*args, **kwargs):
                if "timeout" not in kwargs:
                    kwargs["timeout"] = self.timeout
                return attr(*args, **kwargs)
            return wrapper
        return attr  

http = CustomRequests()
