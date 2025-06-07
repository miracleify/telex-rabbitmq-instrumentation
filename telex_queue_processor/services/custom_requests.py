import requests

class CustomRequests:
    def __init__(self, timeout=5):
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

def request_to_curl(req: requests.PreparedRequest) -> str:
    curl_command = f"curl -X {req.method}"
    
    for k, v in req.headers.items():
        curl_command += f" -H '{k}: {v}'"
    
    if req.body:
        curl_command += f" --data '{req.body}'"
    
    curl_command += f" '{req.url}'"
    return curl_command

http = CustomRequests()