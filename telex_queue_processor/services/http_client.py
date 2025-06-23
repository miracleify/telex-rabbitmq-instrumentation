import requests
from typing import Union, Tuple


class HttpClient(requests.Session):
    def __init__(self, timeout: Union[float, Tuple[float, float]] = 5):
        super().__init__()
        self._timeout = timeout

    def request(self, *args, timeout=None, **kwargs):
        if timeout is None:
            timeout = self._timeout
        return super().request(*args, timeout=timeout, **kwargs)
