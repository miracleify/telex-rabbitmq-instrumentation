import requests
from typing import Union, Tuple
from telex_queue_processor.config.structlogging import log


class HttpClient(requests.Session):
    def __init__(self, timeout: Union[float, Tuple[float, float]] = 5):
        super().__init__()
        self._timeout = timeout

    def request(self, *args, timeout=None, **kwargs):
        if timeout is None:
            timeout = self._timeout

        log.info("Making HTTP Request with args", args=args)
        return super().request(*args, timeout=timeout, **kwargs)
