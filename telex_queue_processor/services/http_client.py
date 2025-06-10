import requests
from typing import Optional, Any, Dict, Union, IO, Tuple, Callable
from requests import Response, Session, PreparedRequest
from requests.auth import AuthBase
from requests.cookies import RequestsCookieJar
from requests.models import CaseInsensitiveDict


class HttpClient:
    """
    A custom HTTP client that wraps the requests library with default timeout behavior
    while maintaining full type safety for all requests methods.
    """
    
    def __init__(self, timeout: Union[float, Tuple[float, float]] = 5):
        self.timeout = timeout
        self._session: Optional[Session] = None
    
    @property
    def session(self) -> Session:
        """Lazy-loaded session property"""
        if self._session is None:
            self._session = requests.Session()
        return self._session
    
    def get(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a GET request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.get(
            url=url,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def post(
        self,
        url: str,
        data: Optional[Union[Dict[str, Any], str, bytes, IO]] = None,
        json: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        files: Optional[Dict[str, Union[IO, Tuple[str, IO], Tuple[str, IO, str]]]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a POST request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.post(
            url=url,
            data=data,
            json=json,
            params=params,
            headers=headers,
            cookies=cookies,
            files=files,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def put(
        self,
        url: str,
        data: Optional[Union[Dict[str, Any], str, bytes, IO]] = None,
        json: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a PUT request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.put(
            url=url,
            data=data,
            json=json,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def patch(
        self,
        url: str,
        data: Optional[Union[Dict[str, Any], str, bytes, IO]] = None,
        json: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a PATCH request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.patch(
            url=url,
            data=data,
            json=json,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def delete(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a DELETE request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.delete(
            url=url,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def head(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send a HEAD request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.head(
            url=url,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def options(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        verify: Union[bool, str] = True,
        stream: bool = False,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        auth: Optional[AuthBase] = None,
        **kwargs: Any
    ) -> Response:
        """Send an OPTIONS request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.options(
            url=url,
            params=params,
            headers=headers,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            verify=verify,
            stream=stream,
            cert=cert,
            auth=auth,
            **kwargs
        )
    
    def request(
        self,
        method: str,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Union[Dict[str, Any], str, bytes, IO]] = None,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Union[Dict[str, str], RequestsCookieJar]] = None,
        files: Optional[Dict[str, Union[IO, Tuple[str, IO], Tuple[str, IO, str]]]] = None,
        auth: Optional[AuthBase] = None,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        allow_redirects: bool = True,
        proxies: Optional[Dict[str, str]] = None,
        hooks: Optional[Dict[str, Callable]] = None,
        stream: bool = False,
        verify: Union[bool, str] = True,
        cert: Optional[Union[str, Tuple[str, str]]] = None,
        json: Optional[Dict[str, Any]] = None,
        **kwargs: Any
    ) -> Response:
        """Send a request with automatic timeout injection"""
        if timeout is None:
            timeout = self.timeout
        return requests.request(
            method=method,
            url=url,
            params=params,
            data=data,
            headers=headers,
            cookies=cookies,
            files=files,
            auth=auth,
            timeout=timeout,
            allow_redirects=allow_redirects,
            proxies=proxies,
            hooks=hooks,
            stream=stream,
            verify=verify,
            cert=cert,
            json=json,
            **kwargs
        )
    
    def __getattr__(self, name: str) -> Any:
        """
        Fallback for any other requests attributes/methods not explicitly defined.
        This maintains compatibility with the full requests API.
        """
        attr = getattr(requests, name)
        
        if callable(attr):
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                # Only inject timeout for methods that support it
                if name in ('get', 'post', 'put', 'patch', 'delete', 'head', 'options', 'request'):
                    if "timeout" not in kwargs:
                        kwargs["timeout"] = self.timeout
                return attr(*args, **kwargs)
            return wrapper
        return attr


def request_to_curl(req: PreparedRequest) -> str:
    """
    Convert a PreparedRequest object to a curl command string.
    
    Args:
        req: A requests PreparedRequest object
        
    Returns:
        A curl command string equivalent to the request
    """
    curl_command = f"curl -X {req.method}"
    
    if req.headers:
        for k, v in req.headers.items():
            curl_command += f" -H '{k}: {v}'"
    
    if req.body:
        if isinstance(req.body, (str, bytes)):
            body_str = req.body.decode('utf-8') if isinstance(req.body, bytes) else req.body
            curl_command += f" --data '{body_str}'"
        else:
            curl_command += f" --data '{req.body}'"
    
    curl_command += f" '{req.url}'"
    return curl_command
