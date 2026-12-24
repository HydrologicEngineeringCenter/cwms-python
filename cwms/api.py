"""Session management and REST functions for CWMS Data API.

This module provides functions for making REST calls to the CWMS Data API (CDA). These
functions should be used internally to interact with the API. The user should not have to
interact with these directly.

The `init_session()` function can be used to specify an alternative root URL, and to
provide an authentication key or bearer token (if required). If `init_session()` is not
called, the default root URL (see `API_ROOT` below) will be used, and no authentication
headers will be included when making API calls.

Example: Initializing a session

    # Specify an alternate URL
    init_session(api_root="https://example.com/cwms-data")

    # Specify an alternate URL and an auth key
    init_session(api_root="https://example.com/cwms-data", api_key="API_KEY")

    # Specify an alternate URL and an OIDC bearer token
    init_session(api_root="https://example.com/cwms-data", token="ACCESS_TOKEN")

Functions which make API calls that _may_ return a JSON response will return a `dict`
containing the deserialized data. If the API response does not include data, an empty
`dict` will be returned.

In the event the API returns an error response, the function will raise an `APIError`
which includes the response object and provides some hints to the user on how to address
the error.
"""

import base64
import json
import logging
from http import HTTPStatus
from typing import Any, Optional, Union, cast

from requests import PreparedRequest, Response, adapters
from requests.exceptions import JSONDecodeError, RequestException
from requests.exceptions import RetryError as RequestsRetryError
from requests_toolbelt import sessions  # type: ignore
from requests_toolbelt.sessions import BaseUrlSession  # type: ignore
from urllib3.exceptions import HTTPError as Urllib3HTTPError
from urllib3.util.retry import Retry

from cwms.cwms_types import JSON, RequestParams

# Specify the default API root URL and version.
API_ROOT = "https://cwms-data.usace.army.mil/cwms-data/"
API_VERSION = 2
logger = logging.getLogger(__name__)

# Specify whether LRTS will use new ID format
USE_NEW_LRTS_IDS = False

# Seconds to wait for each connection attempt. Without a limit, an unreachable host is
# left to the operating system, which can take over two minutes per attempt.
CONNECT_TIMEOUT = 10


class _TimeoutAdapter(adapters.HTTPAdapter):
    """Limit the time to connect for requests which do not set their own timeout.

    The time to respond is not limited, because large requests can take minutes.
    """

    def send(
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: Any = None,
        verify: Any = True,
        cert: Any = None,
        proxies: Any = None,
    ) -> Response:
        if timeout is None:
            timeout = (CONNECT_TIMEOUT, None)
        return super().send(
            request,
            stream=stream,
            timeout=timeout,
            verify=verify,
            cert=cert,
            proxies=proxies,
        )


# Initialize a non-authenticated session with the default root URL and set default pool connections.

retry_strategy = Retry(
    total=6,
    backoff_factor=0.5,
    status_forcelist=[
        403,
        429,
        502,
        503,
        504,
    ],  # Example: also retry on these HTTP status codes
    allowed_methods=["GET", "PUT", "POST", "PATCH", "DELETE"],  # Methods to retry
    raise_on_status=False,
)
SESSION = sessions.BaseUrlSession(base_url=API_ROOT)
adapter = _TimeoutAdapter(
    pool_connections=100, pool_maxsize=100, max_retries=retry_strategy
)
SESSION.mount("https://", adapter)
SESSION.mount("http://", adapter)


class InvalidVersion(Exception):
    pass


class ApiError(Exception):
    """CWMS Data Api Error.

    Light wrapper around a response-like object (e.g., requests.Response or a
    test stub with url, status_code, reason, and content attributes). Produces
    a concise, single-line error message with an optional hint.
    """

    def __init__(self, response: Response, message: Optional[str] = None):
        self.response = response
        self.message = message

    def __str__(self) -> str:
        # Include the request URL in the error message.
        message = f"CWMS API Error ({self.response.url}) {self.response.status_code}"
        request = getattr(self.response, "request", None)
        if request is not None:
            message += f" {request.method}"

        # If a reason is provided in the response, add it to the message.
        if reason := self.response.reason:
            message += f" {reason}"

        message += "."
        if self.message:
            message += f" {self.message}"

        # Add additional context to help the user resolve the issue.
        hint = self.hint()
        if hint:
            message += f" {hint}"

        # Optional content (decoded if bytes)
        content = getattr(self.response, "content", None)
        if content:
            if isinstance(content, bytes):
                text = content.decode("utf-8", errors="replace")
            else:
                text = str(content)
            message += f" {text}"

        return message

    def hint(self) -> str:
        """Return a short hint based on HTTP status code."""
        status = getattr(self.response, "status_code", None)

        if status == 429:
            return "Too many requests made."
        if status == 400:
            return "Check that your parameters are correct."
        if status == 404:
            request = getattr(self.response, "request", None)
            if request is not None and request.method != "GET":
                return "Check the CDA response body for the failed operation."
            return "May be the result of an empty query."

        # No hint for other codes
        return ""


class NotFoundError(ApiError):
    """Raised when a requested CDA resource does not exist."""


class PermissionError(ApiError):
    """Raised when the CDA request is not authorized for the current caller."""


class BatchError(RuntimeError):
    """A concurrent operation failed; ``failures`` retains every original exception.

    Each failure is a (series or chunk description, exception) pair. Successful
    writes are not rolled back. This remains compatible with RuntimeError handlers.
    """

    def __init__(self, message: str, failures: list[tuple[str, Exception]]):
        self.failures = failures
        super().__init__(
            message
            + "\n"
            + "\n".join(f"{context}: {error}" for context, error in failures)
        )


def _unwrap_retry_error(
    error: RequestsRetryError,
) -> Union[RequestException, Urllib3HTTPError]:
    """Unwrap transport errors; retain RetryError for other causes.

    Unknown causes remain available through the original wrapper's chain or args.
    """

    current: Exception = error
    cause = error.__cause__
    while isinstance(cause, Exception):
        current = cause
        cause = cause.__cause__

    if current is error and error.args:
        first_arg = error.args[0]
        if isinstance(first_arg, Exception):
            current = first_arg
            reason = getattr(current, "reason", None)
            while isinstance(reason, Exception):
                current = reason
                reason = getattr(current, "reason", None)

    if isinstance(current, (RequestException, Urllib3HTTPError)):
        return current
    return error


def init_session(
    *,
    api_root: Optional[str] = None,
    api_key: Optional[str] = None,
    token: Optional[str] = None,
    pool_connections: int = 100,
    use_new_lrts_format: bool = False,
) -> BaseUrlSession:
    """Specify a root URL and authentication credentials for the CWMS Data API.

    This function can be used to change the root URL used when interacting with the CDA.
    All API calls made after this function is called will use the specified URL. If
    authentication credentials are given they will be included in all future request
    headers.

    Keyword Args:
        api_root (optional): The root URL for the CWMS Data API.
        api_key (optional): An authentication key.
        token (optional): A Keycloak access token. If both token and api_key are
            provided, token is used.
        pool_connections (optional): Number of host pools and reusable connections
            per host when creating a session with api_root. Defaults to 100 for
            both HTTP and HTTPS; this is not a limit on concurrent requests.

    Returns:
        Returns the updated session object.
    """

    global SESSION, USE_NEW_LRTS_IDS
    if api_root:
        # Ensure the API_ROOT ends with a single slash
        api_root = api_root.rstrip("/") + "/"
        logging.debug(f"Initializing root URL: api_root={api_root}")
        SESSION = sessions.BaseUrlSession(base_url=api_root)
        adapter = _TimeoutAdapter(
            pool_connections=pool_connections,
            pool_maxsize=pool_connections,
            max_retries=retry_strategy,
        )
        SESSION.mount("https://", adapter)
        SESSION.mount("http://", adapter)
    if token:
        if api_key:
            logging.warning(
                "Both token and api_key were provided to init_session(); using token for Authorization."
            )
        # Ensure we don't provide the bearer text twice
        if token.lower().startswith("bearer "):
            token = token[7:]
        SESSION.headers.update(
            {
                "Authorization": "Bearer " + token,
                "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
            }
        )
    elif api_key:
        if api_key.startswith("apikey "):
            api_key = api_key.replace("apikey ", "")
        SESSION.headers.update(
            {
                "Authorization": "apikey " + api_key,
                "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
            }
        )

    USE_NEW_LRTS_IDS = use_new_lrts_format

    return SESSION


def return_base_url() -> str:
    """returns the base URL for the CDA instance that is connected to.

    Returns:
        str: base URL
    """

    return str(SESSION.base_url)


def set_use_new_lrts_ids(state: bool) -> None:
    """Sets whether the new LRTS identifer format is used for subsequent operations.

    The old Local Regular Time Series (LRTS) identifier format is the same as the
    Pseudo-Regular Time Series (PRTS) identifier format, where both prepend a tilde
    character ('~') to valid Regular Time Series (RTS) interval identifiers (e.g.,
    ~6Hours, ~1Day).

    The new LRTS identifiers instead append "Local" to valid RTS interval identifiers
    (e.g., 6HoursLocal, 1DayLocal), leaving the old format to specify only PRTS.

    Args:
        state: Whether the new LRTS identifier format is used
    """

    global USE_NEW_LRTS_IDS

    USE_NEW_LRTS_IDS = state


def get_use_new_lrts_ids() -> bool:
    """Gets whether the new LRTS identifer format is used for subsequent operations.

    The old Local Regular Time Series (LRTS) identifier format is the same as the
    Pseudo-Regular Time Series (PRTS) identifier format, where both prepend a tilde
    character ('~') to valid Regular Time Series (RTS) interval identifiers (e.g.,
    ~6Hours, ~1Day).

    The new LRTS identifiers instead append "Local" to valid RTS interval identifiers
    (e.g., 6HoursLocal, 1DayLocal), leaving the old format to specify only PRTS.

    Returns:
        Whether the new LRTS identifier format is used
    """

    global USE_NEW_LRTS_IDS

    return USE_NEW_LRTS_IDS


def api_version_text(api_version: int) -> str:
    """Initialize CDA request headers.

    The CDA supports multiple versions. To request a specific version, the version number
    must be included in the request headers.

    Args:
        api_version: The CDA version to use for the request.

    Returns:
        A dict containing the request headers.

    Raises:
        InvalidVersion: If an unsupported API version is specified.
    """

    if api_version == 1:
        version = "application/json"
    elif api_version == 2:
        version = "application/json;version=2"
    elif api_version == 102:
        version = "application/xml;version=2"
    else:
        raise InvalidVersion(f"API version {api_version} is not supported.")

    return version


def get_xml(
    endpoint: str,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> Any:
    """Make a GET request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record(s).
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        The deserialized JSON response data.

    Raises:
        ApiError: If an error response is return by the API.
    """
    # Wrap the primary get for backwards compatibility
    return get(endpoint=endpoint, params=params, api_version=api_version)


def _process_response(response: Response) -> Any:
    if not response.content:
        return {}
    try:
        # Avoid case sensitivity issues with the content type header
        content_type = response.headers.get("Content-Type", "").lower()
        # Most CDA content is JSON
        if "application/json" in content_type or not content_type:
            return cast(JSON, response.json())
        # Use automatic charset detection with .text
        if "text/plain" in content_type or "text/" in content_type:
            return response.text
        if content_type.startswith("image/"):
            return base64.b64encode(response.content).decode("utf-8")
        # Handle excel content types
        if content_type in [
            "application/vnd.ms-excel",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ]:
            return response.content
        # Fallback for remaining content types
        return response.content.decode("utf-8")
    except JSONDecodeError as error:
        raise ApiError(response, "Invalid JSON in CDA response.") from error


def _check_response(response: Response, method: str, endpoint: str) -> None:
    """Record request outcomes without logging credentials or request bodies."""
    logger.debug("CDA %s %s returned HTTP %s", method, endpoint, response.status_code)
    if not response.ok:
        raise ApiError(response)


def get(
    endpoint: str,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> Any:
    """Make a GET request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record(s).
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        The deserialized JSON response data.

    Raises:
        ApiError: If an error response is return by the API.
    """

    headers = {
        "Accept": api_version_text(api_version),
        "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
    }
    try:
        with SESSION.get(endpoint, params=params, headers=headers) as response:
            _check_response(response, "GET", endpoint)
            return _process_response(response)
    except RequestsRetryError as error:
        cause = _unwrap_retry_error(error)
        if cause is error:
            raise
        raise cause from error
    except RequestException as error:
        logger.debug("CDA GET %s failed: %s", endpoint, type(error).__name__)
        raise


def get_with_paging(
    selector: str,
    endpoint: str,
    params: RequestParams,
    *,
    api_version: int = API_VERSION,
) -> Any:
    """Make a GET request to the CWMS Data API with paging.

    Args:
        endpoint: The CDA endpoint for the record(s).
        selector: The json key that will be merged though each page call
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        The deserialized JSON response data.

    Raises:
        ApiError: If an error response is return by the API.
    """

    first_pass = True
    while (params["page"] is not None) or first_pass:
        temp = get(endpoint, params, api_version=api_version)
        if first_pass:
            response = temp
        else:
            response[selector] = response[selector] + temp[selector]
        if "next-page" in temp.keys():
            params["page"] = temp["next-page"]
        else:
            params["page"] = None
        first_pass = False
    return response


def _post_function(
    endpoint: str,
    data: Any,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> Any:

    # post requires different headers than get for
    headers = {
        "accept": "*/*",
        "Content-Type": api_version_text(api_version),
        "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
    }
    if isinstance(data, dict) or isinstance(data, list):
        data = json.dumps(data)
    try:
        with SESSION.post(
            endpoint, params=params, headers=headers, data=data
        ) as response:
            _check_response(response, "POST", endpoint)
            return response
    except RequestsRetryError as error:
        cause = _unwrap_retry_error(error)
        if cause is error:
            raise
        raise cause from error
    except RequestException as error:
        logger.debug("CDA POST %s failed: %s", endpoint, type(error).__name__)
        raise


def post(
    endpoint: str,
    data: Any,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> None:
    """Make a POST request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record type.
        data: A dict containing the new record data. Must be JSON-serializable.
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        None

    Raises:
        ApiError: If an error response is return by the API.
    """
    _post_function(endpoint=endpoint, data=data, params=params, api_version=api_version)


def post_with_returned_data(
    endpoint: str,
    data: Any,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> Any:
    """Make a POST request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record type.
        data: A dict containing the new record data. Must be JSON-serializable.
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        The response data.

    Raises:
        ApiError: If an error response is return by the API.
    """

    response = _post_function(
        endpoint=endpoint, data=data, params=params, api_version=api_version
    )
    return _process_response(response)


def patch(
    endpoint: str,
    data: Optional[Any] = None,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
) -> None:
    """Make a PATCH request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record.
        data: A dict containing the updated record data. Must be JSON-serializable.
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.

    Returns:
        The deserialized JSON response data.

    Raises:
        ApiError: If an error response is return by the API.
    """

    headers = {
        "accept": "*/*",
        "Content-Type": api_version_text(api_version),
        "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
    }

    if isinstance(data, (dict, list)):
        data = json.dumps(data)
    try:
        with SESSION.patch(
            endpoint, params=params, headers=headers, data=data
        ) as response:
            _check_response(response, "PATCH", endpoint)
    except RequestsRetryError as error:
        cause = _unwrap_retry_error(error)
        if cause is error:
            raise
        raise cause from error
    except RequestException as error:
        logger.debug("CDA PATCH %s failed: %s", endpoint, type(error).__name__)
        raise


def delete(
    endpoint: str,
    params: Optional[RequestParams] = None,
    *,
    api_version: int = API_VERSION,
    data: Optional[Any] = None,
) -> None:
    """Make a DELETE request to the CWMS Data API.

    Args:
        endpoint: The CDA endpoint for the record.
        params (optional): Query parameters for the request.

    Keyword Args:
        api_version (optional): The CDA version to use for the request. If not specified,
            the default API_VERSION will be used.
        data (optional): Request body, JSON-encoded for dictionaries and lists.

    Raises:
        ApiError: If an error response is return by the API.
    """

    headers = {
        "Accept": api_version_text(api_version),
        "X-CWMS-LRTS-Formatting": str(USE_NEW_LRTS_IDS).lower(),
    }
    kwargs: dict[str, Any] = {}
    if data is not None:
        headers["Content-Type"] = api_version_text(api_version)
        kwargs["data"] = json.dumps(data) if isinstance(data, (dict, list)) else data
    try:
        with SESSION.delete(
            endpoint, params=params, headers=headers, **kwargs
        ) as response:
            _check_response(response, "DELETE", endpoint)
    except RequestsRetryError as error:
        cause = _unwrap_retry_error(error)
        if cause is error:
            raise
        raise cause from error
    except RequestException as error:
        logger.debug("CDA DELETE %s failed: %s", endpoint, type(error).__name__)
        raise
