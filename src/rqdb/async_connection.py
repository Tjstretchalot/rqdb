from dataclasses import dataclass
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Tuple,
    Union,
    Protocol,
    cast as typing_cast,
    TYPE_CHECKING,
)
from rqdb.errors import (
    ConnectError,
    MaxAttemptsError,
    MaxRedirectsError,
    UnexpectedResponse,
)
import rqdb.logging
import random
import aiohttp
from rqdb.async_cursor import AsyncCursor
import sys
import inspect
import secrets
import time
import urllib.parse
from typing import TypeVar
from rqdb.types import DEFAULT_READ_CONSISTENCY, ReadConsistency

if TYPE_CHECKING:
    from rqdb.result import BulkResult


class SyncWritableIO(Protocol):
    def write(self, data: bytes, /) -> Any: ...


class AsyncWritableIO(Protocol):
    async def write(self, data: bytes, /) -> Any: ...


@dataclass(frozen=True)
class FetchResponseFullResult:
    response: aiohttp.ClientResponse
    """The underlying response"""

    method: Literal["GET", "POST"]
    """The method attempted"""

    uri: str
    """The uri attempted"""

    json: Any
    """The json data sent with the request or None"""

    headers: Optional[Dict[str, Any]]
    """The headers sent with the request"""

    requested_initial_host: Optional[Tuple[str, int]]
    """The value provided for initial_host to the request; if None, we
    selected a random host, otherwise, we tried the provided host first
    """

    node_path: List[Tuple[str, Exception]]
    """The nodes that failed before we got to the final host"""

    lazy_query_info: Optional[rqdb.logging.QueryInfoLazy]
    """The query info provided, which may require calling to get the actual
    values
    """

    slow_query_handled_on_success: bool
    """If we were told that slow queries on successful (200-299) status codes
    would be handled by the caller (True) or us (False)
    """

    host: Tuple[str, int]
    """The final host attempted as a (hostname, port) pair"""

    started_at_wall: float
    """The time we started the final host attempt in seconds since the epoch. This
    is useful primarily if you are interested in understanding if the request
    took a long time because of retries (usually not that interesting) or
    because the actual request took a long time for us to process (usually more
    interesting).
    """

    ended_at_wall: float
    """The time we ended the final host attempt in seconds since the epoch. This
    is useful primarily if you are interested in understanding if the request
    took a long time because of retries (usually not that interesting) or
    because the actual request took a long time for us to process (usually more
    interesting).
    """

    request_time_perf: float
    """The time it took to make the request in fractional seconds on our
    performance clock. This is not affected by changes to the local clock
    but is still affected by network latency or local cpu contention
    """

    response_size_bytes: int
    """The size of the response in bytes; generally for checking if the
    request time could reasonably be explained by transfer speed because of
    a query without a limit. For this to be accurate the server needs to
    give us an accurate Content-Length header, since we don't read the response
    eagerly.
    """


T = TypeVar("T")


class AsyncConnection:
    """Describes an asynchronous description of a pool of nodes which
    make up a rqlite cluster. There is no actual connection in this
    class, however the name is chosed to signify its similarity to
    a Connection in a DBAPI 2.0 style api.
    """

    def __init__(
        self,
        hosts: List[str],
        timeout: int = 5,
        max_redirects: int = 2,
        max_attempts_per_host: int = 2,
        read_consistency: ReadConsistency = DEFAULT_READ_CONSISTENCY,
        freshness: str = "5m",
        log: Union[rqdb.logging.LogConfig, bool] = True,
        session: Optional[aiohttp.ClientSession] = None,
    ):
        """Initializes a new synchronous Connection. This is typically
        called with the alias rqlite.connect

        Args:
            hosts (list[str]): A list of hostnames or ip addresses where
                the rqlite cluster is running. Each address can be a
                host:port pair - if the port is omitted, the default
                port of 4001 is used. If the host is specified in ipv6
                format, then it should be surrounded in square brackets
                if the port is specified, i.e., [::1]:4001.

            timeout (int): The number of seconds to wait for a response
                from a host before giving up. Not used when `session` is
                given; the session's own timeout applies instead.

            max_redirects (int): The maximum number of redirects to follow
                when executing a query.

            max_attempts_per_host (int): The maximum number of attempts to
                make to a given host before giving up.

            read_consistency (str): The read consistency to use for cursors
                by default.

            freshness (str): Default freshness value for none-consistency reads.
                Guarrantees the response is no more stale than the given duration,
                specified as a golang Duration string, e.g., "5m" for 5 minutes

            log (bool or LogConfig): If True, logs will have the default settings.
                If False, logs will be disabled. If a LogConfig, the
                configuration of the logs.

            session (aiohttp.ClientSession or None): A session to send
                requests with, e.g. one shared by many connections. Its own
                configuration, including its timeout, applies to every request;
                without an explicit timeout that is aiohttp's default
                (currently `total=300, sock_connect=30`, no `sock_read`).
                The caller owns it: the connection can be used without
                `async with`, and exiting the connection does not close the
                session. If None, the connection opens its own session on
                `async with` and closes it on exit.
        """
        if log is True:
            log_config = rqdb.logging.LogConfig()
        elif log is False:
            log_config = rqdb.logging.DISABLED_LOG_CONFIG
        else:
            log_config = log

        self.hosts: List[Tuple[str, int]] = [parse_host(h) for h in hosts]
        """The host addresses to connect to as a list of (hostname, port) pairs."""

        self.timeout: int = timeout
        """The number of seconds to wait for a response from a node. Not used
        when a session is provided."""

        self.max_redirects: int = max_redirects
        """The maximum number of redirects to follow when executing a query."""

        self.max_attempts_per_host: int = max_attempts_per_host
        """The maximum number of attempts to make to a node before giving up. We
        will attempt all nodes in a random order this many times per node before
        giving up.
        """

        self.read_consistency: ReadConsistency = read_consistency
        """The default read consistency when initializing cursors."""

        self.freshness: str = freshness
        """Default freshness value for none-consistency reads."""

        self.log_config = log_config
        """The log configuration for this connection and all cursors it creates."""

        self.session: Optional[aiohttp.ClientSession] = session
        """The aiohttp session used to make requests to the cluster."""

        self._owns_session: bool = session is None
        """True if the connection opens and closes its own session."""

    async def __aenter__(self) -> "AsyncConnection":
        """Initializes the client session, unless the caller provided one"""
        if self._owns_session:
            self.session = aiohttp.ClientSession()
            await self.session.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Closes the client session, unless the caller provided it"""
        if not self._owns_session:
            return
        session = self.session
        assert session is not None, "Exiting connection without entering it"
        self.session = None
        await session.__aexit__(exc_type, exc_val, exc_tb)

    def cursor(
        self,
        read_consistency: Optional[ReadConsistency] = None,
        freshness: Optional[str] = None,
    ) -> "AsyncCursor":
        """Creates a new cursor for this connection.

        Args:
            read_consistency: The read consistency to use for this cursor. If
                None, the default read consistency for this connection will be
                used.
            freshness: The freshness value to use for this cursor. If None,
                the default freshness value for this connection will be used.

        Returns:
            A new cursor for this connection.
        """
        if read_consistency is None:
            read_consistency = self.read_consistency
        if freshness is None:
            freshness = self.freshness
        return AsyncCursor(self, read_consistency, freshness)

    def _request_timeout(self, session: aiohttp.ClientSession) -> aiohttp.ClientTimeout:
        # aiohttp replaces the session timeout with a per-request one rather
        # than merging them, so a provided session keeps its own.
        if not self._owns_session:
            return session.timeout
        return aiohttp.ClientTimeout(
            connect=self.timeout,
            sock_read=self.timeout,
            total=self.timeout * 10,
        )

    async def try_hosts(
        self,
        attempt_host: Callable[
            [Tuple[str, int], List[Tuple[str, Exception]]],
            Awaitable[Optional[T]],
        ],
        /,
        *,
        initial_host: Optional[Tuple[str, int]] = None,
    ) -> T:
        """Given a function like

        ```py
        async def attempt_host(host: Tuple[str, int], node_path: List[Tuple[str, Exception]]) -> Optional[str]:
            try:
                # do something with the host
                return 'result'
            except Exception as e: # only catch exceptions that should continue to the next host
                node_path.append((host, e))
                return None
        ```

        This will call `attempt_host` on each host in the connection in a random
        order until a non-None value is returned or the maximum number of attempts
        per host is reached.

        Args:
            attempt_host: The function to call on each host. It should return None
                if the host failed but we should continue to the next host, or a
                non-None value if the host succeeded. It should raise an exception if
                the host failed and we should not continue to the next host.
            initial_host: The host to try first. If None, a random host will be chosen.
                This does not need to be a host in self.hosts, but if it is not, it
                will not be included in the count for the maximum number of attempts
        Raises:
            MaxAttemptsError: If the maximum number of attempts is reached before
                we get a successful response.
            Exception: any errors raised by `attempt_host`
        """
        node_path: List[Tuple[str, Exception]] = []

        first_node_idx: Optional[int] = None
        if initial_host is not None:
            try:
                first_node_idx = self.hosts.index(initial_host)
            except ValueError:
                if resp := await attempt_host(initial_host, node_path):
                    return resp

        if first_node_idx is None:
            first_node_idx = random.randrange(0, len(self.hosts))

        if resp := await attempt_host(self.hosts[first_node_idx], node_path):
            return resp

        remaining_nodes = [
            h for idx, h in enumerate(self.hosts) if idx != first_node_idx
        ]
        random.shuffle(remaining_nodes)
        node_ordering = [self.hosts[first_node_idx]] + remaining_nodes
        index = 0
        attempt = 1

        while True:
            if index + 1 < len(self.hosts):
                index += 1
            else:
                index = 0
                attempt += 1
                if attempt > self.max_attempts_per_host:
                    break

            if resp := await attempt_host(node_ordering[index], node_path):
                return resp

        raise MaxAttemptsError(node_path)

    async def fetch_response(
        self,
        method: Literal["GET", "POST"],
        uri: str,
        json: Any = None,
        headers: Optional[dict] = None,
        initial_host: Optional[Tuple[str, int]] = None,
        query_info: Optional[rqdb.logging.QueryInfoLazy] = None,
        slow_query_handled_on_success: bool = False,
    ) -> aiohttp.ClientResponse:
        """Fetches a response from the server by requesting it from a random node. If
        a connection error occurs, this method will retry the request on a different
        node until it succeeds or the maximum number of attempts is reached.

        Prefer fetch_response_full in most circumstances, which has the same signature
        but provides more information in the response.

        Args:
            method (str): The HTTP method to use for the request.
            uri (str): The URI of the request.
            json (dict): The json data to send with the request.
            headers (dict): The headers to send with the request.
            initial_host (Optional[Tuple[str, int]]): The host to try first. If None,
                a random host will be chosen.
            query_info (Optional[rqdb.logging.QueryInfo]): The query info for slow
                query logging, or None to disable slow query logging regardless of
                the log configuration.
            slow_query_handled_on_success (bool): If true, the caller assumes responsibility
                for slow query logging if the response is "successful" (i.e., status code
                200-299, which could still mean the SQL query failed). This is desirable if
                more granular timing information is available in the response body, such that
                we can discount the effect of the async thread being blocked on the response
                time, or we can more accurately determine which part of the request took time.

        Returns:
            aiohttp.ClientResponse: If a successful response is received, it is returned.
                It has already been __aenter__'d.

        Raises:
            MaxAttemptsError: If the maximum number of attempts is reached before
                we get a successful response.
            UnexpectedResponse: If one of the rqlite nodes returns a response
                we didn't expect
        """
        res = await self.fetch_response_full(
            method,
            uri,
            json,
            headers,
            initial_host,
            query_info,
            slow_query_handled_on_success,
        )
        return res.response

    async def fetch_response_full(
        self,
        method: Literal["GET", "POST"],
        uri: str,
        json: Any = None,
        headers: Optional[dict] = None,
        initial_host: Optional[Tuple[str, int]] = None,
        query_info: Optional[rqdb.logging.QueryInfoLazy] = None,
        slow_query_handled_on_success: bool = False,
    ) -> FetchResponseFullResult:
        """Fetches a response from the server by requesting it from a random node. If
        a connection error occurs, this method will retry the request on a different
        node until it succeeds or the maximum number of attempts is reached.

        Args:
            method (str): The HTTP method to use for the request.
            uri (str): The URI of the request.
            json (dict): The json data to send with the request.
            headers (dict): The headers to send with the request.
            initial_host (Optional[Tuple[str, int]]): The host to try first. If None,
                a random host will be chosen.
            query_info (Optional[rqdb.logging.QueryInfo]): The query info for slow
                query logging, or None to disable slow query logging regardless of
                the log configuration.
            slow_query_handled_on_success (bool): If true, the caller assumes responsibility
                for slow query logging if the response is "successful" (i.e., status code
                200-299, which could still mean the SQL query failed). This is desirable if
                more granular timing information is available in the response body, such that
                we can discount the effect of the async thread being blocked on the response
                time, or we can more accurately determine which part of the request took time.

        Returns:
            FetchResponseFullResult: If a successful response is received, it is returned.
                The response has already been __aenter__'d.

        Raises:
            MaxAttemptsError: If the maximum number of attempts is reached before
                we get a successful response.
            UnexpectedResponse: If one of the rqlite nodes returns a response
                we didn't expect
        """

        async def attempt_host(
            host: Tuple[str, int], node_path: List[Tuple[str, Exception]]
        ) -> Optional[FetchResponseFullResult]:
            try:
                started_at_wall = time.time()
                started_at_perf = time.perf_counter()
                result = await self.fetch_response_with_host(
                    *host,
                    method,
                    uri,
                    json,
                    headers,
                )
                request_time_perf = time.perf_counter() - started_at_perf
                ended_at_wall = time.time()

                try:
                    response_size_bytes = int(result.headers.get("Content-Length", "0"))
                except ValueError:
                    response_size_bytes = 0

                response = FetchResponseFullResult(
                    response=result,
                    method=method,
                    uri=uri,
                    json=json,
                    headers=headers,
                    requested_initial_host=initial_host,
                    node_path=node_path,
                    lazy_query_info=query_info,
                    slow_query_handled_on_success=slow_query_handled_on_success,
                    host=host,
                    started_at_wall=started_at_wall,
                    ended_at_wall=ended_at_wall,
                    request_time_perf=request_time_perf,
                    response_size_bytes=response_size_bytes,
                )

                if (
                    not slow_query_handled_on_success
                    or result.status < 200
                    or result.status >= 300
                ):
                    self.process_slow_query_if_slow(response, None)

                return response
            except ConnectError as e:

                def msg_supplier(max_length: Optional[int]) -> str:
                    str_error = str(e)
                    if max_length is not None and len(str_error) > max_length:
                        str_error = str_error[:max_length] + "..."

                    return f"Failed to connect to node {e.host} - {str_error}"

                rqdb.logging.log(
                    self.log_config.connect_timeout, msg_supplier, exc_info=True
                )
                node_path.append((e.host, e))
            except MaxRedirectsError as e:

                def msg_supplier(max_length: Optional[int]) -> str:
                    str_redirect_path = str(e.redirect_path)
                    if max_length is not None and len(str_redirect_path) > max_length:
                        str_redirect_path = str_redirect_path[:max_length] + "..."

                    return f"Max redirects reached for node {e.host} (redirect path: {str_redirect_path})"

                rqdb.logging.log(
                    self.log_config.non_ok_response, msg_supplier, exc_info=True
                )
                node_path.append((e.host, e))
            except UnexpectedResponse as e:

                def msg_supplier(max_length: Optional[int]) -> str:
                    str_error = str(e)
                    if max_length is not None and len(str_error) > max_length:
                        str_error = str_error[:max_length] + "..."

                    return f"Unexpected response from node {e.host}: {str_error}"

                rqdb.logging.log(
                    self.log_config.non_ok_response, msg_supplier, exc_info=True
                )
                raise

        return await self.try_hosts(attempt_host, initial_host=initial_host)

    async def fetch_response_with_host(
        self,
        host: str,
        port: int,
        method: Literal["GET", "POST"],
        uri: str,
        json: Any = None,
        headers: Optional[dict] = None,
    ) -> aiohttp.ClientResponse:
        """Fetches a response from a particular host, and returns the status
        code and headers. The response body is written to the given destination.

        This will follow up to the maximum number of redirects.

        Args:
            host (str): The host to fetch the response from.
            port (int): The port to use when connecting to the host.
            method (str): The HTTP method to use.
            uri (str): The URI to fetch.
            json (dict): The JSON to send in the request body.
            headers (dict): The headers to send in the request in addition to the content type.
                The dictionary should be accessed only using lowercase keys.

        Returns:
            aiohttp.ClientResponse: The response from the server.

        Raises:
            ConnectTimeout: If the connection times out.
            MaxRedirectsError: If the maximum number of redirects is exceeded.
            UnexpectedResponse: If the server returns a response we didn't expect.
        """
        assert self.session is not None, "fetch_response_with_host before aenter"

        redirect_path = []
        original_host = f"http://{host}:{port}{uri}"
        current_host = original_host
        response = None
        while len(redirect_path) < self.max_redirects:
            try:
                response = await self.session.request(
                    method,
                    current_host,
                    json=json,
                    headers=headers,
                    timeout=self._request_timeout(self.session),
                    allow_redirects=False,
                )
                await response.__aenter__()

                if response.status in (301, 302, 303, 307, 308):
                    redirected_to = response.headers["Location"]
                    current_host = redirected_to
                    redirect_path.append(redirected_to)
                    await response.__aexit__(None, None, None)
                    continue

                if response.status < 200 or response.status > 299:
                    await response.__aexit__(None, None, None)
                    raise UnexpectedResponse(
                        current_host,
                        f"Unexpected response from {current_host}: {response.status} {response.reason}",
                    )

                return response
            except aiohttp.ClientConnectionError:
                if response is not None:
                    await response.__aexit__(*sys.exc_info())
                raise ConnectError(f"Connection to {host}:{port} failed", current_host)

        raise MaxRedirectsError(original_host, redirect_path)

    async def discover_leader(self) -> Tuple[str, int]:
        """Discovers the current leader for the cluster

        Returns:
            A tuple of (leader_host, leader_port)

        Raises:
            MaxAttemptsError: If the maximum number of attempts is reached before
                we get a successful response.
            UnexpectedResponse: If one of the rqlite nodes returns a response
                we didn't expect
        """

        async def attempt_host(
            host: Tuple[str, int], node_path: List[Tuple[str, Exception]]
        ) -> Optional[Tuple[str, int]]:
            try:
                return await self.discover_leader_with_host(*host)
            except ConnectError as e:

                def msg_supplier(max_length: Optional[int]) -> str:
                    str_error = str(e)
                    if max_length is not None and len(str_error) > max_length:
                        str_error = str_error[:max_length] + "..."

                    return f"Failed to connect to node {e.host} - {str_error}"

                rqdb.logging.log(
                    self.log_config.connect_timeout, msg_supplier, exc_info=True
                )
                node_path.append((e.host, e))
            except UnexpectedResponse as e:

                def msg_supplier(max_length: Optional[int]) -> str:
                    str_error = str(e)
                    if max_length is not None and len(str_error) > max_length:
                        str_error = str_error[:max_length] + "..."

                    return f"Unexpected response from node {e.host}: {str_error}"

                rqdb.logging.log(
                    self.log_config.non_ok_response, msg_supplier, exc_info=True
                )
                raise

        return await self.try_hosts(attempt_host)

    async def discover_leader_with_host(self, host: str, port: int) -> Tuple[str, int]:
        """Uses the given node in the cluster to discover the current leader
        for the cluster.

        Returns:
            A tuple of (leader_host, leader_port)

        Raises:
            ConnectTimeout: If the connection times out.
            UnexpectedResponse: If the server returns a response we didn't expect.
        """
        assert self.session is not None, "discover_leader_with_host before aenter"
        response = None
        try:
            response = await self.session.request(
                "POST",
                f"http://{host}:{port}/db/query?level=weak&redirect",
                json=[["SELECT 1"]],
                headers={"Content-Type": "application/json; charset=UTF-8"},
                timeout=self._request_timeout(self.session),
                allow_redirects=False,
            )
            await response.__aenter__()

            if response.status in (301, 302, 303, 307, 308):
                redirected_to = response.headers["Location"]
                await response.__aexit__(None, None, None)
                parsed_url = urllib.parse.urlparse(redirected_to)
                return parse_host(
                    parsed_url.netloc,
                    default_port=443 if parsed_url.scheme == "https" else 80,
                )

            if response.status < 200 or response.status > 299:
                await response.__aexit__(None, None, None)
                raise UnexpectedResponse(
                    host,
                    f"Unexpected response from {host}:{port}: {response.status} {response.reason}",
                )

            return (host, port)
        except aiohttp.ClientConnectionError:
            if response is not None:
                await response.__aexit__(*sys.exc_info())
            raise ConnectError(f"Connection to {host}:{port} failed", f"{host}:{port}")

    async def backup(
        self, file: Union[SyncWritableIO, AsyncWritableIO], /, raw: bool = False
    ) -> None:
        """Backup the database to a file.

        Args:
            file (file-like): The file to write the backup to. May be an asyncio
                stream, i.e., file.write may be a coroutine function.
            raw (bool): If true, the backup will be in raw SQL format. If false,
                the backup will be in the smaller sqlite format
        """
        path = "/db/backup"
        if raw:
            path += "?fmt=sql"

        request_id = secrets.token_hex(4)
        rqdb.logging.log(
            self.log_config.backup_start,
            lambda _: f"  [RQLITE BACKUP {{{request_id}}}] raw={raw}",
        )
        request_started_at = time.perf_counter()
        # It is much faster for us to discover the leader and fetch the backup
        # from the leader right now: https://github.com/rqlite/rqlite/issues/1551
        leader = await self.discover_leader()
        resp = await self.fetch_response("GET", path, initial_host=leader)
        is_coroutine = inspect.iscoroutinefunction(file.write)
        try:
            if is_coroutine:
                async_file = typing_cast(AsyncWritableIO, file)
                while True:
                    chunk = await resp.content.read(1024 * 4)
                    if not chunk:
                        break
                    await async_file.write(chunk)
            else:
                sync_file = typing_cast(SyncWritableIO, file)
                while True:
                    chunk = await resp.content.read(1024 * 4)
                    if not chunk:
                        break
                    sync_file.write(chunk)
        finally:
            await resp.__aexit__(None, None, None)

        time_taken = time.perf_counter() - request_started_at
        rqdb.logging.log(
            self.log_config.backup_end,
            lambda _: f"    {{{request_id}}} in {time_taken:.3f}s ->> backup fully written",
        )

    def process_slow_query_if_slow(
        self, response: FetchResponseFullResult, result: Optional["BulkResult"]
    ) -> None:
        """Checks if the given query was slow based on the response and result. If it was
        slow and slow query logging is enabled, the slow query log message will be created
        and sent to the log method.

        Args:
            response (FetchResponseFullResult): The response to check for slowness.
            result (BulkResult): The result of the query, if available. If available
                and it has timing information, we use that instead of the local timing
                to avoid confusing DB time with e.g. network time
        """
        if not self.log_config.slow_query or not self.log_config.slow_query.get(
            "enabled", True
        ):
            return
        if response.lazy_query_info is None:
            return
        config = typing_cast(
            rqdb.logging.SlowQueryLogMessageConfig,
            self.log_config.slow_query,
        )

        slow_threshold = config.get("threshold_seconds", 5)

        if result is None:
            if response.request_time_perf < slow_threshold:
                return
        elif result.time is not None:
            if result.time < slow_threshold:
                return
        else:
            if all(r.time is not None for r in result.items):
                if sum((r.time or 0) for r in result.items) < slow_threshold:
                    return
            elif response.request_time_perf < slow_threshold:
                return

        method_argspec = inspect.getfullargspec(config["method"])
        accepts_result_kwarg = (
            "result" in method_argspec.kwonlyargs or method_argspec.varkw is not None
        )
        config["method"](
            rqdb.logging.QueryInfo(
                operations=(
                    response.lazy_query_info.operations
                    if not callable(response.lazy_query_info.operations)
                    else response.lazy_query_info.operations()
                ),
                params=(
                    response.lazy_query_info.params
                    if not callable(response.lazy_query_info.params)
                    else response.lazy_query_info.params()
                ),
                request_type=(
                    response.lazy_query_info.request_type
                    if not callable(response.lazy_query_info.request_type)
                    else response.lazy_query_info.request_type()
                ),
                consistency=response.lazy_query_info.consistency,
                freshness=response.lazy_query_info.freshness,
            ),
            duration_seconds=response.request_time_perf,
            host=f"{response.host[0]}:{response.host[1]}",
            response_size_bytes=response.response_size_bytes,
            started_at=response.started_at_wall,
            ended_at=response.ended_at_wall,
            **({"result": result} if accepts_result_kwarg else {}),
        )


def parse_host(host: str, /, *, default_port: int = 4001) -> Tuple[str, int]:
    """Parses a host:port pair into an ip address and port.

    Args:
        host (str): A host:port pair, or just a host
        default_port (int): the port to assume if not specified; for configuration,
            this is 4001, for loading from the Location header, this depends on the
            protocol

    Returns:
        A tuple of (ip, port)
    """
    if not host:
        raise ValueError("host must not be empty")

    num_colons = host.count(":")
    if num_colons > 1:
        # ipv6; must be of the form [host]:port if port is specified
        if host[0] != "[":
            return host, 4001

        close_square_bracket_idx = host.find("]")
        return host[1:close_square_bracket_idx], int(
            host[close_square_bracket_idx + 1 :]
        )

    if num_colons == 0:
        return host, default_port

    hostname, port_str = host.split(":")
    return hostname, int(port_str)
