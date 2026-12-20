import helper  # noqa
import unittest
import asyncio
import time
from typing import Set, Tuple, cast
import aiohttp
from aiohttp import web
from aiohttp.test_utils import BaseTestServer, TestServer
import rqdb
from rqdb.errors import ConnectError


def async_test(func):
    def wrapper(*args, **kwargs):
        asyncio.run(func(*args, **kwargs))

    return wrapper


class RecordingSession:
    def __init__(self, session):
        self.session = session
        self.request_kwargs = []

    def request(self, method, url, **kwargs):
        self.request_kwargs.append(kwargs)
        return self.session.request(method, url, **kwargs)


async def ok(request):
    return web.json_response({"results": [{}]})


async def slow(request):
    await asyncio.sleep(2)
    return web.json_response({"results": [{}]})


def serve(handler):
    app = web.Application()
    app.router.add_post("/db/query", handler)
    return TestServer(app)


def address(server: BaseTestServer) -> Tuple[str, int]:
    assert server.port is not None
    return server.host, server.port


def hosts(*servers: BaseTestServer):
    return [f"{host}:{port}" for host, port in map(address, servers)]


async def query(conn, initial_host=None):
    response = await conn.fetch_response(
        "POST", "/db/query", json=[["SELECT 1"]], initial_host=initial_host
    )
    response.release()


class Test(unittest.TestCase):
    @async_test
    async def test_provided_session_timeout_applies(self):
        async with serve(slow) as server:
            timeout = aiohttp.ClientTimeout(sock_read=0.1)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                conn = rqdb.connect_async(hosts(server), session=session)
                started = time.perf_counter()
                with self.assertRaises(ConnectError):
                    await conn.discover_leader_with_host(*address(server))
                self.assertLess(time.perf_counter() - started, 1)

    @async_test
    async def test_query_fails_over_when_provided_session_times_out(self):
        async with serve(slow) as hung, serve(ok) as healthy:
            timeout = aiohttp.ClientTimeout(sock_read=0.3)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                conn = rqdb.connect_async(
                    hosts(hung, healthy), session=session, log=False
                )
                started = time.perf_counter()
                await query(conn, initial_host=address(hung))
                self.assertLess(time.perf_counter() - started, 1)

    @async_test
    async def test_expired_total_is_raised_without_trying_another_node(self):
        healthy_hits = 0

        async def count(request):
            nonlocal healthy_hits
            healthy_hits += 1
            return web.json_response({"results": [{}]})

        async with serve(slow) as hung, serve(count) as healthy:
            timeout = aiohttp.ClientTimeout(total=0.3)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                conn = rqdb.connect_async(
                    hosts(hung, healthy), session=session, log=False
                )
                with self.assertRaises(asyncio.TimeoutError):
                    await query(conn, initial_host=address(hung))
        self.assertEqual(0, healthy_hits)

    @async_test
    async def test_provided_session_is_not_closed(self):
        async with serve(ok) as server:
            async with aiohttp.ClientSession() as session:
                async with rqdb.connect_async(hosts(server), session=session) as conn:
                    self.assertIs(session, conn.session)
                    await query(conn)
                self.assertFalse(session.closed)
                self.assertIs(session, conn.session)
                await query(conn)

    @async_test
    async def test_connections_share_the_provided_session_pool(self):
        client_ports: Set[int] = set()

        async def record_port(request):
            assert request.transport is not None
            client_ports.add(request.transport.get_extra_info("peername")[1])
            return web.json_response({"results": [{}]})

        async with serve(record_port) as server:
            async with aiohttp.ClientSession() as session:
                for _ in range(5):
                    await query(rqdb.connect_async(hosts(server), session=session))
        self.assertEqual(1, len(client_ports))

    @async_test
    async def test_own_session_is_closed_on_exit(self):
        async with serve(ok) as server:
            async with rqdb.connect_async(hosts(server)) as conn:
                session = conn.session
                await query(conn)
            assert session is not None
            self.assertTrue(session.closed)

    @async_test
    async def test_assigned_session_still_gets_request_timeout(self):
        async with serve(ok) as server:
            async with aiohttp.ClientSession() as session:
                recorder = RecordingSession(session)
                conn = rqdb.connect_async(hosts(server), timeout=3)
                conn.session = cast(aiohttp.ClientSession, recorder)
                await conn.discover_leader_with_host(*address(server))
                await query(conn)
                expected = aiohttp.ClientTimeout(connect=3, sock_read=3, total=30)
                self.assertEqual(
                    [expected, expected],
                    [kwargs["timeout"] for kwargs in recorder.request_kwargs],
                )


if __name__ == "__main__":
    unittest.main()
