import helper  # noqa
import unittest
import asyncio
import time
import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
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


def make_app(handler):
    app = web.Application()
    app.router.add_post("/db/query", handler)
    return app


async def recorded_timeout(timeout):
    async with TestServer(make_app(ok)) as server:
        async with aiohttp.ClientSession() as session:
            recorder = RecordingSession(session)
            conn = rqdb.connect_async([f"{server.host}:{server.port}"], timeout=timeout)
            conn.session = recorder
            await conn.discover_leader_with_host(server.host, server.port)
            return recorder.request_kwargs[0].get("timeout", "<not passed>")


class Test(unittest.TestCase):
    @async_test
    async def test_number_builds_client_timeout(self):
        self.assertEqual(
            aiohttp.ClientTimeout(connect=3, sock_read=3, total=30),
            await recorded_timeout(3),
        )

    @async_test
    async def test_client_timeout_is_used_as_given(self):
        timeout = aiohttp.ClientTimeout(total=7, sock_connect=2)
        self.assertIs(timeout, await recorded_timeout(timeout))

    @async_test
    async def test_none_passes_no_timeout(self):
        self.assertEqual("<not passed>", await recorded_timeout(None))

    @async_test
    async def test_none_lets_session_timeout_apply(self):
        async with TestServer(make_app(slow)) as server:
            session_timeout = aiohttp.ClientTimeout(sock_read=0.1)
            async with aiohttp.ClientSession(timeout=session_timeout) as session:
                conn = rqdb.connect_async(
                    [f"{server.host}:{server.port}"], timeout=None
                )
                conn.session = session
                started = time.perf_counter()
                with self.assertRaises(ConnectError):
                    await conn.discover_leader_with_host(server.host, server.port)
                self.assertLess(time.perf_counter() - started, 1)


if __name__ == "__main__":
    unittest.main()
