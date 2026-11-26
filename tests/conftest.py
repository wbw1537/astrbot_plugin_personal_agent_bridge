from contextlib import AsyncExitStack

import pytest
from aiohttp import web

from personal_agent_bridge.client import PersonalAgentClient

TEST_TOKEN = "synthetic-personal-agent-test-token"
TURN = {
    "text": "hello",
    "session_id": "test-session",
    "principal_id": "demo",
    "origin_surface_id": "test-surface",
}


@pytest.fixture
def token_file(tmp_path):
    path = tmp_path / "agent.token"
    path.write_text(f"{TEST_TOKEN}\n", encoding="utf-8")
    return path


@pytest.fixture
async def serve():
    async with AsyncExitStack() as stack:

        async def start(*routes):
            app = web.Application()
            app.add_routes(routes)
            runner = web.AppRunner(app, shutdown_timeout=0.1)
            await runner.setup()
            stack.push_async_callback(runner.cleanup)
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            host, port = runner.addresses[0]
            return f"http://{host}:{port}"

        yield start


@pytest.fixture
async def make_client(token_file):
    async with AsyncExitStack() as stack:

        def create(url, **kwargs):
            client = PersonalAgentClient(url, token_file, **kwargs)
            stack.push_async_callback(client.close)
            return client

        yield create


async def sse(request, *chunks):
    response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await response.prepare(request)
    for chunk in chunks:
        await response.write(chunk.encode("utf-8"))
    return response
