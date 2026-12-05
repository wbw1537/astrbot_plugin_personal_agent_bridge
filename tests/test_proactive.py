import asyncio
import json

import pytest
from aiohttp import web
from conftest import TEST_TOKEN, sse

from personal_agent_bridge import proactive
from personal_agent_bridge.proactive import ProactiveDeliveryWorker
from personal_agent_bridge.state import BridgeStateStore

GOOD_UMO = "test-platform:FriendMessage:fake-success-id"
BAD_UMO = "test-platform:FriendMessage:fake-failure-id"
MISSING_UMO = "missing:GroupMessage:fake-missing-id"


def test_state_is_atomic_and_sanitizes_errors(tmp_path, monkeypatch):
    path = tmp_path / "nested" / "state.json"
    state = BridgeStateStore(path)
    assert state.last_seq is None
    state.last_seq = 8
    state.last_event_at = "2026-01-01T00:00:00+00:00"
    state.delivered_count = 5
    state.failed_count = 2
    state.last_error = f"Bearer {TEST_TOKEN}\r\npassword=fake-password " + "x" * 250
    state.save()

    contents = path.read_text()
    assert TEST_TOKEN not in contents
    assert "fake-password" not in contents
    assert len(state.last_error) == 200
    restored = BridgeStateStore(path)
    assert restored.last_seq == 8
    assert restored.last_event_at == "2026-01-01T00:00:00+00:00"
    assert restored.delivered_count == 5
    assert restored.failed_count == 2
    assert restored.last_error == state.last_error

    def fail_replace(_source, _destination):
        raise OSError("synthetic write failure")

    monkeypatch.setattr("personal_agent_bridge.state.os.replace", fail_replace)
    state.last_seq = 9
    with pytest.raises(OSError, match="synthetic write failure"):
        state.save()
    assert path.read_text() == contents
    assert list(path.parent.iterdir()) == [path]


def test_invalid_state_is_safely_read(tmp_path, caplog):
    path = tmp_path / "state.json"
    path.write_text(TEST_TOKEN)
    assert BridgeStateStore(path).last_seq is None
    assert TEST_TOKEN not in caplog.text

    path.write_text(
        json.dumps(
            {
                "last_seq": True,
                "last_event_at": "bad timestamp",
                "failed_count": -1,
                "delivered_count": "9",
                "last_error": 3,
            }
        )
    )
    state = BridgeStateStore(path)
    assert state.last_seq is None
    assert state.last_event_at is None
    assert state.failed_count == state.delivered_count == 0
    assert state.last_error is None


async def test_worker_reconnects_from_persisted_cursor_with_isolated_fanout(
    serve,
    make_client,
    tmp_path,
    monkeypatch,
    caplog,
):
    monkeypatch.setattr(proactive, "_INITIAL_BACKOFF", 0.01)
    received = []
    calls = []
    restarted = asyncio.Event()
    replayed = asyncio.Event()
    close_replay = asyncio.Event()
    close_restart = asyncio.Event()

    async def events(request):
        assert request.query["principal"] == "demo"
        received.append(request.headers.get("Last-Event-ID"))
        if len(received) == 1:
            return await sse(
                request,
                'id: 4\nevent: proactive\ndata: {"text":"  first  "}\n\n',
                'id: 5\nevent: proactive\ndata: {"text":"   "}\n\n',
            )
        if len(received) == 2:
            response = await sse(
                request,
                'id: 4\nevent: proactive\ndata: {"text":"duplicate"}\n\n',
                'id: 6\nevent: proactive\ndata: {"text":"second"}\n\n',
            )
            await close_replay.wait()
            return response
        response = await sse(request, ": keepalive\n\n")
        restarted.set()
        await close_restart.wait()
        return response

    async def send(umo, text):
        calls.append((umo, text))
        if text == "second":
            replayed.set()
        if umo == BAD_UMO:
            raise RuntimeError(f"{BAD_UMO} and Bearer {TEST_TOKEN}")
        if umo == MISSING_UMO:
            return False
        return None

    url = await serve(web.get("/v1/events/stream", events))
    client = make_client(url)
    path = tmp_path / "state.json"
    initial_state = BridgeStateStore(path)
    initial_state.last_seq = 3
    initial_state.save()

    def worker_for(state):
        return ProactiveDeliveryWorker(
            client,
            state,
            principal_id="demo",
            proactive_target_umos=[GOOD_UMO, BAD_UMO, MISSING_UMO],
            send_fn=send,
        )

    worker = worker_for(initial_state)
    worker.start()
    try:
        await asyncio.wait_for(replayed.wait(), 2)
        async with asyncio.timeout(2):
            while initial_state.last_seq != 6:
                await asyncio.sleep(0)
        assert worker.connected
        assert worker.last_connected_at
        assert worker.reconnect_count == 1
        assert received == ["3", "5"]
        assert sorted(calls) == sorted(
            (umo, text)
            for text in ("first", "second")
            for umo in (GOOD_UMO, BAD_UMO, MISSING_UMO)
        )
    finally:
        await worker.stop()
        close_replay.set()
    assert not worker.connected

    restored = BridgeStateStore(path)
    assert restored.last_seq == 6
    assert restored.delivered_count == 2
    assert restored.failed_count == 4
    assert restored.last_event_at is not None
    assert restored.last_error == "Proactive delivery failed."
    assert "<redacted>" in caplog.text
    assert TEST_TOKEN not in caplog.text
    assert "fake-failure-id" not in caplog.text

    worker = worker_for(restored)
    worker.start()
    try:
        await asyncio.wait_for(restarted.wait(), 2)
        async with asyncio.timeout(2):
            while not worker.connected:
                await asyncio.sleep(0)
        assert received == ["3", "5", "6"]
        assert len(calls) == 6
    finally:
        await worker.stop()
        close_restart.set()


async def test_worker_backoff_grows_caps_and_resets_on_event(
    serve,
    make_client,
    tmp_path,
    monkeypatch,
    caplog,
):
    monkeypatch.setattr(proactive, "_INITIAL_BACKOFF", 0.01)
    monkeypatch.setattr(proactive, "_MAX_BACKOFF", 0.04)
    requests = 0
    finished = asyncio.Event()

    async def events(request):
        nonlocal requests
        requests += 1
        if requests <= 4:
            return web.Response(status=500, text=TEST_TOKEN)
        if requests == 5:
            return await sse(
                request, 'id: 1\nevent: proactive\ndata: {"text":"ok"}\n\n'
            )
        finished.set()
        return await sse(request, ": keepalive\n\n")

    url = await serve(web.get("/v1/events/stream", events))
    worker = ProactiveDeliveryWorker(
        make_client(url),
        BridgeStateStore(tmp_path / "state.json"),
        principal_id="demo",
        proactive_target_umos=[],
        send_fn=None,
    )
    worker.start()
    try:
        await asyncio.wait_for(finished.wait(), 2)
    finally:
        await worker.stop()
    delays = [
        record.args[1]
        for record in caplog.records
        if record.msg.startswith("%s Reconnecting")
    ]
    assert delays[:5] == [0.01, 0.02, 0.04, 0.04, 0.01]
    assert worker.state_store.last_seq == 1
    assert TEST_TOKEN not in caplog.text


async def test_worker_persists_pending_cursor_before_reconnecting(
    serve,
    make_client,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(proactive, "_INITIAL_BACKOFF", 0.01)
    state = BridgeStateStore(tmp_path / "state.json")
    original_save = state.save
    calls = 0
    requests = []
    delivered = []
    reconnected = asyncio.Event()

    def flaky_save():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("fake write error")
        original_save()

    state.save = flaky_save

    async def events(request):
        requests.append(request.headers.get("Last-Event-ID"))
        if len(requests) == 1:
            return await sse(
                request, 'id: 1\nevent: proactive\ndata: {"text":"ok"}\n\n'
            )
        reconnected.set()
        return await sse(request, ": keepalive\n\n")

    async def send(_umo, text):
        delivered.append(text)

    url = await serve(web.get("/v1/events/stream", events))
    worker = ProactiveDeliveryWorker(
        make_client(url),
        state,
        principal_id="demo",
        proactive_target_umos=[GOOD_UMO],
        send_fn=send,
    )
    worker.start()
    try:
        await asyncio.wait_for(reconnected.wait(), 2)
    finally:
        await worker.stop()
    assert requests == [None, "1"]
    assert delivered == ["ok"]
    assert BridgeStateStore(state.path).last_seq == 1


async def test_worker_skips_non_astrbot_channels_and_holds_cursor_on_total_failure(
    serve,
    make_client,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(proactive, "_INITIAL_BACKOFF", 0.01)
    monkeypatch.setattr(proactive, "_MAX_BACKOFF", 0.02)
    requests = []
    attempts = 0
    delivered = []
    done = asyncio.Event()

    async def events(request):
        requests.append(
            (request.query.get("channel"), request.headers.get("Last-Event-ID"))
        )
        if len(requests) == 1:
            return await sse(
                request,
                'id: 1\nevent: proactive\ndata: {"text":"surface only","channels":["surface"]}\n\n',
                'id: 2\nevent: proactive\ndata: {"text":"must deliver","channels":["astrbot","surface"]}\n\n',
            )
        if len(requests) == 2:
            return await sse(
                request,
                'id: 2\nevent: proactive\ndata: {"text":"must deliver","channels":["astrbot","surface"]}\n\n',
            )
        done.set()
        return await sse(request, ": keepalive\n\n")

    async def send(_umo, text):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return False
        delivered.append(text)
        return True

    url = await serve(web.get("/v1/events/stream", events))
    state = BridgeStateStore(tmp_path / "state.json")
    worker = ProactiveDeliveryWorker(
        make_client(url),
        state,
        principal_id="demo",
        proactive_target_umos=[GOOD_UMO],
        send_fn=send,
    )
    worker.start()
    try:
        await asyncio.wait_for(done.wait(), 2)
    finally:
        await worker.stop()

    assert requests == [("astrbot", None), ("astrbot", "1"), ("astrbot", "2")]
    assert delivered == ["must deliver"]
    persisted = BridgeStateStore(state.path)
    assert persisted.last_seq == 2
    assert persisted.delivered_count == 1
    assert persisted.failed_count == 1
