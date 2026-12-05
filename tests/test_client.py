import asyncio
import ssl
from contextlib import aclosing

import pytest
from aiohttp import web
from conftest import TEST_TOKEN, TURN, sse

from personal_agent_bridge.client import BridgeError, ProactiveEvent, TurnResult


async def test_turn_sse_headers_payload_crlf_comments_and_multiline(serve, make_client):
    async def turn(request):
        assert request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
        assert request.headers["Accept"] == "text/event-stream"
        assert request.content_type == "application/json"
        assert await request.json() == {
            "version": 1,
            "sessionId": "test-session",
            "text": "hello",
            "request": "chat",
            "principalId": "demo",
            "originSurfaceId": "test-surface",
            "inputMode": "speech",
            "replyModes": ["text"],
            "timezone": "UTC",
        }
        return await sse(
            request,
            ': keepalive\r\n\r\nevent: meta\r\ndata: {"turnId":"ignored"}\r\n\r\n',
            'event:text_delta\ndata: {"delta":"par',
            'tial"}\n\nevent: done\r\ndata: {"text": "你好",\r\n',
            'data: "turnId": "t-1", "usage": {"input": 1}}\r\n\r\n',
        )

    url = await serve(web.post("/v1/turn", turn))
    result = await make_client(url).send_turn(
        **TURN, input_mode="speech", timezone="UTC"
    )
    assert result == TurnResult("你好", "t-1", {"input": 1})


async def test_turn_assembles_deltas_when_done_has_no_final_text(serve, make_client):
    async def turn(request):
        payload = await request.json()
        assert payload["inputMode"] == "text"
        assert payload["timezone"] == "Asia/Shanghai"
        return await sse(
            request,
            'event: text_delta\ndata: {"delta":"one "}\n\n',
            'event: text_delta\ndata: {"delta":"two"}\n\n',
            'event: done\ndata: {"turnId":"t-2"}\n\n',
        )

    url = await serve(web.post("/v1/turn", turn))
    assert await make_client(url + "/").send_turn(**TURN) == TurnResult(
        "one two", "t-2"
    )


async def test_turn_json_fallback(serve, make_client):
    async def turn(request):
        assert request.headers["Accept"] == "text/event-stream"
        return web.json_response(
            {"text": "JSON reply", "turnId": "j", "usage": {"output": 2}}
        )

    url = await serve(web.post("/v1/turn", turn))
    assert await make_client(url).send_turn(**TURN) == TurnResult(
        "JSON reply", "j", {"output": 2}
    )


async def test_turn_sse_error_redacts_echoed_token(serve, make_client, caplog):
    async def turn(request):
        return await sse(
            request,
            f'event: error\ndata: {{"category":"capacity","message":"Busy {TEST_TOKEN}"}}\n\n',
        )

    url = await serve(web.post("/v1/turn", turn))
    with pytest.raises(BridgeError, match="Busy <redacted>") as error:
        await make_client(url).send_turn(**TURN)
    assert error.value.category == "capacity"
    assert TEST_TOKEN not in caplog.text


@pytest.mark.parametrize("status", [401, 500])
async def test_turn_http_failure_ignores_sensitive_response_body(
    serve, make_client, status
):
    async def turn(_request):
        return web.Response(status=status, text=TEST_TOKEN)

    url = await serve(web.post("/v1/turn", turn))
    with pytest.raises(BridgeError, match=f"HTTP {status}") as error:
        await make_client(url).send_turn(**TURN)
    assert error.value.category == "http_error"
    assert TEST_TOKEN not in str(error.value)


@pytest.mark.parametrize(
    "frame, error",
    [
        ('event: text_delta\ndata: {"delta":"incomplete"}\n\n', "before completion"),
        ("event: done\ndata: {\n\n", "invalid JSON"),
        ('event: done\ndata: {"text":"incomplete frame"}\n', "before completion"),
    ],
)
async def test_turn_rejects_incomplete_or_malformed_stream(
    serve, make_client, frame, error
):
    async def turn(request):
        return await sse(request, frame)

    url = await serve(web.post("/v1/turn", turn))
    with pytest.raises(BridgeError, match=error):
        await make_client(url).send_turn(**TURN)


async def test_turn_timeout_applies_to_sse_body(serve, make_client):
    release = asyncio.Event()

    async def turn(request):
        response = await sse(request, ": keepalive\n\n")
        await release.wait()
        return response

    url = await serve(web.post("/v1/turn", turn))
    try:
        with pytest.raises(TimeoutError):
            await make_client(url, turn_timeout_seconds=0.04).send_turn(**TURN)
    finally:
        release.set()


async def test_transcription_multipart(serve, make_client):
    async def transcribe(request):
        assert request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
        form = await request.multipart()
        file = await form.next()
        assert (file.name, file.filename, file.headers["Content-Type"]) == (
            "file",
            "example.wav",
            "audio/wav",
        )
        assert await file.read() == b"synthetic audio"
        model = await form.next()
        assert model.name == "model"
        assert await model.text() == "default"
        assert await form.next() is None
        return web.json_response({"text": "transcribed"})

    url = await serve(web.post("/v1/audio/transcriptions", transcribe))
    assert (
        await make_client(url).transcribe_audio(
            b"synthetic audio", filename="example.wav", content_type="audio/wav"
        )
        == "transcribed"
    )


async def test_event_subscription_replays_from_last_event_id(serve, make_client):
    requests = []

    async def events(request):
        assert request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
        assert request.headers["Accept"] == "text/event-stream"
        assert request.query["principal"] == "demo_test"
        assert request.query["channel"] == "astrbot"
        cursor = request.headers.get("Last-Event-ID")
        requests.append(cursor)
        return await sse(
            request,
            ": keepalive\n\nevent: ignored\ndata: not JSON\n\n",
            'id: 5\r\nevent: proactive\r\ndata: {"text":"first"}\r\n\r\n'
            if cursor is None
            else "",
            'event: proactive\ndata: {"seq": 6, "text":"second"}\n\n',
        )

    url = await serve(web.get("/v1/events/stream", events))
    client = make_client(url)
    opened = []
    async with aclosing(
        client.stream_events(
            principal_id="demo_test", on_open=lambda: opened.append(True)
        )
    ) as stream:
        assert await anext(stream) == ProactiveEvent(5, "first", {"text": "first"})
    assert opened == [True]
    assert [
        event
        async for event in client.stream_events(principal_id="demo_test", after_seq=5)
    ] == [
        ProactiveEvent(6, "second", {"seq": 6, "text": "second"}),
    ]
    assert requests == [None, "5"]


async def test_token_rotation_and_no_redirect_to_other_host(
    serve, make_client, token_file
):
    auth = []

    async def target(request):
        auth.append(request.headers["Authorization"])
        return web.json_response({"text": "ok"})

    target_url = await serve(web.post("/v1/turn", target))

    async def redirect(_request):
        raise web.HTTPTemporaryRedirect(location=target_url + "/v1/turn")

    redirect_url = await serve(web.post("/v1/turn", redirect))
    with pytest.raises(BridgeError, match="HTTP 307"):
        await make_client(redirect_url).send_turn(**TURN)
    assert not auth

    client = make_client(target_url)
    await client.send_turn(**TURN)
    token_file.write_text("rotated-synthetic-token", encoding="utf-8")
    await client.send_turn(**TURN)
    assert auth == [f"Bearer {TEST_TOKEN}", "Bearer rotated-synthetic-token"]


@pytest.mark.parametrize(
    "url",
    [
        "ftp://localhost",
        "localhost:4443",
        "https://",
        "https://user:secret@localhost",
        "https://localhost?secret=1",
        "https://localhost:invalid",
    ],
)
def test_invalid_agent_urls(make_client, url):
    with pytest.raises(BridgeError, match="Invalid Personal Agent URL"):
        make_client(url)


async def test_tls_verification_uses_default_or_configured_ca(make_client, tmp_path):
    client = make_client("https://localhost")
    assert client._agent_ssl().verify_mode == ssl.CERT_REQUIRED
    assert client._agent_ssl().check_hostname
    bad_ca = tmp_path / "ca.pem"
    bad_ca.write_text("invalid CA", encoding="utf-8")
    with pytest.raises(BridgeError, match="Cannot load"):
        make_client("https://localhost", ca_file=bad_ca)._agent_ssl()
