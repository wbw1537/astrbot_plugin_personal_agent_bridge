import asyncio
import re
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp import web
from conftest import TEST_TOKEN, sse
from test_router import CommandFilter, Event, Record

from main import PersonalAgentBridgePlugin

TARGET = "qq_official:FriendMessage:fake-target"
FAIL_TARGET = "qq_official:GroupMessage:fake-other-target"


@pytest.fixture
async def make_plugin(tmp_path, token_file):
    async with AsyncExitStack() as stack:

        async def create(
            url="http://127.0.0.1:1",
            persona="V-瓦莱莉",
            *,
            streaming=False,
            **overrides,
        ):
            context = SimpleNamespace(
                conversation_manager=SimpleNamespace(
                    get_curr_conversation_id=AsyncMock(
                        return_value="test-conversation"
                    ),
                    get_conversation=AsyncMock(
                        return_value=SimpleNamespace(persona_id=persona)
                    ),
                ),
                persona_manager=SimpleNamespace(
                    resolve_selected_persona=AsyncMock(
                        return_value=(persona, None, None, False)
                    )
                ),
                get_config=lambda umo=None: {
                    "wake_prefix": ["/", "!"],
                    "provider_settings": {"streaming_response": streaming},
                },
                send_message=AsyncMock(return_value=True),
            )
            plugin = PersonalAgentBridgePlugin(
                context,
                {
                    "agent_url": url,
                    "token_file": str(token_file),
                    "ca_file": "",
                    "state_file": str(tmp_path / "plugin-state.json"),
                    "proactive_enabled": False,
                    **overrides,
                },
            )
            await plugin.initialize()
            stack.push_async_callback(plugin.terminate)
            return plugin

        yield create


async def invoke(handler, event):
    return [reply async for reply in handler(event)]


class StreamResult:
    def set_result_content_type(self, content_type):
        self.content_type = content_type
        return self

    def set_async_stream(self, stream):
        self.stream = stream
        return self

    def stop_event(self):
        self.stopped = True
        return self


@pytest.mark.parametrize("failed", [False, True])
async def test_private_qq_receives_preamble_and_delta_before_done(
    serve, make_plugin, failed
):
    release = asyncio.Event()

    async def turn(request):
        response = await sse(
            request,
            'event: tool_preamble\ndata: {"text":"我先查一下。"}\n\n',
            'event: text_delta\ndata: {"delta":"找到"}\n\n',
        )
        await release.wait()
        tail = (
            'event: error\ndata: {"category":"timeout","message":"private detail"}\n\n'
            if failed
            else 'event: text_delta\ndata: {"delta":"了。"}\n\n'
            'event: done\ndata: {"text":"找到了。"}\n\n'
        )
        await response.write(tail.encode())
        return response

    url = await serve(web.post("/v1/turn", turn))
    plugin = await make_plugin(url, streaming=True)
    event = Event()
    event.make_result = StreamResult
    (result,) = await invoke(plugin.on_message, event)
    assert result.stopped and event.is_stopped()
    assert result.content_type == "streaming_result"
    try:
        async with asyncio.timeout(3):
            assert (await anext(result.stream)).text == "我先查一下。\n\n"
            assert (await anext(result.stream)).text == "找到"
    finally:
        release.set()
    assert [chunk.text async for chunk in result.stream] == (
        ["\n\n回复中断，请稍后再试。"] if failed else ["了。"]
    )


async def test_qq_group_keeps_a_single_final_reply_when_streaming_is_enabled(
    serve, make_plugin
):
    async def turn(request):
        return await sse(
            request,
            'event: tool_preamble\ndata: {"text":"我先查一下。"}\n\n',
            'event: done\ndata: {"text":"找到了。"}\n\n',
        )

    url = await serve(web.post("/v1/turn", turn))
    plugin = await make_plugin(url, streaming=True)
    event = Event()
    event.unified_msg_origin = "qq_official:GroupMessage:fake-group"
    assert await invoke(plugin.on_message, event) == ["找到了。"]


async def test_forwards_target_and_stops_before_yielding(serve, make_plugin):
    requests = []

    async def turn(request):
        requests.append(await request.json())
        return await sse(
            request, 'event: done\ndata: {"text":"你好，来自 Personal Agent"}\n\n'
        )

    url = await serve(web.post("/v1/turn", turn))
    plugin = await make_plugin(url, principal_id="demo", timezone="UTC")
    event = Event("  hello  ")
    handler = plugin.on_message(event)
    assert await anext(handler) == "你好，来自 Personal Agent"
    assert event.is_stopped()
    with pytest.raises(StopAsyncIteration):
        await anext(handler)

    second = Event("follow-up")
    assert await invoke(plugin.on_message, second) == ["你好，来自 Personal Agent"]
    third = Event("other session")
    third.unified_msg_origin = "qq_official:FriendMessage:another-fake-session"
    await invoke(plugin.on_message, third)
    assert len(requests) == 3
    assert re.fullmatch(r"[a-z0-9-]{1,80}", requests[0]["sessionId"])
    assert (
        requests[0]["sessionId"] == requests[1]["sessionId"] != requests[2]["sessionId"]
    )
    assert "fake-session-id" not in str(requests[0])
    assert requests[0]["originSurfaceId"] == "astrbot-qq-official"
    assert requests[0]["inputMode"] == "text"
    assert requests[0]["principalId"] == "demo"
    assert requests[0]["timezone"] == "UTC"
    assert requests[0]["text"] == "hello"


@pytest.mark.parametrize("persona", ["Relic", "default", None])
async def test_other_personas_bypass_untouched(make_plugin, persona):
    plugin = await make_plugin(persona=persona)
    plugin._client.send_turn = AsyncMock()
    event = Event()
    if persona == "Relic":
        event.unified_msg_origin = "qq_official:GroupMessage:fake-qq-group"

    assert await invoke(plugin.on_message, event) == []
    assert not event.is_stopped()
    assert not event.results
    plugin._client.send_turn.assert_not_awaited()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"raw": "/persona V-瓦莱莉"},
        {"raw": "/switch test"},
        {"raw": "/help"},
        {"raw": "/codex"},
        {"raw": "/pab status"},
        {"raw": "/unknown"},
        {"raw": "!unknown"},
        {"woken": False},
        {"stopped": True},
        {"replied": True},
        {"filters": [CommandFilter()]},
    ],
)
async def test_bypasses_ineligible_events_before_persona_lookup(make_plugin, kwargs):
    plugin = await make_plugin()
    event = Event(**kwargs)
    assert await invoke(plugin.on_message, event) == []
    assert event.is_stopped() is kwargs.get("stopped", False)
    assert not event.results
    plugin.context.persona_manager.resolve_selected_persona.assert_not_awaited()


@pytest.mark.parametrize("source", ["local", "local-uri", "url"])
async def test_transcribes_voice_only_then_sends_speech_input(
    serve, make_plugin, tmp_path, source
):
    seen = []

    async def download(request):
        assert request.headers.get("Authorization") is None
        response = web.StreamResponse(headers={"Content-Type": "audio/ogg"})
        await response.prepare(request)
        await response.write(b"ogg ")
        await response.write(b"test")
        return response

    async def transcribe(request):
        data = await request.multipart()
        part = await data.next()
        assert part.filename == "test_voice.ogg"
        assert part.headers["Content-Type"] == "audio/ogg"
        seen.append(bytes(await part.read()))
        return web.json_response({"text": "  spoken input  "})

    async def turn(request):
        payload = await request.json()
        seen.append((payload["text"], payload["inputMode"]))
        return web.json_response({"text": "reply for voice"})

    url = await serve(
        web.get("/test voice.ogg", download),
        web.post("/v1/audio/transcriptions", transcribe),
        web.post("/v1/turn", turn),
    )
    path = tmp_path / "test voice.ogg"
    path.write_bytes(b"ogg test")
    sources = {
        "local": str(path),
        "local-uri": path.as_uri(),
        "url": f"{url}/test%20voice.ogg",
    }
    plugin = await make_plugin(url)
    event = Event(
        "", components=[Record(file="missing-audio.ogg", url=sources[source])]
    )
    assert await invoke(plugin.on_message, event) == ["reply for voice"]
    assert seen == [b"ogg test", ("spoken input", "speech")]
    assert event.is_stopped()


async def test_skips_audio_when_text_is_present_or_transcription_disabled(make_plugin):
    plugin = await make_plugin(enable_audio_transcription=False)
    plugin._client.transcribe_audio = AsyncMock()
    plugin._client.send_turn = AsyncMock(return_value=SimpleNamespace(text="ok"))
    record = Record(url="https://example.invalid/fake.ogg")
    voice = Event("", components=[record])
    assert await invoke(plugin.on_message, voice) == []
    assert not voice.is_stopped()
    plugin._client.send_turn.assert_not_awaited()

    plugin._config["enable_audio_transcription"] = True
    assert await invoke(plugin.on_message, Event("caption", components=[record])) == [
        "ok"
    ]
    plugin._client.transcribe_audio.assert_not_awaited()
    assert plugin._client.send_turn.call_args.kwargs["text"] == "caption"


async def test_blank_transcription_is_bypassed(make_plugin, tmp_path):
    plugin = await make_plugin()
    path = tmp_path / "voice.ogg"
    path.write_bytes(b"sample")
    plugin._client.transcribe_audio = AsyncMock(return_value="  ")
    plugin._client.send_turn = AsyncMock()
    event = Event("", components=[Record(path=str(path))])
    assert await invoke(plugin.on_message, event) == []
    assert not event.is_stopped()
    plugin._client.send_turn.assert_not_awaited()


@pytest.mark.parametrize("failure", ["http", "timeout", "network", "audio"])
async def test_handled_failures_stop_and_yield_generic_reply(
    serve,
    make_plugin,
    failure,
    caplog,
):
    async def turn(_request):
        return web.Response(status=500, text=TEST_TOKEN)

    url = await serve(web.post("/v1/turn", turn))
    plugin = await make_plugin(url)
    event = Event()
    if failure == "timeout":
        plugin._client.send_turn = AsyncMock(side_effect=TimeoutError(TEST_TOKEN))
    elif failure == "network":
        plugin._client.send_turn = AsyncMock(side_effect=OSError(TEST_TOKEN))
    elif failure == "audio":
        event = Event("", components=[Record(file="missing-sample.ogg")])

    assert await invoke(plugin.on_message, event) == [
        "Personal Agent 暂时不可用，请稍后再试。"
    ]
    assert event.is_stopped()
    assert TEST_TOKEN not in caplog.text


async def test_admin_status_enable_disable_and_test_push(make_plugin, caplog):
    plugin = await make_plugin(proactive_target_umos=[TARGET, FAIL_TARGET, TARGET])
    admin, other = Event(), Event(admin=False)

    for handler in (plugin.status, plugin.enable, plugin.disable, plugin.test_push):
        assert await invoke(handler, other) == []
    plugin.context.send_message.assert_not_awaited()

    status = (await invoke(plugin.status, admin))[0]
    for value in (
        "已启用",
        "V-瓦莱莉",
        plugin._client.agent_url,
        "L3 SSE 未连接",
        "last_seq=None",
        "reconnects=0",
        "delivered=0",
        "failed=0",
        "qq_official:FriendMessage:<redacted>",
        "qq_official:GroupMessage:<redacted>",
    ):
        assert value in status
    assert "fake-target" not in status
    assert (await invoke(plugin.disable, admin)) == ["Personal Agent Bridge 已禁用。"]
    assert await invoke(plugin.on_message, Event()) == []
    plugin.context.persona_manager.resolve_selected_persona.assert_not_awaited()
    assert (await invoke(plugin.enable, admin)) == ["Personal Agent Bridge 已启用。"]
    assert plugin._enabled

    async def send(umo, chain):
        assert chain.text == "[Personal Agent Bridge] 主动推送连通性测试"
        if umo == FAIL_TARGET:
            raise RuntimeError(f"{FAIL_TARGET} {TEST_TOKEN}")
        return True

    plugin.context.send_message.side_effect = send
    assert (await invoke(plugin.test_push, admin)) == [
        "qq_official:FriendMessage:<redacted> 成功\nqq_official:GroupMessage:<redacted> 失败"
    ]
    assert [call.args[0] for call in plugin.context.send_message.await_args_list] == [
        TARGET,
        FAIL_TARGET,
    ]
    assert "fake-other-target" not in caplog.text
    assert TEST_TOKEN not in caplog.text


async def test_admin_test_push_without_targets(make_plugin):
    plugin = await make_plugin()
    assert await invoke(plugin.test_push, Event()) == ["未配置主动推送目标。"]
    plugin.context.send_message.assert_not_awaited()


async def test_lifecycle_delivers_context_message_and_closes_sse(serve, make_plugin):
    release = asyncio.Event()

    async def events(request):
        response = await sse(
            request,
            'id: 10\nevent: proactive\ndata: {"text":"  proactive reply  "}\n\n',
        )
        await release.wait()
        return response

    url = await serve(web.get("/v1/events/stream", events))
    plugin = await make_plugin(
        url, proactive_enabled=True, proactive_target_umos=[TARGET]
    )
    try:
        async with asyncio.timeout(2):
            while plugin._state.last_seq != 10:
                await asyncio.sleep(0.001)
        umo, chain = plugin.context.send_message.await_args.args
        assert umo == TARGET
        assert chain.text == "proactive reply"
        assert plugin._worker.connected
        assert "last_seq=10" in (await invoke(plugin.status, Event()))[0]
        session = plugin._client._session
        await plugin.terminate()
        assert session.closed
        assert not plugin._worker.connected
    finally:
        release.set()
