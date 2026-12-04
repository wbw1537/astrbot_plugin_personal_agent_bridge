"""AstrBot adapter for persona-scoped Personal Agent chat and L3 pushes."""

import json
import re
from contextlib import aclosing
from hashlib import sha256
from pathlib import Path

import aiohttp

try:
    from .personal_agent_bridge.audio import load_audio
    from .personal_agent_bridge.client import (
        BridgeError,
        PersonalAgentClient,
        TurnResult,
    )
    from .personal_agent_bridge.proactive import (
        ProactiveDeliveryWorker,
        deliver_to_targets,
    )
    from .personal_agent_bridge.router import (
        event_bypass_reason,
        extract_text_and_audio,
        redact_umo,
        resolve_persona_id,
        should_intercept,
    )
    from .personal_agent_bridge.state import BridgeStateStore
except ImportError:
    from personal_agent_bridge.audio import load_audio
    from personal_agent_bridge.client import (
        BridgeError,
        PersonalAgentClient,
        TurnResult,
    )
    from personal_agent_bridge.proactive import (
        ProactiveDeliveryWorker,
        deliver_to_targets,
    )
    from personal_agent_bridge.router import (
        event_bypass_reason,
        extract_text_and_audio,
        redact_umo,
        resolve_persona_id,
        should_intercept,
    )
    from personal_agent_bridge.state import BridgeStateStore

try:
    from astrbot.api.event import (
        AstrMessageEvent,
        MessageChain,
        ResultContentType,
        filter,
    )
    from astrbot.api.star import Context, Star, register
except ModuleNotFoundError as exc:
    if exc.name != "astrbot":
        raise

    class AstrMessageEvent:
        pass

    class MessageChain:
        def message(self, text: str):
            self.text = text
            return self

    class ResultContentType:
        STREAMING_RESULT = "streaming_result"

    class Context:
        pass

    class Star:
        def __init__(self, context, config=None):
            self.context = context

    def register(*_args, **_kwargs):
        return lambda decorated: decorated

    class _TestFilter:
        class EventMessageType:
            ALL = "all"

        class PermissionType:
            ADMIN = "admin"

        event_message_type = staticmethod(register)
        permission_type = staticmethod(register)

        @staticmethod
        def command_group(_name):
            def decorate(handler):
                handler.command = register
                return handler

            return decorate

    filter = _TestFilter()


_UNAVAILABLE = "Personal Agent 暂时不可用，请稍后再试。"
_INTERRUPTED = "回复中断，请稍后再试。"
_TEST_MESSAGE = "[Personal Agent Bridge] 主动推送连通性测试"


@register(
    "astrbot_plugin_personal_agent_bridge",
    "wbw1537",
    "Personal Agent single-persona bridge and L3 proactive push",
    "0.2.0",
)
class PersonalAgentBridgePlugin(Star):
    def __init__(self, context: Context, config: dict | None = None) -> None:
        super().__init__(context, config)
        schema = json.loads(
            Path(__file__).with_name("_conf_schema.json").read_text(encoding="utf-8")
        )
        self._config = {key: field["default"] for key, field in schema.items()}
        if config is not None:
            self._config.update(config)
        self._enabled = self._config["enabled"]
        self._target_personas = set(self._config["target_personas"])
        self._targets = tuple(dict.fromkeys(self._config["proactive_target_umos"]))
        self._worker: ProactiveDeliveryWorker | None = None

    async def initialize(self) -> None:
        self._client = PersonalAgentClient(
            agent_url=self._config["agent_url"],
            token_file=self._config["token_file"],
            ca_file=self._config["ca_file"],
            turn_timeout_seconds=self._config["turn_timeout_seconds"],
        )
        self._state = BridgeStateStore(self._config["state_file"])
        get_config = getattr(self.context, "get_config", None)
        wake_prefixes = get_config().get("wake_prefix", []) if get_config else []
        self._wake_prefixes = ("/", *wake_prefixes)
        if self._config["proactive_enabled"]:
            self._worker = ProactiveDeliveryWorker(
                self._client,
                self._state,
                principal_id=self._config["principal_id"],
                proactive_target_umos=self._targets,
                send_fn=self._send_push,
            )
            self._worker.start()

    async def terminate(self) -> None:
        try:
            if self._worker is not None:
                await self._worker.stop()
        finally:
            await self._client.close()

    async def _send_push(self, umo: str, text: str) -> bool:
        return await self.context.send_message(umo, MessageChain().message(text))

    def _use_streaming(self, event: AstrMessageEvent, platform_name: str) -> bool:
        native = platform_name == "telegram" or (
            platform_name == "qq_official" and event.is_private_chat()
        )
        return native and bool(
            self.context.get_config(umo=event.unified_msg_origin)
            .get("provider_settings", {})
            .get("streaming_response")
        )

    async def _stream_reply(self, **turn):
        deltas: list[str] = []
        sent_text = False
        try:
            async with aclosing(self._client.stream_turn(**turn)) as stream:
                async for frame in stream:
                    if isinstance(frame, TurnResult):
                        final = frame.text.strip()
                        if final and not "".join(deltas).strip().endswith(final):
                            prefix = "\n\n" if deltas else ""
                            yield MessageChain().message(prefix + frame.text)
                        return
                    if frame.kind == "tool_preamble":
                        prefix = "\n\n" if deltas and sent_text else ""
                        yield MessageChain().message(prefix + frame.text + "\n\n")
                    else:
                        deltas.append(frame.text)
                        yield MessageChain().message(frame.text)
                    sent_text = True
        except (BridgeError, aiohttp.ClientError, TimeoutError, OSError):
            yield MessageChain().message(
                "\n\n" + _INTERRUPTED if sent_text else _UNAVAILABLE
            )

    @filter.event_message_type(filter.EventMessageType.ALL, priority=-1000)
    async def on_message(self, event: AstrMessageEvent):
        if event_bypass_reason(
            event, enabled=self._enabled, wake_prefixes=self._wake_prefixes
        ):
            return
        persona_id = await resolve_persona_id(self.context, event)
        intercept, _ = should_intercept(
            event,
            enabled=self._enabled,
            target_personas=self._target_personas,
            resolved_persona_id=persona_id,
            wake_prefixes=self._wake_prefixes,
        )
        if not intercept:
            return

        text, audio = extract_text_and_audio(event)
        transcribe = (
            not text
            and audio is not None
            and self._config["enable_audio_transcription"]
        )
        if not text and not transcribe:
            return
        try:
            if transcribe:
                data, filename, content_type = await load_audio(audio)
                text = (
                    await self._client.transcribe_audio(
                        data, filename=filename, content_type=content_type
                    )
                ).strip()
                if not text:
                    return
        except (BridgeError, aiohttp.ClientError, TimeoutError, OSError):
            event.stop_event()
            yield event.plain_result(_UNAVAILABLE)
            return

        session = sha256(event.unified_msg_origin.encode("utf-8")).hexdigest()
        platform_name = event.get_platform_name().lower()
        platform = re.sub(r"[^a-z0-9]+", "-", platform_name).strip("-")
        turn = {
            "text": text,
            "session_id": f"astrbot-{session}",
            "principal_id": self._config["principal_id"],
            "origin_surface_id": f"astrbot-{platform}"[:80] if platform else "astrbot",
            "input_mode": "speech" if transcribe else "text",
            "timezone": self._config["timezone"],
        }
        event.stop_event()
        if self._use_streaming(event, platform_name):
            yield (
                event.make_result()
                .set_result_content_type(ResultContentType.STREAMING_RESULT)
                .set_async_stream(self._stream_reply(**turn))
                .stop_event()
            )
            return
        try:
            reply = (await self._client.send_turn(**turn)).text
        except (BridgeError, aiohttp.ClientError, TimeoutError, OSError):
            reply = _UNAVAILABLE
        yield event.plain_result(reply)

    @filter.command_group("pab")
    @filter.permission_type(filter.PermissionType.ADMIN)
    def pab(self):
        """Manage the Personal Agent Bridge."""

    @pab.command("status")
    async def status(self, event: AstrMessageEvent):
        if not event.is_admin():
            return
        worker = self._worker
        personas = ", ".join(sorted(self._target_personas)) or "（无）"
        targets = ", ".join(redact_umo(umo) for umo in self._targets) or "（无）"
        yield event.plain_result(
            f"Personal Agent Bridge · {'已启用' if self._enabled else '已禁用'}\n"
            f"目标人格 {personas}\n"
            f"Agent URL {self._client.agent_url}\n"
            f"L3 SSE {'已连接' if worker and worker.connected else '未连接'}\n"
            f"last_seq={self._state.last_seq}  reconnects={worker.reconnect_count if worker else 0}\n"
            f"delivered={self._state.delivered_count}  failed={self._state.failed_count}\n"
            f"主动推送目标 {targets}"
        )

    @pab.command("enable")
    async def enable(self, event: AstrMessageEvent):
        if event.is_admin():
            self._enabled = True
            yield event.plain_result("Personal Agent Bridge 已启用。")

    @pab.command("disable")
    async def disable(self, event: AstrMessageEvent):
        if event.is_admin():
            self._enabled = False
            yield event.plain_result("Personal Agent Bridge 已禁用。")

    @pab.command("test-push", alias={"test_push"})
    async def test_push(self, event: AstrMessageEvent):
        if not event.is_admin():
            return
        if not self._targets:
            yield event.plain_result("未配置主动推送目标。")
            return
        outcomes = await deliver_to_targets(
            self._send_push, self._targets, _TEST_MESSAGE
        )
        summary = [
            f"{redact_umo(umo)} {'成功' if success else '失败'}"
            for umo, success in zip(self._targets, outcomes, strict=True)
        ]
        yield event.plain_result("\n".join(summary))
