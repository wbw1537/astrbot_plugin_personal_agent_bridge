from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from personal_agent_bridge.router import (
    extract_text_and_audio,
    has_command_handler,
    redact_umo,
    resolve_persona_id,
    should_intercept,
)


class CommandFilter:
    pass


class CommandGroupFilter:
    pass


class Record:
    def __init__(self, file=None, path=None, url=None):
        self.file, self.path, self.url = file, path, url


class Audio(Record):
    pass


class Event:
    unified_msg_origin = "qq_official:FriendMessage:fake-session-id"

    def __init__(
        self,
        text="hello",
        *,
        raw=None,
        components=(),
        admin=True,
        stopped=False,
        replied=False,
        woken=True,
        filters=(),
    ):
        self.text = text
        self.message_obj = SimpleNamespace(message_str=text if raw is None else raw)
        self.components = list(components)
        self.admin = admin
        self.stopped = stopped
        self._has_send_oper = replied
        self.is_at_or_wake_command = woken
        self.handlers = [SimpleNamespace(event_filters=filters)]
        self.results = []

    def get_platform_name(self):
        return "qq_official"

    def is_private_chat(self):
        return ":FriendMessage:" in self.unified_msg_origin

    def get_message_str(self):
        return self.text

    def get_messages(self):
        return self.components

    def get_extra(self, key):
        assert key == "activated_handlers"
        return self.handlers

    def is_stopped(self):
        return self.stopped

    def stop_event(self):
        self.stopped = True

    def is_admin(self):
        return self.admin

    def plain_result(self, text):
        self.results.append(text)
        return text


def test_routes_only_target_persona():
    event = Event()
    for persona in ("V-瓦莱莉", "Relic", "default", None):
        assert should_intercept(
            event,
            enabled=True,
            target_personas={"V-瓦莱莉"},
            resolved_persona_id=persona,
        )[0] is (persona == "V-瓦莱莉")


@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"stopped": True}, "stopped"),
        ({"replied": True}, "replied"),
        ({"woken": False}, "not_woken"),
        ({"filters": [CommandFilter()]}, "command_handler"),
        ({"filters": [CommandGroupFilter()]}, "command_handler"),
        ({"raw": "   /unknown"}, "command_prefix"),
        ({"text": "/help", "raw": ""}, "command_prefix"),
    ],
)
def test_guards_recognize_bypasses(kwargs, expected):
    assert should_intercept(
        Event(**kwargs),
        enabled=True,
        target_personas={"V-瓦莱莉"},
        resolved_persona_id="V-瓦莱莉",
    ) == (False, expected)


def test_disabled_custom_prefix_and_other_listener():
    event = Event(raw="! command", filters=[object()])
    kwargs = {"target_personas": {"V-瓦莱莉"}, "resolved_persona_id": "V-瓦莱莉"}
    assert not has_command_handler(event)
    assert should_intercept(event, enabled=False, **kwargs) == (False, "disabled")
    assert should_intercept(event, enabled=True, wake_prefixes=("", "/"), **kwargs)[0]
    assert should_intercept(
        event, enabled=True, wake_prefixes=("/", "!"), **kwargs
    ) == (False, "command_prefix")


@pytest.mark.parametrize("conversation_id", [None, "synthetic-conversation"])
async def test_native_persona_resolution_uses_session_precedence(conversation_id):
    event = Event()
    conversations = SimpleNamespace(
        get_curr_conversation_id=AsyncMock(return_value=conversation_id),
        get_conversation=AsyncMock(return_value=SimpleNamespace(persona_id="Relic")),
    )
    personas = SimpleNamespace(
        resolve_selected_persona=AsyncMock(
            return_value=("V-瓦莱莉", None, None, False)
        ),
    )
    context = SimpleNamespace(
        conversation_manager=conversations, persona_manager=personas
    )
    assert await resolve_persona_id(context, event) == "V-瓦莱莉"
    conversations.get_curr_conversation_id.assert_awaited_once_with(
        event.unified_msg_origin
    )
    if conversation_id:
        conversations.get_conversation.assert_awaited_once_with(
            event.unified_msg_origin, conversation_id
        )
    else:
        conversations.get_conversation.assert_not_awaited()
    personas.resolve_selected_persona.assert_awaited_once_with(
        umo=event.unified_msg_origin,
        conversation_persona_id="Relic" if conversation_id else None,
        platform_name="qq_official",
    )


async def test_persona_lookup_error_bypasses_safely(caplog):
    event = Event()
    context = SimpleNamespace(
        conversation_manager=SimpleNamespace(
            get_curr_conversation_id=AsyncMock(
                side_effect=RuntimeError(event.unified_msg_origin)
            ),
        )
    )
    assert await resolve_persona_id(context, event) is None
    assert event.unified_msg_origin not in caplog.text


def test_audio_extraction_and_umo_redaction():
    audio = Audio(url="https://example.invalid/voice.ogg")
    event = Event("  caption  ", components=[object(), Record(), audio])
    assert extract_text_and_audio(event) == ("caption", audio)
    assert extract_text_and_audio(Event("  ", components=[object()])) == ("", None)
    assert (
        redact_umo("qq_official:FriendMessage:fake:id")
        == "qq_official:FriendMessage:<redacted>"
    )
    assert redact_umo("sensitive-invalid-input") == "<redacted>"
