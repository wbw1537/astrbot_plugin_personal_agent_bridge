"""Persona lookup and chat eligibility for AstrBot adapter events."""

import logging

logger = logging.getLogger(__name__)


async def resolve_persona_id(context, event) -> str | None:
    try:
        umo = event.unified_msg_origin
        manager = context.conversation_manager
        conv_id = await manager.get_curr_conversation_id(umo)
        conv = await manager.get_conversation(umo, conv_id) if conv_id else None
        (
            selected_persona_id,
            *_,
        ) = await context.persona_manager.resolve_selected_persona(
            umo=umo,
            conversation_persona_id=getattr(conv, "persona_id", None),
            platform_name=event.get_platform_name(),
        )
    except Exception:
        logger.warning("Could not resolve the AstrBot persona for a message.")
        return None
    return selected_persona_id


def has_command_handler(event) -> bool:
    return any(
        type(event_filter).__name__ in {"CommandFilter", "CommandGroupFilter"}
        for handler in event.get_extra("activated_handlers") or []
        for event_filter in getattr(handler, "event_filters", ())
    )


def event_bypass_reason(
    event, *, enabled: bool, wake_prefixes: tuple[str, ...] = ("/",)
) -> str:
    if not enabled:
        return "disabled"
    if event.is_stopped():
        return "stopped"
    if getattr(event, "_has_send_oper", False):
        return "replied"
    if not getattr(event, "is_at_or_wake_command", False):
        return "not_woken"
    if has_command_handler(event):
        return "command_handler"
    # WakingCheckStage can remove the prefix from event.message_str before dispatch.
    raw_text = getattr(getattr(event, "message_obj", None), "message_str", "")
    prefixes = tuple(prefix for prefix in wake_prefixes if prefix)
    if (raw_text or "").lstrip().startswith(
        prefixes
    ) or event.get_message_str().lstrip().startswith(prefixes):
        return "command_prefix"
    return ""


def should_intercept(
    event,
    *,
    enabled: bool,
    target_personas: set[str],
    resolved_persona_id: str | None,
    wake_prefixes: tuple[str, ...] = ("/",),
) -> tuple[bool, str]:
    if reason := event_bypass_reason(
        event, enabled=enabled, wake_prefixes=wake_prefixes
    ):
        return False, reason
    if resolved_persona_id is None or resolved_persona_id not in target_personas:
        return False, "persona_mismatch"
    return True, "matched"


def extract_text_and_audio(event):
    text = event.get_message_str().strip()
    audio = next(
        (
            component
            for component in event.get_messages()
            if any(
                cls.__name__ in {"Record", "Audio"} for cls in type(component).__mro__
            )
            and any(getattr(component, name, None) for name in ("path", "file", "url"))
        ),
        None,
    )
    return text, audio


def redact_umo(umo: str) -> str:
    segments = umo.split(":", 2)
    return (
        ":".join((*segments[:2], "<redacted>")) if len(segments) == 3 else "<redacted>"
    )
