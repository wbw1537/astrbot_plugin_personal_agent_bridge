# AstrBot Personal Agent Bridge

This bridge selects channel sessions and consumes the Personal Agent turn and proactive SSE contracts. See the [Personal Agent system architecture](https://github.com/wbw1537/personal-agent/blob/codex/homeview-agent/ARCHITECTURE.md) for dependency and contract ownership.

AstrBot (`>=4.29.4,<5`) plugin that routes selected AstrBot personas to a standalone [Personal Agent](https://github.com/wbw1537/personal-agent) over TLS-verified SSE (`POST /v1/turn`), optionally transcribes voice-only messages (`POST /v1/audio/transcriptions`), and delivers L3 proactive notifications (`GET /v1/events/stream`) into configured AstrBot sessions while leaving other personas untouched.

## Features

- **Persona-scoped routing**: Resolves the active session persona via AstrBot's native `persona_manager.resolve_selected_persona`. Non-matching personas, un-woken group messages, and slash commands bypass the bridge completely.
- **SSE turn forwarding**: Uses `Accept: text/event-stream` with strict CA certificate verification, bearer token loaded from a protected file, and `event.stop_event()` to skip AstrBot's local LLM pipeline.
- **Streaming replies**: When AstrBot streaming is enabled, QQ Official private chats and Telegram receive text fragments and tool progress through AstrBot's native streaming response. Other chats receive a single final reply. A failed stream keeps the text already delivered and appends an interruption notice.
- **L3 proactive push**: Background SSE subscriber with persisted `Last-Event-ID` cursor, exponential backoff reconnect, and per-UMO error isolation.
- **Admin commands**: `/pab status`, `/pab enable`, `/pab disable`, `/pab test-push`.

## Development

```sh
ruff check .
ruff format --check .
pytest -v
python3 scripts/build_zip.py
```
