# AstrBot Personal Agent Bridge

This bridge selects channel sessions and consumes the Personal Agent turn and proactive SSE contracts. See the [Personal Agent system architecture](https://github.com/wbw1537/personal-agent/blob/codex/homeview-agent/ARCHITECTURE.md) for dependency and contract ownership.

AstrBot (`>=4.29.4,<5`) plugin that routes selected AstrBot personas to a standalone [Personal Agent](https://github.com/wbw1537/personal-agent) over TLS-verified SSE (`POST /v1/turn`), optionally transcribes voice-only messages (`POST /v1/audio/transcriptions`), and delivers L3 proactive notifications (`GET /v1/events/stream`) into configured AstrBot sessions while leaving other personas untouched.

## Features

- **Persona-scoped routing**: Resolves the active session persona via AstrBot's native `persona_manager.resolve_selected_persona`. Non-matching personas, un-woken group messages, and slash commands bypass the bridge completely.
- **SSE turn forwarding**: Uses `Accept: text/event-stream` with strict CA certificate verification, bearer token loaded from a protected file, and `event.stop_event()` to skip AstrBot's local LLM pipeline.
- **Streaming replies**: When AstrBot streaming is enabled, QQ Official private chats and Telegram receive text fragments through AstrBot's native streaming response while mechanical `tool_preamble` boilerplate is stripped. Other chats receive a single final reply. A failed stream keeps the text already delivered and appends an interruption notice.
- **Voice transcription**: Voice-only messages on matched sessions transcribe via `POST /v1/audio/transcriptions` before entering `/v1/turn`.
- **L3 proactive push**: Background SSE subscriber connects with `?channel=astrbot`, enforces defensive channel filtering, persists its `Last-Event-ID` cursor (holding `last_seq` for retry when delivery fails across all configured targets), and provides exponential backoff reconnect with per-UMO error isolation.
- **Admin commands**: `/pab status`, `/pab enable`, `/pab disable`, `/pab test-push`.

## Development

```sh
ruff check .
ruff format --check .
pytest -v
python3 scripts/build_zip.py
```

## Related Repositories

| Repository | Active branch | Role |
| --- | --- | --- |
| [wbw1537/personal-agent](https://github.com/wbw1537/personal-agent) | [`codex/homeview-agent`](https://github.com/wbw1537/personal-agent/tree/codex/homeview-agent) | Core Pi SDK agent, turns, audio proxy and L3 proactive event stream ([architecture](https://github.com/wbw1537/personal-agent/blob/codex/homeview-agent/ARCHITECTURE.md)) |
| [wbw1537/astrbot_plugin_personal_agent_bridge](https://github.com/wbw1537/astrbot_plugin_personal_agent_bridge) | [`main`](https://github.com/wbw1537/astrbot_plugin_personal_agent_bridge) | This repository: AstrBot persona router and L3 proactive subscriber |
| [wbw1537/homeview](https://github.com/wbw1537/homeview) | [`codex/homeview-p1`](https://github.com/wbw1537/homeview/tree/codex/homeview-p1) | Vue kiosk and Surface Runtime client |
| [wbw1537/voice-gateway](https://github.com/wbw1537/voice-gateway) | [`main`](https://github.com/wbw1537/voice-gateway) | Stateless STT/TTS speech gateway |
| [wbw1537/knowledge-service](https://github.com/wbw1537/knowledge-service) | [`main`](https://github.com/wbw1537/knowledge-service) | Multi-domain SQLite+FTS5 knowledge graph MCP |
| [wbw1537/worker-orchestrator-mcp](https://github.com/wbw1537/worker-orchestrator-mcp) | [`main`](https://github.com/wbw1537/worker-orchestrator-mcp) | Multi-backend coding worker MCP (`codex`, `agy`, `pi`) |
| [wbw1537/My_Server](https://github.com/wbw1537/My_Server) *(private)* | [`main`](https://github.com/wbw1537/My_Server) | Homelab deployment ([`services/astrbot/personal-agent-bridge`](https://github.com/wbw1537/My_Server/tree/main/services/astrbot/personal-agent-bridge)) and operational runbooks |
