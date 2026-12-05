"""Personal Agent HTTP and SSE protocol."""

import json
import ssl
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import aclosing
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

import aiohttp


class BridgeError(Exception):
    def __init__(self, category: str, message: str) -> None:
        super().__init__(message)
        self.category = category
        self.message = message


@dataclass(frozen=True, slots=True)
class TurnResult:
    text: str
    turn_id: str | None = None
    usage: dict | None = None


@dataclass(frozen=True, slots=True)
class TurnChunk:
    kind: Literal["text_delta", "tool_preamble"]
    text: str


@dataclass(frozen=True, slots=True)
class ProactiveEvent:
    seq: int
    text: str
    raw: dict


async def _read_sse(
    response: aiohttp.ClientResponse,
) -> AsyncIterator[tuple[str, str, str]]:
    event_name, event_id = "", ""
    data: list[str] = []
    async for line in response.content:
        line = line.decode("utf-8", errors="replace").rstrip("\r\n")
        if not line:
            if data:
                yield event_name or "message", event_id, "\n".join(data)
            event_name, event_id = "", ""
            data.clear()
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "event":
            event_name = value
        elif field == "id" and "\x00" not in value:
            event_id = value
        elif field == "data":
            data.append(value)


def _parse_object(data: str | bytes) -> dict:
    try:
        obj = json.loads(data)
    except (ValueError, UnicodeError):
        raise BridgeError("protocol", "Personal Agent sent invalid JSON.") from None
    if not isinstance(obj, dict):
        raise BridgeError("protocol", "Personal Agent sent an unexpected response.")
    return obj


def _check_status(response: aiohttp.ClientResponse) -> None:
    if response.status != 200:
        raise BridgeError(
            "http_error", f"Personal Agent returned HTTP {response.status}."
        )


def _turn_result(data: dict, *, fallback: str | None = None) -> TurnResult:
    reply = data.get("text", fallback)
    if not isinstance(reply, str):
        raise BridgeError("protocol", "Personal Agent response is missing text.")
    turn_id = data.get("turnId")
    usage = data.get("usage")
    return TurnResult(
        text=reply,
        turn_id=turn_id if isinstance(turn_id, str) else None,
        usage=usage if isinstance(usage, dict) else None,
    )


class PersonalAgentClient:
    def __init__(
        self,
        agent_url: str,
        token_file: str | Path,
        ca_file: str | Path | None = None,
        turn_timeout_seconds: int = 95,
    ) -> None:
        try:
            url = urlsplit(agent_url.strip())
            port = url.port
        except ValueError:
            raise BridgeError("config", "Invalid Personal Agent URL.") from None
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
            or port == 0
            or any(
                character.isspace() or ord(character) < 32
                for character in agent_url.strip()
            )
        ):
            raise BridgeError("config", "Invalid Personal Agent URL.")
        if turn_timeout_seconds <= 0:
            raise BridgeError("config", "Personal Agent timeout must be positive.")
        self.agent_url = url.geturl().rstrip("/")
        self._token_file = Path(token_file)
        self._ca_file = ca_file
        self._ssl: ssl.SSLContext | None = None
        self._timeout = aiohttp.ClientTimeout(
            total=turn_timeout_seconds, sock_connect=10
        )
        self._session: aiohttp.ClientSession | None = None

    def _http(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    def _agent_ssl(self) -> ssl.SSLContext:
        if self._ssl is None:
            try:
                self._ssl = ssl.create_default_context(cafile=self._ca_file or None)
            except (OSError, ValueError):
                raise BridgeError(
                    "config", "Cannot load the Personal Agent CA bundle."
                ) from None
        return self._ssl

    def _headers(self, accept: str) -> dict[str, str]:
        try:
            token = self._token_file.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError):
            raise BridgeError(
                "config", "Cannot read the Personal Agent token file."
            ) from None
        if not token or any(not "!" <= character <= "~" for character in token):
            raise BridgeError("config", "Invalid Personal Agent token file.")
        return {"Authorization": f"Bearer {token}", "Accept": accept}

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()

    async def send_turn(
        self,
        *,
        text: str,
        session_id: str,
        principal_id: str,
        origin_surface_id: str,
        input_mode: str = "text",
        timezone: str = "Asia/Shanghai",
    ) -> TurnResult:
        async with aclosing(
            self.stream_turn(
                text=text,
                session_id=session_id,
                principal_id=principal_id,
                origin_surface_id=origin_surface_id,
                input_mode=input_mode,
                timezone=timezone,
            )
        ) as events:
            async for event in events:
                if isinstance(event, TurnResult):
                    return event
        raise BridgeError("protocol", "Personal Agent stream closed before completion.")

    async def stream_turn(
        self,
        *,
        text: str,
        session_id: str,
        principal_id: str,
        origin_surface_id: str,
        input_mode: str = "text",
        timezone: str = "Asia/Shanghai",
    ) -> AsyncGenerator[TurnChunk | TurnResult, None]:
        payload = {
            "version": 1,
            "sessionId": session_id,
            "text": text,
            "request": "chat",
            "principalId": principal_id,
            "originSurfaceId": origin_surface_id,
            "inputMode": input_mode,
            "replyModes": ["text"],
            "timezone": timezone,
        }
        headers = self._headers("text/event-stream")
        headers["Content-Type"] = "application/json"
        async with self._http().post(
            f"{self.agent_url}/v1/turn",
            json=payload,
            headers=headers,
            ssl=self._agent_ssl(),
            timeout=self._timeout,
            allow_redirects=False,
        ) as response:
            _check_status(response)
            if response.content_type == "application/json":
                yield _turn_result(_parse_object(await response.read()))
                return
            if response.content_type != "text/event-stream":
                raise BridgeError(
                    "protocol", "Personal Agent did not send an event stream."
                )

            deltas: list[str] = []
            async for name, _, raw in _read_sse(response):
                if name not in {"text_delta", "tool_preamble", "done", "error"}:
                    continue
                data = _parse_object(raw)
                if name == "error":
                    token = headers["Authorization"].removeprefix("Bearer ")
                    category = data.get("category")
                    message = data.get("message")
                    raise BridgeError(
                        category.replace(token, "<redacted>")
                        if isinstance(category, str)
                        else "agent_error",
                        message.replace(token, "<redacted>")
                        if isinstance(message, str)
                        else "Personal Agent reported an error.",
                    )
                if name == "done":
                    yield _turn_result(
                        data, fallback="".join(deltas) if deltas else None
                    )
                    return
                if name == "tool_preamble":
                    preamble = data.get("text")
                    if isinstance(preamble, str) and preamble.strip():
                        yield TurnChunk("tool_preamble", preamble.strip())
                    continue
                delta = data.get("delta")
                if isinstance(delta, str) and delta:
                    deltas.append(delta)
                    yield TurnChunk("text_delta", delta)
            raise BridgeError(
                "protocol", "Personal Agent stream closed before completion."
            )

    async def transcribe_audio(
        self,
        audio_bytes: bytes,
        *,
        filename: str = "voice.ogg",
        content_type: str = "application/octet-stream",
    ) -> str:
        form = aiohttp.FormData()
        form.add_field(
            "file", audio_bytes, filename=filename, content_type=content_type
        )
        form.add_field("model", "default")
        async with self._http().post(
            f"{self.agent_url}/v1/audio/transcriptions",
            data=form,
            headers=self._headers("application/json"),
            ssl=self._agent_ssl(),
            timeout=self._timeout,
            allow_redirects=False,
        ) as response:
            _check_status(response)
            data = _parse_object(await response.read())
            if not isinstance(data.get("text"), str):
                raise BridgeError(
                    "protocol", "Personal Agent transcription is missing text."
                )
            return data["text"]

    async def stream_events(
        self,
        *,
        principal_id: str,
        after_seq: int | None = None,
        channel: str | None = "astrbot",
        on_open: Callable[[], None] | None = None,
    ) -> AsyncIterator[ProactiveEvent]:
        headers = self._headers("text/event-stream")
        if after_seq is not None:
            headers["Last-Event-ID"] = str(after_seq)
        params = {"principal": principal_id}
        if channel:
            params["channel"] = channel
        async with self._http().get(
            f"{self.agent_url}/v1/events/stream",
            params=params,
            headers=headers,
            ssl=self._agent_ssl(),
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=90),
            allow_redirects=False,
        ) as response:
            _check_status(response)
            if response.content_type != "text/event-stream":
                raise BridgeError(
                    "protocol", "Personal Agent did not send an event stream."
                )
            if on_open is not None:
                on_open()
            async for name, event_id, raw in _read_sse(response):
                if name != "proactive":
                    continue
                data = _parse_object(raw)
                try:
                    seq = int(event_id) if event_id else data.get("seq")
                except ValueError:
                    seq = None
                if (
                    type(seq) is not int
                    or seq < 0
                    or not isinstance(data.get("text"), str)
                ):
                    raise BridgeError(
                        "protocol", "Personal Agent sent an invalid proactive event."
                    )
                yield ProactiveEvent(seq=seq, text=data["text"], raw=data)
