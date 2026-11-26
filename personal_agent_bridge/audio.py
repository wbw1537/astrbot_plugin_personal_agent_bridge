"""Read a voice attachment for the Personal Agent transcription endpoint."""

import asyncio
import mimetypes
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit
from urllib.request import url2pathname

import aiohttp

from .client import BridgeError

# The Agent accepts about 4 MiB, including multipart overhead.
_MAX_AUDIO_BYTES = 4 * 1024 * 1024


def _read_local(path: Path) -> bytes | None:
    if not path.is_file():
        return None
    with path.open("rb") as source:
        return source.read(_MAX_AUDIO_BYTES + 1)


def _attachment(
    data: bytes, name: str, content_type: str | None = None
) -> tuple[bytes, str, str]:
    if not data or len(data) > _MAX_AUDIO_BYTES:
        raise BridgeError("audio", "Voice attachment is empty or too large.")
    name = re.sub(r"[^\w.-]", "_", name)[-100:] or "voice.ogg"
    mimetype = (
        content_type or mimetypes.guess_type(name)[0] or "application/octet-stream"
    )
    return data, name, mimetype


async def load_audio(component) -> tuple[bytes, str, str]:
    urls = []
    for source in dict.fromkeys(
        getattr(component, attr, None) for attr in ("path", "file", "url")
    ):
        if not isinstance(source, str) or not source:
            continue
        if source.startswith(("https://", "http://")):
            urls.append(source)
            continue
        if source.startswith("file://"):
            uri = urlsplit(source)
            if uri.netloc not in {"", "localhost"}:
                continue
            source = url2pathname(uri.path)
        elif "://" in source:
            continue
        path = Path(source)
        if (data := await asyncio.to_thread(_read_local, path)) is not None:
            return _attachment(data, path.name)

    if not urls:
        raise BridgeError("audio", "Voice attachment is unavailable.")
    url = urls[0]
    # Attachment requests use system TLS trust and carry no Personal Agent credentials.
    timeout = aiohttp.ClientTimeout(total=20, sock_connect=10)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.get(url, allow_redirects=False) as response,
    ):
        if response.status != 200 or (response.content_length or 0) > _MAX_AUDIO_BYTES:
            raise BridgeError("audio", "Could not download the voice attachment.")
        data = bytearray()
        async for chunk in response.content.iter_chunked(64 * 1024):
            data.extend(chunk)
            if len(data) > _MAX_AUDIO_BYTES:
                raise BridgeError("audio", "Voice attachment is too large.")
        return _attachment(
            bytes(data), Path(unquote(response.url.path)).name, response.content_type
        )
