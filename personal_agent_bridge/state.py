"""Persistent cursor and delivery counters for the L3 subscriber."""

import json
import logging
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

logger = logging.getLogger(__name__)


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _sanitize_error(value: str) -> str:
    value = re.sub(r"(?i)\bbearer\s+\S+", "Bearer <redacted>", value)
    value = re.sub(
        r"(?i)\b(token|secret|password|api[_-]?key)(\s*[:=]\s*)\S+",
        r"\1\2<redacted>",
        value,
    )
    return " ".join(
        "".join(char if char.isprintable() else " " for char in value).split()
    )[:200]


def _nonnegative_int(value: object, *, default: int | None) -> int | None:
    return value if type(value) is int and value >= 0 else default


class BridgeStateStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError
        except FileNotFoundError:
            data = {}
        except (OSError, ValueError):
            logger.warning("Could not read the Personal Agent Bridge state file.")
            data = {}
        self.last_seq = _nonnegative_int(data.get("last_seq"), default=None)
        self.delivered_count = (
            _nonnegative_int(data.get("delivered_count"), default=None) or 0
        )
        self.failed_count = (
            _nonnegative_int(data.get("failed_count"), default=None) or 0
        )
        self.last_event_at: str | None = None
        if isinstance(timestamp := data.get("last_event_at"), str):
            try:
                self.last_event_at = datetime.fromisoformat(timestamp).isoformat()
            except ValueError:
                pass
        self.last_error = (
            data.get("last_error") if isinstance(data.get("last_error"), str) else None
        )

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @last_error.setter
    def last_error(self, value: str | None) -> None:
        self._last_error = _sanitize_error(value) if value else None

    def save(self) -> None:
        data = {
            "last_seq": self.last_seq,
            "last_event_at": self.last_event_at,
            "delivered_count": self.delivered_count,
            "failed_count": self.failed_count,
            "last_error": self.last_error,
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        file = NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=self.path.parent,
            suffix=".tmp",
            delete=False,
        )
        temp_path = Path(file.name)
        try:
            with file:
                json.dump(data, file, ensure_ascii=False)
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())
            os.replace(temp_path, self.path)
        finally:
            temp_path.unlink(missing_ok=True)
