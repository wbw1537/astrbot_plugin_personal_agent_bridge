"""Reconnect to the L3 stream and deliver each notification to AstrBot sessions."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from contextlib import aclosing, suppress

from .client import PersonalAgentClient, ProactiveEvent
from .router import redact_umo
from .state import BridgeStateStore, utc_now

logger = logging.getLogger(__name__)
_SEND_TIMEOUT = 10
_INITIAL_BACKOFF = 2
_MAX_BACKOFF = 60
SendFunction = Callable[[str, str], Awaitable[bool | None]]


async def _deliver_one(send_fn: SendFunction, umo: str, text: str) -> bool:
    try:
        async with asyncio.timeout(_SEND_TIMEOUT):
            if await send_fn(umo, text) is not False:
                return True
    except Exception:
        pass
    logger.warning("Personal Agent push failed for %s.", redact_umo(umo))
    return False


async def deliver_to_targets(
    send_fn: SendFunction, targets: Sequence[str], text: str
) -> list[bool]:
    return await asyncio.gather(*(_deliver_one(send_fn, umo, text) for umo in targets))


class ProactiveDeliveryWorker:
    def __init__(
        self,
        client: PersonalAgentClient,
        state_store: BridgeStateStore,
        *,
        principal_id: str,
        proactive_target_umos: Sequence[str],
        send_fn: SendFunction,
    ) -> None:
        self.client = client
        self.state_store = state_store
        self.principal_id = principal_id
        self.targets = tuple(proactive_target_umos)
        self.send_fn = send_fn
        self.connected = False
        self.reconnect_count = 0
        self.last_connected_at: str | None = None
        self.last_disconnect_error: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._state_dirty = False

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(
                self._run(), name="personal-agent-bridge-proactive"
            )

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    def _save_state(self) -> None:
        try:
            self.state_store.save()
        except OSError:
            raise _StateWriteError from None
        self._state_dirty = False

    async def _process(self, event: ProactiveEvent) -> None:
        state = self.state_store
        if state.last_seq is not None and event.seq <= state.last_seq:
            return
        channels = event.raw.get("channels")
        if isinstance(channels, list) and channels and "astrbot" not in channels:
            state.last_seq = event.seq
            state.last_event_at = utc_now()
            self._state_dirty = True
            self._save_state()
            return
        if (text := event.text.strip()) and self.targets:
            outcomes = await deliver_to_targets(self.send_fn, self.targets, text)
            succeeded = sum(outcomes)
            failed = len(outcomes) - succeeded
            state.delivered_count += succeeded
            state.failed_count += failed
            if failed:
                state.last_error = "Proactive delivery failed."
            if succeeded == 0 and failed > 0:
                state.last_event_at = utc_now()
                self._save_state()
                raise _DeliveryError("Proactive delivery failed for all targets.")
        state.last_seq = event.seq
        state.last_event_at = utc_now()
        self._state_dirty = True
        self._save_state()

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        backoff = _INITIAL_BACKOFF
        opened_at: float | None = None

        def on_open() -> None:
            nonlocal opened_at
            opened_at = loop.time()
            self.connected = True
            self.last_connected_at = utc_now()

        while True:
            opened_at = None
            try:
                if self._state_dirty:
                    # Commit a previous delivery before asking the server for more events.
                    self._save_state()
                async with aclosing(
                    self.client.stream_events(
                        principal_id=self.principal_id,
                        after_seq=self.state_store.last_seq,
                        on_open=on_open,
                    )
                ) as stream:
                    async for event in stream:
                        backoff = _INITIAL_BACKOFF
                        await self._process(event)
                self.last_disconnect_error = "Personal Agent event stream closed."
            except _StateWriteError:
                self.last_disconnect_error = (
                    "Could not persist the Personal Agent event cursor."
                )
            except _DeliveryError:
                self.last_disconnect_error = "Proactive delivery failed."
            except Exception:
                self.last_disconnect_error = "Personal Agent event stream unavailable."
            finally:
                self.connected = False

            # An idle stream can be healthy. Fast open/close loops still need backoff.
            if opened_at is not None and loop.time() - opened_at >= _INITIAL_BACKOFF:
                backoff = _INITIAL_BACKOFF
            self.reconnect_count += 1
            logger.warning(
                "%s Reconnecting in %s seconds.", self.last_disconnect_error, backoff
            )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _MAX_BACKOFF)


class _StateWriteError(Exception):
    pass


class _DeliveryError(Exception):
    pass
