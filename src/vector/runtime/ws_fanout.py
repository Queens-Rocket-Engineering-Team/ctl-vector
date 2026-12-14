from __future__ import annotations
import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING, Any

import orjson

from vector.runtime.metrics import Metrics


if TYPE_CHECKING:
    from collections.abc import Iterable

    from fastapi import WebSocket


logger = logging.getLogger(__name__)


JsonMessage = dict[str, Any]


class BoundedWebSocketFanout:
    """Bounded per-client JSON fan-out for WebSocket streams.

    Publishers stay synchronous and non-blocking. Each connected client owns a
    bounded queue; slow clients lose oldest messages instead of blocking the
    runtime loop that produced the data.
    """

    def __init__(
        self,
        *,
        stream_metric_label: str,
        max_queue: int,
        metrics: Metrics | None = None,
    ) -> None:
        self.metrics = metrics or Metrics()
        self._stream_metric_label = stream_metric_label
        self._max_queue = max_queue
        self._clients: dict[WebSocket, asyncio.Queue[JsonMessage]] = {}

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def publish_message(self, message: JsonMessage) -> None:
        """Queue *message* to every connected client without blocking."""
        self.publish_message_to(message, self._clients)

    def publish_message_to(self, message: JsonMessage, sockets: Iterable[WebSocket]) -> None:
        """Queue *message* to the given subset of clients without blocking.

        Sockets that are not (or no longer) connected are skipped, so callers may
        hold a stale list. When a client's queue is full the *oldest* queued message
        is evicted to make room, so a slow client always converges to fresh data
        instead of draining an ever-stale backlog (latest-wins semantics for live
        streams).
        """
        for socket in sockets:
            queue = self._clients.get(socket)
            if queue is None:
                continue
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
                with contextlib.suppress(asyncio.QueueFull):
                    queue.put_nowait(message)
                self.metrics.record_telemetry_dropped_batch(self._stream_metric_label)

    async def connect_client(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self._clients[websocket] = asyncio.Queue(maxsize=self._max_queue)
        self.metrics.set_ws_clients(self._stream_metric_label, self.client_count)

    async def disconnect_client(self, websocket: WebSocket) -> None:
        self._clients.pop(websocket, None)
        self.metrics.set_ws_clients(self._stream_metric_label, self.client_count)
        self._after_disconnect()
        with contextlib.suppress(Exception):
            await websocket.close()

    async def handle_client(self, websocket: WebSocket) -> None:
        await self.connect_client(websocket)
        queue = self._clients[websocket]
        try:
            while True:
                message = await queue.get()
                await websocket.send_text(orjson.dumps(message).decode())
        except Exception as e:
            logger.debug("WebSocket send error on %s: %r", self._stream_metric_label, e)
        finally:
            await self.disconnect_client(websocket)

    def _after_disconnect(self) -> None:
        """Hook for subclasses that need lifecycle cleanup."""
