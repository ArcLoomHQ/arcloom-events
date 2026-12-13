"""Application-owned subscriptions for ArcLoom execution events."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import dataclass
from inspect import isawaitable, iscoroutine, iscoroutinefunction
from threading import BoundedSemaphore, Lock, local
from typing import Callable, Optional

from arcloom.trace import TraceEvent


Handler = Callable[[TraceEvent], object]


def _is_async(handler: Handler) -> bool:
    return iscoroutinefunction(handler) or iscoroutinefunction(getattr(handler, "__call__", None))


@dataclass(frozen=True)
class DeliveryFailure:
    """Identify a failed delivery without retaining the payload or exception."""

    run_id: str
    sequence: int
    kind: str
    handler: str
    error_type: str


class EventBus:
    """Publish through profile.build(trace=bus). Own one bus per observation scope."""

    def __init__(
        self, *, trace: Optional[Callable[[TraceEvent], None]] = None, max_pending: int = 64,
    ) -> None:
        if type(max_pending) is not int or max_pending < 1:
            raise ValueError("max_pending must be a positive integer")
        if trace is not None and (not callable(trace) or _is_async(trace)):
            raise TypeError("trace must be a synchronous callable")
        self._slots = BoundedSemaphore(max_pending)
        self._worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="arcloom-events")
        self.dropped = 0
        self._trace = trace
        self._listeners: dict[object, tuple[Optional[str], Handler, bool]] = {}
        self._lock = Lock()
        self._publishing = Lock()
        self._active = local()
        self._closed = False
        self.failures = 0
        self.last_failure: Optional[DeliveryFailure] = None

    def subscribe(
        self, kind: Optional[str], handler: Handler, *, background: bool = False,
    ) -> Callable[[], None]:
        """Return an idempotent remover. None matches every kind.

        Synchronous subscribers run in registration order. A background subscriber
        gets a copy if a pending slot is available. Otherwise dropped increases.
        """
        if kind is not None and (not isinstance(kind, str) or not kind.strip()):
            raise ValueError("kind must be a non-empty string or None")
        if not callable(handler):
            raise TypeError("Expected a callable handler")
        if not background and _is_async(handler):
            raise TypeError("Coroutine handlers require background=True")
        token = object()
        with self._lock:
            self._check_open()
            self._listeners[token] = (kind, handler, background)

        def unsubscribe() -> None:
            with self._lock:
                self._listeners.pop(token, None)

        return unsubscribe

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("Event bus is closed")

    def _check_external(self) -> None:
        if getattr(self._active, "inside", False):
            raise RuntimeError("A handler cannot publish to or close its own bus")

    def publish(self, event: TraceEvent) -> None:
        """Write the primary trace first. Isolate ordinary observer failures."""
        self._check_external()
        with self._publishing:
            with self._lock:
                self._check_open()
                listeners = tuple(self._listeners.values())
            self._active.inside = True
            try:
                if self._trace is not None:
                    self._trace(event)
                for kind, handler, background in listeners:
                    if kind is not None and kind != event.kind:
                        continue
                    try:
                        if background:
                            self._enqueue(handler, event)
                        else:
                            result = handler(deepcopy(event))
                            if isawaitable(result):
                                if iscoroutine(result):
                                    result.close()
                                raise TypeError("Coroutine handlers require background=True")
                    except Exception as error:
                        self._record_failure(event, handler, error)
            finally:
                self._active.inside = False

    __call__ = publish

    def _enqueue(self, handler: Handler, event: TraceEvent) -> None:
        if not self._slots.acquire(blocking=False):
            self.dropped += 1
            return
        try:
            self._worker.submit(self._deliver, handler, deepcopy(event))
        except BaseException:
            self._slots.release()
            raise

    def _deliver(self, handler: Handler, event: TraceEvent) -> None:
        self._active.inside = True
        try:
            result = handler(event)
            if iscoroutine(result):
                asyncio.run(result)
            elif isawaitable(result):
                raise TypeError("Return a coroutine, not an existing task or future")
        except (Exception, asyncio.CancelledError) as error:
            self._record_failure(event, handler, error)
        finally:
            self._active.inside = False
            self._slots.release()

    def _record_failure(self, event: TraceEvent, handler: Handler, error: BaseException) -> None:
        failure = DeliveryFailure(
            event.run_id, event.sequence, event.kind,
            getattr(handler, "__qualname__", type(handler).__name__), type(error).__name__,
        )
        with self._lock:
            self.failures += 1
            self.last_failure = failure

    def close(self) -> None:
        """Stop accepting events, release subscriptions and drain accepted deliveries."""
        self._check_external()
        with self._publishing, self._lock:
            self._closed = True
            self._listeners.clear()
        self._worker.shutdown(wait=True)

    def __enter__(self) -> EventBus:
        self._check_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
