"""Application-owned subscriptions for ArcLoom execution events."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from inspect import isawaitable, iscoroutine, iscoroutinefunction
from threading import Lock, local
from typing import Callable, Optional

from arcloom.trace import TraceEvent


Handler = Callable[[TraceEvent], object]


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

    def __init__(self, *, trace: Optional[Callable[[TraceEvent], None]] = None) -> None:
        if trace is not None and not callable(trace):
            raise TypeError("trace must be callable")
        self._trace = trace
        self._listeners: dict[object, tuple[Optional[str], Handler]] = {}
        self._lock = Lock()
        self._publishing = Lock()
        self._active = local()
        self._closed = False
        self.failures = 0
        self.last_failure: Optional[DeliveryFailure] = None

    def subscribe(self, kind: Optional[str], handler: Handler) -> Callable[[], None]:
        """Subscribe in registration order. None matches every kind. Return an idempotent remover."""
        if kind is not None and (not isinstance(kind, str) or not kind.strip()):
            raise ValueError("kind must be a non-empty string or None")
        if not callable(handler) or iscoroutinefunction(handler):
            raise TypeError("Expected a synchronous handler")
        token = object()
        with self._lock:
            self._check_open()
            self._listeners[token] = (kind, handler)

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
                for kind, handler in listeners:
                    if kind is None or kind == event.kind:
                        try:
                            result = handler(deepcopy(event))
                            if isawaitable(result):
                                if iscoroutine(result):
                                    result.close()
                                raise TypeError("Expected a synchronous handler")
                        except Exception as error:
                            self._record_failure(event, handler, error)
            finally:
                self._active.inside = False

    __call__ = publish

    def _record_failure(self, event: TraceEvent, handler: Handler, error: BaseException) -> None:
        failure = DeliveryFailure(
            event.run_id, event.sequence, event.kind,
            getattr(handler, "__qualname__", type(handler).__name__), type(error).__name__,
        )
        with self._lock:
            self.failures += 1
            self.last_failure = failure

    def close(self) -> None:
        """Stop accepting events and release the subscriptions."""
        self._check_external()
        with self._publishing, self._lock:
            self._closed = True
            self._listeners.clear()

    def __enter__(self) -> EventBus:
        self._check_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
