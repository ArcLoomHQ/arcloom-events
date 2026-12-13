import asyncio
import unittest
from threading import Event, get_ident

from arcloom.trace import TraceEvent
from arcloom_events import EventBus


def sample(sequence):
    return TraceEvent("run", "task", sequence, "time", "sample", {"path": [sequence]})


class BackgroundTests(unittest.TestCase):
    def test_bounded_worker_preserves_order_and_drains_accepted_snapshots(self):
        started, release = Event(), Event()
        received, primary, synchronous = [], [], []

        def record(event):
            started.set()
            if not release.wait(timeout=5):
                raise TimeoutError("test did not release the worker")
            received.append((event.sequence, event.details["path"]))

        with EventBus(trace=primary.append, max_pending=2) as bus:
            unsubscribe = bus.subscribe("sample", record, background=True)
            bus.subscribe(None, synchronous.append)
            try:
                bus(sample(1))
                self.assertTrue(started.wait(timeout=5))
                queued = sample(2)
                bus(queued)
                queued.details["path"].append("later")
                bus(sample(3))
                self.assertEqual(bus.dropped, 1)
                unsubscribe()
                bus(sample(4))
                self.assertEqual(bus.dropped, 1)
                self.assertEqual(len(primary), 4)
                self.assertEqual(len(synchronous), 4)
            finally:
                release.set()
        self.assertEqual(received, [(1, [1]), (2, [2])])
        self.assertEqual(bus.failures, 0)

    def test_callback_error_and_cancellation_do_not_starve_the_next_event(self):
        received = []
        publisher = get_ident()

        async def observe(event):
            await asyncio.sleep(0)
            if event.sequence == 1:
                raise ValueError("observer")
            if event.sequence == 2:
                raise asyncio.CancelledError()
            received.append((event.sequence, get_ident()))

        with EventBus() as bus:
            bus.subscribe(None, observe, background=True)
            for sequence in (1, 2, 3):
                bus(sample(sequence))
        self.assertEqual(bus.failures, 2)
        self.assertEqual(bus.last_failure.error_type, "CancelledError")
        self.assertEqual(received[0][0], 3)
        self.assertNotEqual(received[0][1], publisher)

    def test_scope_drains_on_exception_without_masking_the_caller_error(self):
        received = []
        with self.assertRaisesRegex(ValueError, "caller"):
            with EventBus() as bus:
                bus.subscribe(None, received.append, background=True)
                bus(sample(1))
                raise ValueError("caller")
        self.assertEqual(received, [sample(1)])
        with self.assertRaises(RuntimeError):
            bus.publish(sample(2))

    def test_invalid_capacity_and_inline_coroutine_are_rejected(self):
        async def observe(event):
            return None

        class AsyncObserver:
            async def __call__(self, event):
                return None

        with self.assertRaises(TypeError):
            EventBus(trace=AsyncObserver())
        for capacity in (0, True, 1.5):
            with self.assertRaises(ValueError):
                EventBus(max_pending=capacity)
        with EventBus() as bus:
            with self.assertRaisesRegex(TypeError, "background"):
                bus.subscribe("sample", observe)

    def test_worker_cannot_close_its_own_bus_or_republish_recursively(self):
        with EventBus() as bus:
            bus.subscribe(None, bus.publish, background=True)
            bus.subscribe(None, lambda event: bus.close(), background=True)
            bus(sample(1))
        self.assertEqual(bus.failures, 2)
        self.assertEqual(bus.last_failure.error_type, "RuntimeError")
