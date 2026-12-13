import unittest

from arcloom import Plugin, Profile
from arcloom.contracts import Decision, Reply, RetryPolicy, Task, Tool, ToolCall, ToolFailure, ToolSpec
from arcloom.services import Extension
from arcloom.trace import TraceEvent
from arcloom_events import EventBus


def sample(sequence=1):
    return TraceEvent("run", "task", sequence, "time", "sample", {"path": ["first"]})


class Echo:
    name = "echo"

    def decide(self, context):
        return Decision(Reply(context.task.request))


class EventTests(unittest.TestCase):
    def test_trace_runs_first_and_unsubscription_affects_only_future_snapshots(self):
        order = []
        with EventBus(trace=lambda event: order.append("trace")) as bus:
            def first(event):
                order.append("first")
                unsubscribe()

            bus.subscribe(None, first)
            unsubscribe = bus.subscribe("sample", lambda event: order.append("second"))
            bus.subscribe("another", lambda event: order.append("unexpected"))
            bus.publish(sample())
            unsubscribe()
            bus(sample(2))
        self.assertEqual(order, ["trace", "first", "second", "trace", "first"])

    def test_failing_observer_cannot_change_the_trace_or_later_observers(self):
        primary, copies = [], []

        def broken(event):
            event.details["path"].append("changed")
            raise ValueError("private content")

        with EventBus(trace=primary.append) as bus:
            bus.subscribe(None, broken)
            bus.subscribe(None, copies.append)
            bus(sample())
        self.assertEqual(primary, [sample()])
        self.assertEqual(copies, [sample()])
        self.assertEqual(bus.failures, 1)
        self.assertEqual(bus.last_failure.error_type, "ValueError")
        self.assertEqual(bus.last_failure.sequence, 1)
        self.assertNotIn("private content", repr(bus.last_failure))

    def test_primary_trace_exception_propagates(self):
        def broken(event):
            raise OSError("disk unavailable")

        received = []
        with EventBus(trace=broken) as bus:
            bus.subscribe(None, received.append)
            with self.assertRaises(OSError):
                bus(sample())
        self.assertEqual(received, [])

    def test_scope_covers_plugin_setup_and_cleanup(self):
        lifecycle = []

        def setup(ctx):
            ctx.on_close(lambda: lifecycle.append("closed"))

        with EventBus() as bus:
            bus.subscribe(None, lambda event: lifecycle.append(event.kind))
            profile = Profile("test", model=Echo(), plugins=(Plugin("p", "1", setup),))
            result = profile.build(trace=bus).run(Task("id", "test"))
        self.assertEqual(result.answer, "test")
        self.assertEqual(lifecycle[:2], ["run_started", "plugins_ready"])
        self.assertEqual(lifecycle[-2:], ["closed", "run_finished"])
        bus.close()
        with self.assertRaises(RuntimeError):
            bus(sample())
        with self.assertRaises(RuntimeError):
            bus.subscribe(None, lifecycle.append)

    def test_recursive_observer_does_not_mask_a_component_error(self):
        class Broken:
            name = "broken"

            def step(self, session, stage):
                raise RuntimeError("original failure")

        trace = []
        with EventBus() as bus:
            bus.subscribe(None, bus.publish)
            bus.subscribe(None, trace.append)
            with self.assertRaisesRegex(RuntimeError, "original failure"):
                Profile("error", strategy=Broken()).build(bus).run(Task("id", "test"))
        self.assertEqual(bus.failures, len(trace))
        self.assertEqual([item.kind for item in trace[-2:]], ["component_error", "run_finished"])
        self.assertEqual(trace[-1].details["status"], "component_error")

    def test_reused_host_keeps_run_ids_and_event_sequences_separate(self):
        trace, finished = [], []
        with EventBus(trace=trace.append) as bus:
            bus.subscribe("run_finished", finished.append)
            host = Profile("echo", model=Echo()).build(bus)
            results = [host.run(Task("id", "text")) for _ in range(2)]
        self.assertEqual([event.run_id for event in finished], [result.run_id for result in results])
        for result in results:
            numbers = [event.sequence for event in trace if event.run_id == result.run_id]
            self.assertEqual(numbers, list(range(1, len(numbers) + 1)))

    def test_observers_can_see_each_attempt_but_only_the_policy_retries(self):
        class Lookup:
            name = "lookup"

            def decide(self, context):
                if not context.history:
                    return Decision(ToolCall("read", {}))
                return Decision(Reply("done"))

        def read(arguments, invocation):
            if invocation.attempt == 1:
                raise ToolFailure("timeout", retryable=True)
            return {"answer": "ok"}

        def record(observation):
            observations.append(observation)
            return observation

        for retry in (False, True):
            failures, observations, trace = [], [], []

            def suggest_retry(event):
                failures.append(event.details["code"])
                return not retry

            profile = Profile(
                "lookup", Lookup(), (Tool(ToolSpec("read", "", ()), "1", read),),
                retry_policy=RetryPolicy("fixture", lambda failure, attempt: retry),
                extensions=(Extension("observe", after_tool=record),),
            )
            with EventBus(trace=trace.append) as bus:
                bus.subscribe("tool_failed", suggest_retry)
                result = profile.build(bus).run(Task("id", "lookup"))
            self.assertEqual(result.tool_calls, 2 if retry else 1)
            self.assertEqual(failures, ["timeout"])
            self.assertEqual(observations, list(result.state.history))
            self.assertEqual(len(observations), 1)
            self.assertEqual(any(event.kind == "tool_retrying" for event in trace), retry)
