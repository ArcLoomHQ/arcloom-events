# arcloom-events

将同一个 ArcLoom 运行的事件交给主轨迹和多个观察者。需要 Python 3.9+ 和同级目录中的 [ArcLoom 内核](https://github.com/ArcLoomHQ/arcloom)。

```shell
python -m pip install ../arcloom .
python -m unittest discover -s tests -v
```

```python
from arcloom import Profile
from arcloom.contracts import Decision, Reply, Task
from arcloom_events import EventBus


class Echo:
    name = "echo@1"

    def decide(self, context):
        return Decision(Reply(context.task.request))


trace, finished = [], []
with EventBus(trace=trace.append) as bus:
    unsubscribe = bus.subscribe("run_finished", finished.append)
    host = Profile("local", model=Echo()).build(trace=bus)
    result = host.run(Task("one", "hello"))
    unsubscribe()

assert trace[-1] == finished[0]
assert finished[0].run_id == result.run_id
```

应用管理订阅生命周期。在 `run` 之前注册，退出 `with` 时关闭。`subscribe(None, handler)` 接收所有种类，指定字符串则精确匹配。每次发布按照注册顺序读取订阅快照，取消订阅对下次发布生效。重复注册是两份独立订阅。

主轨迹接收原事件，写入异常按调用方的错误处理路径传播。每个观察者收到单独的事件副本，返回值被忽略。回调抛出的普通异常计入 `failures`，`last_failure` 只保存运行 ID、序号、事件类型、回调名和异常类型。观察者在同一总线上递归发布或关闭会触发 `RuntimeError`。
