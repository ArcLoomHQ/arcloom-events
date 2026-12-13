# arcloom-events

在主轨迹之外分发同步和后台运行通知，支持取消订阅和有限队列。

**Python 3.9+** · [版本 0.1.0](pyproject.toml) · [源码](src/) · [ArcLoom 内核](https://github.com/ArcLoomHQ/arcloom) · [Apache-2.0](LICENSE)

## 安装

在 [ArcLoomHQ](https://github.com/ArcLoomHQ) 下检出以下依赖仓库，与本仓库放在同一级目录。安装命令包含下方示例和测试所需的本地组件。

[arcloom](https://github.com/ArcLoomHQ/arcloom)

激活虚拟环境，在本仓库根目录执行。

```shell
python -m pip install ../arcloom .
```

## 快速开始

订阅一个结束事件，取消后再发送一次。将以下代码保存到临时目录下的 `demo.py`，用当前环境执行 `python demo.py`。

```python
from arcloom.trace import TraceEvent
from arcloom_events import EventBus

seen = []
event = TraceEvent("r", "task", 1, "2026-01-01T00:00:00Z", "run_finished", {})
with EventBus() as bus:
    remove = bus.subscribe("run_finished", seen.append)
    bus(event)
    remove()
    bus(event)
print(len(seen))
```

预期输出

```text
1
```

## 使用说明

将同一个 ArcLoom 运行的事件交给主轨迹和多个观察者。需要 Python 3.9+ 和同级目录中的 [ArcLoom 内核](https://github.com/ArcLoomHQ/arcloom)。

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

### 后台投递

```python
from arcloom.trace import TraceEvent
from arcloom_events import EventBus

received = []

async def export(event):
    received.append((event.run_id, event.sequence))

with EventBus(max_pending=16) as bus:
    bus.subscribe("run_finished", export, background=True)
    bus.publish(TraceEvent("run", "task", 1, "2026-12-13T00:00:00Z", "run_finished", {}))

assert received == [("run", 1)]
assert (bus.failures, bus.dropped) == (0, 0)
```

- `background=True` 接收普通函数或协程函数。单个后台线程按入队顺序执行回调，每次协程调用使用自己的事件循环。回调需要自行管理超时，避免依赖主线程的事件循环和已关闭的插件连接。
- `max_pending` 默认 64，统计本总线上正在执行和等待的后台投递次数。同一事件匹配两个后台订阅时需要两个名额。容量满时跳过新投递并增加 `dropped`。完整轨迹和同步订阅仍会执行。
- 取消订阅只影响之后的发布。`close()` 停止接收，等待已接受的回调结束，可重复调用。退出 `with` 后读取最终统计。运行异常也触发清理。队列在进程内，重启会丢失未完成项。
- 应用应为不同租户建立独立总线。复用总线时用 `(run_id, sequence)` 关联事件，同一总线上的多个运行共享订阅、队列和统计。

## 测试与验证

在仓库根目录运行[测试用例](tests/)。

```shell
python -m unittest discover -s tests -v
```

上面的快速示例和回归测试不需要远程模型凭据。提交问题时请附上 Python 版本、最小输入和预期结果，并删去本地凭据与用户数据。

## 许可证

本项目采用 [Apache License 2.0](LICENSE)，SPDX 标识为 `Apache-2.0`。
