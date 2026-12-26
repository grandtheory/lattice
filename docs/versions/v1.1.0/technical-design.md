# Lattice SDK v1.1.0 · 技术设计

> 输入：需求 [prd.md](prd.md)。本设计只描述 Java SDK（`sdk/java/`）内部与公开 API 形状；Gateway/HTTP 协议保持 v1，不改服务端。

## 架构

### 组件与边界

- **`LatticeNode`**（`sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/LatticeNode.java`）：仍是 WSS 连接、hello/heartbeat/重连、epoch fencing、catalog、command、默认事件 buffer 的唯一所有者。v1.1.0 只增加两个可选协作点：
  1. 当 `Builder.eventReplayHandler(...)` 配置了处理器时，`handleSubscribe` 把合法订阅交给处理器，由处理器通过 `EventReplaySink` 发送历史事件；未配置时保持现有 `streamBuffers` 重放逻辑不变。
  2. `executeCommand` 在发送 `result` 帧尝试之后执行 `CommandReply.afterResult()`。
- **新增公开类型**（均位于 `cn.grandtheory.lattice.sdk.node`）：
  - `SubscribeRequest`：校验后的 `subscribe` 请求快照。
  - `EventReplaySink`：处理器发送历史事件、观察取消的出口。
  - `EventReplayHandler`：应用提供的订阅回放函数接口。
- **`CommandReply`**（`sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/CommandReply.java`）：新增不可变 `afterResult` 字段、`withAfterResult(Runnable)` 与 `afterResult()`；现有工厂行为不变。
- **`LatticeProtocol`**（`sdk/java/src/main/java/cn/grandtheory/lattice/sdk/LatticeProtocol.java`）与 `sdk/java/pom.xml`：版本升到 `1.1.0-SNAPSHOT`；协议常量不变。
- **`FakeTransport` / `LatticeNodeTest`**（`sdk/java/src/test/java/cn/grandtheory/lattice/sdk/node/`）：继续用内存假传输验证帧顺序与生命周期，不需要网络、数据库或 Docker。

### 数据流

**订阅（配置 `EventReplayHandler` 时）**

```
Gateway subscribe frame (subscriptionId, streamId, sinceSeq?, connectionId, epoch)
  └─ LatticeNode.handleSubscribe
       ├─ 现有校验：matchesCurrent / subscriptionId / streamId / sinceSeq
       ├─ subscriptions.put(subscriptionId, streamId)
       ├─ 捕获当前 connectionId/epoch（stateLock 内检查 gen/state/closing）
       ├─ 构造 SubscribeRequest(subscriptionId, streamId, sinceSeq, connectionId, epoch, raw)
       ├─ startReplay(gen, request)
       │    ├─ activeReplays.put(subscriptionId, ReplayContext)（同 ID 旧上下文先 cancel）
       │    └─ workers.execute(virtual thread):
       │          if (!context.isCancelled()) handler.replay(request, context)
       │          catch RuntimeException → log.warn，不断连接
       │          finally → context.cancel(); activeReplays.remove(subscriptionId, context)
       └─ 不执行默认 streamBuffers 重放
```

`ReplayContext.send(event)` 顺序：检查未取消且 `gen/state` 仍有效（否则返回 `false`，不再校验事件）→ 校验 `event != null`、`event.streamId == request.streamId`、`event.sequence > lastSequence`（`lastSequence` 初值为 `request.sinceSeq()`）→ 用实际 `connectionId`/`epoch` 构造帧并 `ensureFrameFits(frame, "event frame")`（同时校验可序列化与 256 KiB 上限）→ 再次检查取消 → `sendSessionFrame(gen, request.connectionId(), request.epoch(), frame)` → 成功则更新 `lastSequence` 并返回 `true`；取消或连接/epoch 过期返回 `false`。重放不修改 `streamBuffers` / `pendingEvents` / `streamEventIds`。

**取消与连接变化**

| 事件 | 动作 |
|---|---|
| `handleUnsubscribe`（`LatticeNode.java`） | 校验当前连接/epoch 后，在 `stateLock` 内复核代际并移除订阅，再按 `expectedGen` 取消对应 `ReplayContext`（不会误取消新连接同 ID 回放） |
| `handleSubscribe` 同 `subscriptionId` 再次到达 | 在 `stateLock` 内记录请求与订阅；`startReplay` 在 `replayLock` 内复核 `gen`/状态/`connectionId`/`epoch`，有效时 `activeReplays.put` 并 cancel 旧上下文，过期则直接 cancel 新上下文且不注册 |
| `failConnection`（在 `stateLock` 内、调度重连之前）/ `markFatal` / `close` | 调用 `cancelAllReplays()`：清空 `activeReplays` 并 cancel 全部上下文；`failConnection` 的清理先于重连调度，避免误取消新连接上的回放 |
| Handler 返回 / 抛异常 / 被拒绝调度 | 标记该上下文 cancel 并从 `activeReplays` 移除同一上下文；记录异常日志。handler 返回后 sink 即失效 |

`ReplayContext.isCancelled()` 返回 `cancelled || closing || gen != generation || state != ESTABLISHED || connectionId 不匹配 request.connectionId() || epoch != request.epoch()`，所以即使取消回调尚未执行，断线后的 `isCancelled()` / `send()` 也会立即反映失效；`runReplay` 在 handler 返回/抛异常的 `finally` 中也会 cancel 上下文。

**命令与 `afterResult`**

```
Gateway command frame
  └─ LatticeNode.handleCommandFrame → workers.execute(executeCommand)
       ├─ ack accepted:true
       ├─ commandHandler.handle(request) → CommandReply
       ├─ 记录 Runnable afterResult = reply.afterResult()
       ├─ 构造 result 帧；若超 256KiB/1KiB relay headroom → 替换为 E_VALIDATION 失败回复（保留原始 afterResult）
       ├─ sendSessionFrame(gen, conn, ep, result)
       └─ afterResult.run()（捕获 RuntimeException → log.warn，不影响 worker/连接）
```

### 并发与安全

- 处理器在 `workers`（`Executors.newVirtualThreadPerTaskExecutor()`）执行，不阻塞 WebSocket 读线程；`ReplayContext.send` 为 `synchronized`，同一订阅的重放事件严格串行且序列递增；实际写帧仍经 `sendSessionFrame`/`writeFrame` 的 `stateLock`/`writeLock` 串行化并校验当前连接/epoch。
- `activeReplays` 由独立 `replayLock` 保护。取消辅助方法只取 `replayLock` 并设置 `AtomicBoolean`；`failConnection` 在持有 `stateLock` 时调用 `cancelAllReplays()`（先于重连调度），形成 `stateLock → replayLock`（写帧失败从 `writeFrame` 进入时可能为 `writeLock → stateLock → replayLock`）。`replayLock` 临界区不获取 `stateLock`/`writeLock`，禁止新增该反向获取；`ReplayContext.send` 持上下文监视器后经 `stateLock → writeLock` 写帧，不获取 `replayLock`。`startReplay` 在 `replayLock` 内复核代际后注册，`cancelReplay` 仅取消 `gen == expectedGen` 的上下文。
- 重放事件和 `publish` 实时事件共用 256 KiB 帧上限；重放事件必须与订阅同 `streamId`，序列在同一 sink 内严格递增；不同订阅/实时事件之间的全局排序由调用方（事件存储游标）负责，SDK 不承担业务排序。
- Handler / `afterResult` 的运行时异常只记录类名日志（不记录 token、payload 或路径），不改变连接状态；`EventReplaySink.send` 的非法事件抛 `IllegalArgumentException`，由 handler 决定跳过或中止。

## 数据模型

无新增持久化数据；仅新增内存状态：

| 状态 | 位置 | 意图 |
|---|---|---|
| `activeReplays: Map<String, ReplayContext>` | `LatticeNode`（`replayLock` 保护） | 按 `subscriptionId` 跟踪当前连接的订阅回放，支持取消与替换 |
| `ReplayContext { gen, request, cancelled, lastSequence }` | `LatticeNode` 内部类（实现 `EventReplaySink`） | 绑定一次订阅的连接代际、请求游标、取消标志与本 sink 已发送序列 |
| `CommandReply.afterResult` | `CommandReply` 不可变字段 | 保存结果帧之后要执行的动作；原 reply 对象不被修改 |

`subscriptions: Map<String, String>` 继续保留现有语义（subscriptionId → streamId），仅用于记录/清理当前订阅；默认 buffer 重放路径与 `publish` 的 `streamBuffers`/`pendingEvents`/`streamEventIds` 结构不变。

## 接口

### 公开类型（`cn.grandtheory.lattice.sdk.node`）

```java
public record SubscribeRequest(
        String subscriptionId,
        String streamId,
        long sinceSeq,
        String connectionId,
        long epoch,
        Map<String, Object> raw) { ... }
```

- 非空白 `subscriptionId`/`streamId`/`connectionId`；`sinceSeq >= 0`；`epoch >= 1`；`raw` 为深度只读副本（含嵌套 map/list）；构造校验失败抛 `IllegalArgumentException`。

```java
public interface EventReplaySink {
    boolean send(StreamEvent event);
    boolean isCancelled();
}

@FunctionalInterface
public interface EventReplayHandler {
    void replay(SubscribeRequest request, EventReplaySink sink);
}
```

```java
// LatticeNode.Builder
public Builder eventReplayHandler(EventReplayHandler handler); // null = 使用默认内存 buffer 重放

// CommandReply
public CommandReply withAfterResult(Runnable action);
public Runnable afterResult(); // 未设置时为 null
```

### 行为契约

| 场景 | 结果 |
|---|---|
| 未配置 `eventReplayHandler`，收到合法 `subscribe` | 与 v1.0.0 相同：记录订阅并从 `streamBuffers` 重放 `sequence > sinceSeq` 的事件 |
| 配置 `eventReplayHandler`，收到合法 `subscribe` | 不重放内存 buffer；在虚拟线程调用 `handler.replay(request, sink)`；同 ID 旧回放在替换时取消 |
| 配置 `eventReplayHandler`，`subscribe` 字段/连接非法 | 仍走现有校验：发送 `error(E_CONFLICT)` / `error(E_VALIDATION)`，不调用 handler |
| `sink.send(event)` 成功 | 发送 `event` 帧（`v/type/eventId/streamId/sequence/commandId?/correlationId?/payload/connectionId/epoch`），返回 `true` |
| `sink.send(event)` 在取消/断线/过期后 | 不发送、不校验事件，返回 `false` |
| `sink.send(event)` 的 `streamId` 不匹配 / 序列不大于 `sinceSeq` 或未递增 / 不可序列化 / 超过 256 KiB | 不发送，抛 `IllegalArgumentException` |
| `unsubscribe` / 断线 / 重连 / 关闭 / fatal 关闭 / 同 ID 替换 | 相关 `ReplayContext` 被 cancel；`isCancelled()` 为 `true`；不再发送旧连接帧 |
| Handler 返回或抛 `RuntimeException` | sink 被 cancel 并清理；异常记录 `log.warn`（agentId/streamId/subscriptionId/异常类），不断连接；后续订阅/命令/事件正常 |
| `CommandReply.afterResult()` 未设置 | 行为与 v1.0.0 相同 |
| `afterResult` 已设置 | `ack` → `result`（发送尝试，包括超限回退后的失败 result）→ `afterResult.run()`；异常只记录日志；每个命令最多执行一次 |
| 结果帧发送失败/连接已断开 | `afterResult` 仍执行一次（与外部 Moss v44 `CommandDispatcher` 的既有顺序语义一致），由回调自行判断连接状态 |

### 版本与兼容性

- `sdk/java/pom.xml` 版本与 `LatticeProtocol.SDK_VERSION`：`1.1.0-SNAPSHOT`。
- 协议常量（`GATEWAY_PROTOCOL_VERSION=v1`、`CATALOG_VERSION=v1`、`HTTP_API_VERSION=v1`、`FRAME_VERSION=1`、`MAX_FRAME_BYTES=256KiB`）不变。
- 现有 `CommandReply.success`/`failure`、`LatticeNode.Builder` 已有方法、`LatticeClient` 全部保持签名与语义；新方法全部是 additive。
- 文档更新 `sdk/java/README.md`：版本/兼容矩阵（1.1.x）、订阅回放钩子、取消/线程/限制、`withAfterResult` 说明。

## 分期

| 期 | 交付 | 验收 |
|---|---|---|
| 1 | 新增 `SubscribeRequest`/`EventReplaySink`/`EventReplayHandler`、`LatticeNode` builder 与回放生命周期/取消/校验 | A1、A2、A3（T1–T3 通过） |
| 2 | `CommandReply.withAfterResult`/`afterResult` 与 `LatticeNode.executeCommand` 回调顺序/异常处理 | A4（T4 通过） |
| 3 | 版本号 `1.1.0-SNAPSHOT`、README 文档、全量 SDK verify 与 CI | A5（T5 通过） |

三个切片同一 PR 交付；每期测试合并入 `LatticeNodeTest`（或同包测试类），不增加外部依赖。

## 开放问题

以下三项已在 C3 由所有者确认（2026-12-26）：

1. **Q1**：`EventReplaySink.send` 遇到非法事件（stream 不匹配、序列不大于 `sinceSeq` 或非递增、不可序列化/超过帧上限）抛 `IllegalArgumentException`；仅取消/连接过期返回 `false`（取消优先，不再校验事件）。
2. **Q2**：配置 `EventReplayHandler` 后完全替代默认内存 buffer 重放；默认路径只在未配置时保留。
3. **Q3**：`afterResult` 在 `result` 帧发送失败（连接已断开）时仍执行一次，与外部 Moss v44 `CommandDispatcher` 在 `sendResult` 后调用 `afterResult` 的语义一致；回调内事件发送会因连接失效自行失败/等待重放。
