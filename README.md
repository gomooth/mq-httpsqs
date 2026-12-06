# mq-httpsqs — HTTPSQS 队列驱动（消费者 + 生产者）

基于 HTTPSQS 协议实现的 MQ 驱动仓（`github.com/gomooth/mq` 契约的消费与生产实现），通过 HTTP API 与 HTTPSQS 服务交互。


## 特性

- **Pull 模式消费**：客户端主动拉取消息
- **双模式重试**：同步阻塞重试 / 再入队重试
- **Per-Queue 配置**：支持每个队列独立覆盖全局配置（客户端、重试次数、退避策略等）
- **死信处理**：重试耗尽后支持自定义死信处理器
- **优雅关闭**：停机先退净消费循环，再带超时排空在途失败回调
- **指标集成**：内置 OpenTelemetry 指标（消费/重试/死信计数）

---

## 快速开始

```go
client := httpsqs.NewClient(&httpsqs.Config{Addr: "http://localhost:1218"})

consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),
    httpsqs.WithConsumer("orders", orderHandler),
    httpsqs.WithMaxRetry(3),
)

mgr := app.NewManager()
mgr.Register(consumer)
mgr.MustRun(context.Background())
```

---

## 投递语义

**at-most-once（至多一次）**：HTTPSQS 的 `Get` 是破坏性读——消息一旦取出即从服务端队列移除，本驱动不落任何备份（无备份协议）。因此：

- 消息取出后、handler 处理完成前，进程崩溃或被强杀，该消息**永久丢失**（崩溃窗口丢消息）；
- 消费重试（同步重试 / 再入队重试）只覆盖「handler 返回错误」的路径，覆盖不了进程级崩溃；停机中断（停机时处理中消息失败）也不会安置——内核不安置、引擎无备份，消息同样丢失；
- 优雅停机（`Shutdown`）按「取消 → 等消费循环退净 → 带超时排空在途失败回调」收口，尽力避免正常停机窗口丢安置，但这不改变崩溃场景下的至多一次语义。

对消息丢失零容忍的业务，请选用带确认或备份协议的驱动（如 redis），或在业务侧自行持久化。

---

## 消费者

### 创建

```go
consumer := httpsqs.NewConsumer(opts ...ConsumerOption)
```

### 全局配置选项

| 选项 | 说明 | 默认值 |
|------|------|--------|
| `WithHTTPSQSClient(client)` | HTTPSQS 客户端（必填） | — |
| `WithMaxRetry(n)` | 最大重试次数，0=不重试 | 3 |
| `WithBackoff(b)` | 退避策略 | `ExponentialDelay{Base:1s, Max:5min}` |
| `WithRetryMode(mode)` | 重试模式 | `RetryModeSync` |
| `WithHandlerTimeout(d)` | 单次 handler 超时 | 0（不限） |
| `WithEmptyQueueSleep(d)` | 队列空时休眠间隔 | 1s |
| `WithFailedHandler(fn)` | 重试耗尽后的回调 | 日志记录 |
| `WithPanicHandler(fn)` | panic 恢复后的回调 | 无 |
| `WithConsumerLogger(l)` | 日志器 | `slog.Default()` |
| `WithConsumer(queue, handler, ...)` | 预注册消费者 | — |
| `WithConsumers(regs...)` | 批量预注册消费者 | — |

### 注册处理器

```go
// 方式一：预注册（推荐）
consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),
    httpsqs.WithConsumer("orders", orderHandler),
)

// 方式二：启动前注册
consumer := httpsqs.NewConsumer(httpsqs.WithHTTPSQSClient(client))
consumer.Register("orders", orderHandler)
```

### IHandler 接口

```go
// 统一使用 github.com/gomooth/mq 的 IHandler（引擎无关）：
// Handle(ctx context.Context, msg mq.Message) error
// 可选死信接口：OnDeadLetter(ctx context.Context, msg mq.Message, err error) error
// mq.Message 携带 Queue/Data 与引擎专属访问器（msg.HttpsqSPosition()）
```

注意参数与 Redis/Kafka 的区别：
- `data string`：消息内容为字符串（非 `[]byte`），因为 HTTPSQS 返回文本
- `pos int64`：消息位置，可用于确认或追踪

**函数适配器**：

```go
handler := httpsqs.FuncHandler(func(ctx context.Context, queue string, data string, pos int64) error {
    fmt.Println(queue, data, pos)
    return nil
})
```

### 死信处理器（可选）

实现 `DeadLetterHandler` 接口，重试耗尽后自动调用：

```go
type OrderHandler struct{}

func (h *OrderHandler) Handle(ctx context.Context, msg mq.Message) error {
    return errors.New("处理失败")
}

func (h *OrderHandler) OnDeadLetter(ctx context.Context, msg mq.Message, lastErr error) error {
    // 写入死信表、发送告警等
    return nil
}
```

---

## Per-Queue 配置

HTTPSQS 支持每个队列独立覆盖全局配置，这是与 Redis/Kafka 的关键差异：

```go
consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),

    // orders 队列：默认配置
    httpsqs.WithConsumer("orders", orderHandler),

    // notifications 队列：使用独立客户端 + 更多重试
    httpsqs.WithConsumer("notifications", notifyHandler,
        mq.WithQueueClient(notifyClient),
        httpsqs.WithQueueMaxRetry(10),
    ),

    // logs 队列：再入队模式 + 自定义退避
    httpsqs.WithConsumer("logs", logHandler,
        httpsqs.WithQueueRetryMode(httpsqs.RetryModeRequeue),
        httpsqs.WithQueueBackoff(&retry.LinearDelay{Base: 2 * time.Second}),
    ),
)
```

### 队列级别选项

| 选项 | 说明 |
|------|------|
| `mq.WithQueueClient(client)`（内核 RegisterOption） | 队列级独立 HTTPSQS 客户端 |
| `WithQueueMaxRetry(n)` | 最大重试次数 |
| `WithQueueBackoff(b)` | 退避策略 |
| `WithQueueRetryMode(mode)` | 重试模式 |
| `WithQueueFailedHandler(fn)` | 失败处理回调 |

---

## 重试模式

### RetryModeSync（同步阻塞重试）

Handle 失败后在当前 goroutine 中立即重试，阻塞该队列的消费。

```go
consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),
    httpsqs.WithRetryMode(httpsqs.RetryModeSync),
    httpsqs.WithMaxRetry(3),
)
```

**适用场景**：消息重要性高，需要快速重试

### RetryModeRequeue（再入队重试）

Handle 失败后通过 HTTPSQS Put 将消息放回队列尾部，不阻塞当前消费者。使用 `AttemptTracker`（基于 SHA256 前 16 字符）跟踪重试次数。

```go
consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),
    httpsqs.WithRetryMode(httpsqs.RetryModeRequeue),
    httpsqs.WithMaxRetry(3),
)
```

**适用场景**：多消费者分布式处理、避免单点阻塞

### 对比

| 维度 | Sync | Requeue |
|------|------|---------|
| 阻塞 | 阻塞当前队列消费 | 不阻塞 |
| 顺序 | 严格顺序 | 可能乱序 |
| 分布式 | 单消费者 | 多消费者 |
| 复杂度 | 低 | 中（需要 AttemptTracker） |

---

## 生命周期管理

Consumer 实现 `app.IApp` + `app.HealthChecker`，推荐通过 `app.Manager` 统一管理：

```go
client := httpsqs.NewClient(&httpsqs.Config{Addr: "http://localhost:1218"})
consumer := httpsqs.NewConsumer(
    httpsqs.WithHTTPSQSClient(client),
    httpsqs.WithConsumer("orders", orderHandler),
)

mgr := app.NewManager()
mgr.Register(consumer)
mgr.MustRun(context.Background())
```

Manager 负责：
- 顺序启动所有服务
- 捕获 SIGINT/SIGTERM 信号
- 逆序关闭所有服务（含超时保护，失败处理器优雅关闭）
- 统一健康检查

---

## 指标

| 指标名 | 类型 | 说明 |
|--------|------|------|
| `httpsqs.consumer.messages{topic,group,outcome=success\|error}` | Int64Counter | 消费计数（成功/失败双态） |
| `httpsqs.consumer.retries` | Int64Counter | 重试次数 |
| `httpsqs.consumer.dead_letters` | Int64Counter | 死信消息数 |
