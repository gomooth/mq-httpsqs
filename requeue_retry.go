package httpsqs

import (
	"context"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/httpsqs"
	"github.com/gomooth/mq/attempt_tracker"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	mqretry "github.com/gomooth/mq/retry"
	"github.com/gomooth/mq/types"
)

// requeueRetryStrategy 再入队重试策略，内部委托给 mqretry.RequeueStrategy
type requeueRetryStrategy struct {
	inner   *mqretry.RequeueStrategy
	handler types.IHandler
}

func newRequeueRetryStrategy(
	handler types.IHandler,
	maxRetry int,
	backoff retry.BackoffStrategy,
	client httpsqs.IClient,
	queueName string,
	_ logutil.Logger,
	m *metrics.ConsumerMetrics,
) *requeueRetryStrategy {
	backoffFn := mqretry.BackoffDelayFunc(func(attempt uint) time.Duration {
		return backoff.Delay(attempt)
	})

	tracker := attempt_tracker.NewAttemptTracker()

	requeueFn := func(ctx context.Context, msg types.Message) error {
		_, pushErr := client.Put(ctx, queueName, string(msg.Data))
		return pushErr
	}

	return &requeueRetryStrategy{
		handler: handler,
		inner: mqretry.NewRequeueStrategy(mqretry.RequeueConfig{
			MaxRetry: maxRetry,
			Backoff:  backoffFn,
			Tracker:  tracker,
			Metrics:  m,
			Requeue:  requeueFn,
		}),
	}
}

// Metrics 暴露内核策略持有的消费者指标实例（per-registration 接线白盒断言用）。
func (s *requeueRetryStrategy) Metrics() *metrics.ConsumerMetrics {
	return s.inner.Metrics()
}

func (s *requeueRetryStrategy) SetFailedHandler(fn types.FailedHandlerFunc) {
	s.inner.SetFailedHandler(fn)
}

func (s *requeueRetryStrategy) SetDeadLetterHandler(h types.DeadLetterHandler) {
	s.inner.SetDeadLetterHandler(h)
}

func (s *requeueRetryStrategy) SetTimeout(d time.Duration) {
	s.inner.SetTimeout(d)
}

func (s *requeueRetryStrategy) OnMessage(ctx context.Context, queue string, data []byte) error {
	msg := types.NewHttpsqSMessage(queue, data, 0)
	// 透传内核判定：nil = 消费完成（成功、再入队成功或安置成功），
	// 非 nil = 未完成（上下文取消或安置失败），调用方据此决定消息去向
	return s.inner.OnMessage(ctx, msg, s.handler.Handle)
}

// Close 停止 AttemptTracker 的后台清理 goroutine
func (s *requeueRetryStrategy) Close() {
	s.inner.Close()
}
