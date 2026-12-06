package httpsqs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/httpsqs"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ==================== mock client ====================

// mockGetClient 支持顺序返回多条消息的 mock 客户端
type mockGetClient struct {
	results  []mockGetResult
	index    atomic.Int64
	infinite *mockGetResult // 非空时 results 耗尽后持续返回该结果（持续供给）
}

type mockGetResult struct {
	data string
	pos  int64
	err  error
}

func (m *mockGetClient) Get(_ context.Context, _ string) (string, int64, error) {
	idx := int(m.index.Add(1)) - 1
	if idx >= len(m.results) {
		if m.infinite != nil {
			return m.infinite.data, m.infinite.pos, nil
		}
		return "", -1, nil // 队列为空
	}
	r := m.results[idx]
	return r.data, r.pos, r.err
}

func (m *mockGetClient) Put(_ context.Context, _ string, _ string) (int64, error) {
	return 1, nil
}

func (m *mockGetClient) Status(_ context.Context, _ string) (*httpsqs.Status, error) {
	return nil, nil
}

func (m *mockGetClient) View(_ context.Context, _ string, _ int64) (string, error) {
	return "", nil
}

func (m *mockGetClient) Reset(_ context.Context, _ string) error { return nil }

func (m *mockGetClient) SetMaxQueue(_ context.Context, _ string, _ int) error {
	return nil
}

func (m *mockGetClient) SetSyncTime(_ context.Context, _ string, _ time.Duration) error {
	return nil
}

// ==================== tests ====================

func TestNewConsumer(t *testing.T) {
	client := &mockGetClient{}
	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("test-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	)
	assert.NotNil(t, consumer)
	assert.Equal(t, uint(1), consumer.Count())
}

// TestRegisterInvalidArgsReturnsError 注册参数非法（空队列名/nil handler）
// 应显式返回 error，而非仅记日志静默丢弃（对齐 IConsumeServer 契约与
// kafka/redis 引擎先例：静默丢弃会让队列零消费者、消费静默停摆）。
func TestRegisterInvalidArgsReturnsError(t *testing.T) {
	client := &mockGetClient{}
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	t.Run("empty queue", func(t *testing.T) {
		consumer := NewConsumer(WithHTTPSQSClient(client))
		err := consumer.Register("", handler)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "queue")
		assert.Equal(t, uint(0), consumer.Count())
	})

	t.Run("nil handler", func(t *testing.T) {
		consumer := NewConsumer(WithHTTPSQSClient(client))
		err := consumer.Register("q1", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "handler")
		assert.Equal(t, uint(0), consumer.Count())
	})
}

// TestShutdownWaitsLoopThenFailedWithTimeout 停机权威序守护：
// Cancel → 消费循环退净（WG.Wait）→ failedWrapper/queueWrappers 带超时排空
// → strategy Close。现行序的 failedWrapper 等待先于循环退出——停机窗口内
// 调度的末批失败回调无人等待（漏安置），且等待无 ctx 无超时（回调卡死时
// 停机无限挂起）。
func TestShutdownWaitsLoopThenFailedWithTimeout(t *testing.T) {
	t.Run("failed callback drained before Shutdown returns", func(t *testing.T) {
		client := &mockGetClient{results: []mockGetResult{
			{data: "msg1", pos: 1},
		}}

		handlerEntered := make(chan struct{})
		releaseHandler := make(chan struct{})
		releaseFailed := make(chan struct{})
		failedDone := make(chan time.Time, 1)

		consumer := NewConsumer(
			WithHTTPSQSClient(client),
			WithConsumer("shutdown-order", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				close(handlerEntered)
				<-releaseHandler
				return nil
			})),
			WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				<-releaseFailed
				failedDone <- time.Now()
			}),
			WithEmptyQueueSleep(50*time.Millisecond),
		)
		eng := consumer.(*consumerEngine)

		require.NoError(t, consumer.Start(context.Background()))
		<-handlerEntered

		shutdownReturned := make(chan time.Time, 1)
		go func() {
			_ = consumer.Shutdown(context.Background())
			shutdownReturned <- time.Now()
		}()

		// 停机窗口内（消费循环未退净）调度末批失败回调。内核策略路径有停机
		// 中断闸（ctx 取消后不安置），真实调度走不到这里，故经 wrapper 直投
		// 模拟，守护引擎侧排空契约：现行序的 wrapper 等待先于循环退出，此时
		// 早已空返回、无人再等这批回调
		time.Sleep(200 * time.Millisecond)
		eng.failedWrapper.Handle(context.Background(),
			types.NewHttpsqSMessage("shutdown-order", []byte("msg1"), 1), errors.New("fail"))
		close(releaseHandler)

		// 给现行序留足「不等回调直接返回」的时间窗；权威序此时停在排空等待上
		time.Sleep(500 * time.Millisecond)
		close(releaseFailed)
		failedDoneAt := <-failedDone

		select {
		case shutdownReturnedAt := <-shutdownReturned:
			// 断言：停机窗口内调度的失败回调应先于 Shutdown 返回排空（漏末批即失败）
			assert.True(t, failedDoneAt.Before(shutdownReturnedAt),
				"停机应先等停机窗口内调度的失败回调排空再返回：回调完成 %v，Shutdown 返回 %v",
				failedDoneAt, shutdownReturnedAt)
		case <-time.After(5 * time.Second):
			t.Fatal("Shutdown 未在超时内返回")
		}
	})

	t.Run("bounded wait when failed callback hangs", func(t *testing.T) {
		client := &mockGetClient{results: []mockGetResult{
			{data: "msg1", pos: 1},
		}}

		failedStarted := make(chan struct{})
		block := make(chan struct{}) // 永不关闭：模拟回调卡死

		consumer := NewConsumer(
			WithHTTPSQSClient(client),
			WithConsumer("shutdown-hang", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				return errors.New("fail")
			})),
			WithMaxRetry(0),
			WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				close(failedStarted)
				<-block
			}),
			WithEmptyQueueSleep(50*time.Millisecond),
		)

		require.NoError(t, consumer.Start(context.Background()))
		select {
		case <-failedStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待失败回调调度")
		}

		// 回调在途且卡死：Shutdown 应受 ctx 超时保护返回，而非无界等待
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- consumer.Shutdown(shutdownCtx)
		}()
		select {
		case <-done:
			// 有界返回，停机不挂死
		case <-time.After(3 * time.Second):
			t.Fatal("failedHandler 卡死时 Shutdown 无界挂起（failedWrapper 等待无 ctx 无超时）")
		}
	})
}

// TestShutdownWaitsLoopThenQueueFailedWithTimeout 停机权威序的队列级守护：
// 全局 wrapper 路径已由 TestShutdownWaitsLoopThenFailedWithTimeout 守护，
// 本用例对齐其形态但注入点走队列级 wrapper 路径（WithQueueFailedHandler →
// createRegistration 独立 wrapper → Shutdown 同序排空 queueWrappers）——
// 两条路径结构同型但互不相干，队列级路径此前无直接测试，回归不可察觉。
func TestShutdownWaitsLoopThenQueueFailedWithTimeout(t *testing.T) {
	t.Run("queue-level failed callback drained before Shutdown returns", func(t *testing.T) {
		client := &mockGetClient{results: []mockGetResult{
			{data: "msg1", pos: 1},
		}}

		handlerEntered := make(chan struct{})
		releaseHandler := make(chan struct{})
		releaseFailed := make(chan struct{})
		failedDone := make(chan time.Time, 1)

		consumer := NewConsumer(
			WithHTTPSQSClient(client),
			WithConsumer("shutdown-order-q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				close(handlerEntered)
				<-releaseHandler
				return nil
			}), types.WithQueueFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				<-releaseFailed
				failedDone <- time.Now()
			})),
			WithEmptyQueueSleep(50*time.Millisecond),
		)
		eng := consumer.(*consumerEngine)
		require.Len(t, eng.queueWrappers, 1, "队列级 FailedFn 应创建独立 wrapper")

		require.NoError(t, consumer.Start(context.Background()))
		<-handlerEntered

		shutdownReturned := make(chan time.Time, 1)
		go func() {
			_ = consumer.Shutdown(context.Background())
			shutdownReturned <- time.Now()
		}()

		// 停机窗口内（消费循环未退净）经队列级 wrapper 生产调度入口直投末批
		// 失败回调。内核策略路径有停机中断闸（ctx 取消后不安置），真实调度走
		// 不到这里，故经 wrapper 直投模拟，守护引擎侧队列级排空契约：若停机
		// 序漏等 queueWrappers，这批回调无人等待（漏安置）
		time.Sleep(200 * time.Millisecond)
		eng.queueWrappers[0].Handle(context.Background(),
			types.NewHttpsqSMessage("shutdown-order-q", []byte("msg1"), 1), errors.New("fail"))
		close(releaseHandler)

		// 给「不等队列级回调直接返回」的错误序留足时间窗；权威序此时停在
		// queueWrappers 排空等待上
		time.Sleep(500 * time.Millisecond)
		close(releaseFailed)
		failedDoneAt := <-failedDone

		select {
		case shutdownReturnedAt := <-shutdownReturned:
			// 断言：停机窗口内调度的队列级失败回调应先于 Shutdown 返回排空（漏末批即失败）
			assert.True(t, failedDoneAt.Before(shutdownReturnedAt),
				"停机应先等停机窗口内调度的队列级失败回调排空再返回：回调完成 %v，Shutdown 返回 %v",
				failedDoneAt, shutdownReturnedAt)
		case <-time.After(5 * time.Second):
			t.Fatal("Shutdown 未在超时内返回")
		}
	})

	t.Run("bounded wait when queue-level failed callback hangs", func(t *testing.T) {
		client := &mockGetClient{results: []mockGetResult{
			{data: "msg1", pos: 1},
		}}

		failedStarted := make(chan struct{})
		block := make(chan struct{}) // 永不关闭：模拟队列级回调卡死

		consumer := NewConsumer(
			WithHTTPSQSClient(client),
			WithConsumer("shutdown-hang-q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				return errors.New("fail")
			}), types.WithQueueFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				close(failedStarted)
				<-block
			})),
			WithMaxRetry(0),
			WithEmptyQueueSleep(50*time.Millisecond),
		)

		require.NoError(t, consumer.Start(context.Background()))
		// 走真实生产路径：消费期重试耗尽 → 队列级闭包路由到独立 wrapper 调度
		// （顺带验证 createRegistration 的队列级接线确实接到该 wrapper）
		select {
		case <-failedStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待队列级失败回调调度")
		}

		// 队列级回调在途且卡死：Shutdown 应受 ctx 超时保护返回，而非无界等待
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- consumer.Shutdown(shutdownCtx)
		}()
		select {
		case <-done:
			// 有界返回，停机不挂死
		case <-time.After(3 * time.Second):
			t.Fatal("队列级 failedHandler 卡死时 Shutdown 无界挂起（queueWrappers 等待无 ctx 无超时）")
		}
	})
}

func TestConsumer_StartShutdown(t *testing.T) {
	client := &mockGetClient{
		results: []mockGetResult{
			{data: "msg1", pos: 1},
			{data: "msg2", pos: 2},
			{data: "msg3", pos: 3},
		},
	}

	var consumed atomic.Int32

	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("test-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			consumed.Add(1)
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// 等待消费
	start := time.Now()
	for consumed.Load() < 3 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout waiting for consumption, consumed: %d", consumed.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = consumer.Shutdown(shutdownCtx)
	assert.NoError(t, err)
}

func TestConsumer_NoClient(t *testing.T) {
	consumer := NewConsumer(
		WithConsumer("test-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	)
	err := consumer.Start(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "httpsqs client is required")
}

func TestConsumer_NoRegistrations(t *testing.T) {
	client := &mockGetClient{}
	consumer := NewConsumer(WithHTTPSQSClient(client))
	err := consumer.Start(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no consumers registered")
}

func TestConsumer_DoubleStart(t *testing.T) {
	client := &mockGetClient{}
	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	err := consumer.Start(context.Background())
	require.NoError(t, err)

	err = consumer.Start(context.Background())
	assert.NoError(t, err) // 已运行时重复 Start 返回 nil

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
}

func TestConsumer_HealthCheck(t *testing.T) {
	client := &mockGetClient{}
	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	// 未启动时不健康
	err := consumer.HealthCheck(context.Background())
	assert.Error(t, err)

	_ = consumer.Start(context.Background())

	// 启动后健康
	err = consumer.HealthCheck(context.Background())
	assert.NoError(t, err)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)

	// 关闭后不健康
	err = consumer.HealthCheck(context.Background())
	assert.Error(t, err)
}

func TestConsumer_SyncRetry(t *testing.T) {
	client := &mockGetClient{
		results: []mockGetResult{
			{data: "msg1", pos: 1},
		},
	}

	var handleAttempts atomic.Int32

	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("retry-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := handleAttempts.Add(1)
			if n < 3 {
				return errors.New("fail")
			}
			return nil
		})),
		WithMaxRetry(5),
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithRetryMode(RetryModeSync),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	start := time.Now()
	for handleAttempts.Load() < 3 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout, attempts: %d", handleAttempts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)

	assert.GreaterOrEqual(t, handleAttempts.Load(), int32(3))
}

func TestConsumer_FailedHandler(t *testing.T) {
	client := &mockGetClient{
		results: []mockGetResult{
			{data: "msg1", pos: 1},
		},
	}

	var failedCalled atomic.Int32

	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("fail-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		})),
		WithMaxRetry(1),
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
			failedCalled.Add(1)
		}),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	start := time.Now()
	for failedCalled.Load() < 1 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout, failedCalled: %d", failedCalled.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
}

func TestConsumer_MultipleQueues(t *testing.T) {
	client := &mockGetClient{
		results: []mockGetResult{
			{data: "msg-q1", pos: 1},
			{data: "msg-q2", pos: 1},
		},
	}

	var q1Consumed, q2Consumed atomic.Int32

	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("queue1", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			q1Consumed.Add(1)
			return nil
		})),
		WithConsumer("queue2", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			q2Consumed.Add(1)
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	assert.Equal(t, uint(2), consumer.Count())

	// 等待消费
	start := time.Now()
	for q1Consumed.Load()+q2Consumed.Load() < 2 {
		if time.Since(start) > 3*time.Second {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
}

func TestConsumer_QueueLevelOverride(t *testing.T) {
	client := &mockGetClient{}

	var q2FailedCalled atomic.Int32

	consumer := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("q1", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithConsumer("q2", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		}), types.WithQueueFailedHandler(func(ctx context.Context, msg types.Message, err error) {
			q2FailedCalled.Add(1)
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	assert.Equal(t, uint(2), consumer.Count())
	// Queue-level override 应该不影响全局配置
	assert.Equal(t, int32(0), q2FailedCalled.Load())
}

func TestConsumer_ShutdownIdempotent(t *testing.T) {
	client := &mockGetClient{}
	consumer := NewConsumer(WithHTTPSQSClient(client))

	assert.NotPanics(t, func() {
		_ = consumer.Shutdown(context.Background())
		_ = consumer.Shutdown(context.Background())
	})
}

func TestConsumer_EngineMetricsUnset(t *testing.T) {
	client := &mockGetClient{}
	eng := NewConsumer(
		WithHTTPSQSClient(client),
		WithConsumer("q-engine-metrics", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	).(*consumerEngine)

	// 引擎级不再挂接 ConsumerMetrics（指标实例已下沉到 per-registration；httpsqs 生产者自持 ProducerMetrics，不经 Base）
	assert.Nil(t, eng.Metrics)
}

func TestConsumer_PerRegistrationMetrics(t *testing.T) {
	client := &mockGetClient{}
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	t.Run("sync mode", func(t *testing.T) {
		eng := NewConsumer(
			WithHTTPSQSClient(client),
			WithConsumer("q-sync-1", handler),
			WithConsumer("q-sync-2", handler),
		).(*consumerEngine)
		require.Len(t, eng.registrations, 2)

		first := registrationMetrics(t, eng.registrations[0].strategy)
		second := registrationMetrics(t, eng.registrations[1].strategy)
		assert.NotSame(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
	})

	t.Run("requeue mode", func(t *testing.T) {
		eng := NewConsumer(
			WithHTTPSQSClient(client),
			WithRetryMode(RetryModeRequeue),
			WithConsumer("q-requeue-1", handler),
			WithConsumer("q-requeue-2", handler),
		).(*consumerEngine)
		require.Len(t, eng.registrations, 2)

		first := registrationMetrics(t, eng.registrations[0].strategy)
		second := registrationMetrics(t, eng.registrations[1].strategy)
		assert.NotSame(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
	})
}

// registrationMetrics 经策略导出访问器取注册持有的 ConsumerMetrics 实例
// （per-registration 接线的核心断言——实例同一性）。
func registrationMetrics(t *testing.T, s retryStrategy) *metrics.ConsumerMetrics {
	t.Helper()

	m := s.Metrics()
	require.NotNil(t, m, "策略应持有非 nil 的 ConsumerMetrics 实例")
	return m
}

func TestConsumerHandlerPanicLoopRecovers(t *testing.T) {
	var calls atomic.Int32
	client := &mockGetClient{results: []mockGetResult{
		{data: "msg1", pos: 1},
		{data: "msg2", pos: 2},
	}}

	consumer := NewConsumer(WithHTTPSQSClient(client),
		WithConsumer("panic-queue", types.FuncHandler(func(context.Context, types.Message) error {
			if calls.Add(1) == 1 {
				panic("handler panic")
			}
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// 首条消息触发 handler panic：消息级 recover 落日志后上抛，消费循环应经
	// 自愈重启恢复并拉取次条（不再静默停摆）
	start := time.Now()
	for calls.Load() < 2 {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("timeout waiting for loop recovery, calls: %d", calls.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = consumer.Shutdown(shutdownCtx)
	assert.NoError(t, err)
}

// TestConsumerHandlerPanicLoopShutdownConcurrent 持续 panic 循环 + 停机：
// 每次拉取都有消息、handler 恒 panic（消息级 recover 上抛、循环级自愈
// 重启），随即 Shutdown（cancel-then-Wait）。全生命期计账下干净有界退出。
func TestConsumerHandlerPanicLoopShutdownConcurrent(t *testing.T) {
	var calls atomic.Int32
	client := &mockGetClient{infinite: &mockGetResult{data: "msg", pos: 1}}

	consumer := NewConsumer(WithHTTPSQSClient(client),
		WithConsumer("panic-loop-queue", types.FuncHandler(func(context.Context, types.Message) error {
			calls.Add(1)
			panic("handler panic")
		})),
		WithEmptyQueueSleep(10*time.Millisecond),
		WithMaxRetry(0),
	)

	require.NoError(t, consumer.Start(context.Background()))
	require.Eventually(t, func() bool { return calls.Load() >= 3 }, 5*time.Second, 20*time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	n := calls.Load()
	time.Sleep(200 * time.Millisecond)
	assert.LessOrEqual(t, calls.Load(), n+1, "停机后 handler 调用应有界（≤1）")
}
