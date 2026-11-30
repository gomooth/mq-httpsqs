package httpsqs

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/httpsqs"

	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// fakeProducerClient 记录 Put 调用的假客户端（嵌入接口覆盖目标方法）。
type fakeProducerClient struct {
	httpsqs.IClient
	mu   sync.Mutex
	puts []putCall
	err  error // 非空时 Put 失败（错误路径测试注入）
}

type putCall struct {
	queue, data string
}

func (c *fakeProducerClient) Put(ctx context.Context, name, data string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return 0, c.err
	}
	c.puts = append(c.puts, putCall{queue: name, data: data})
	return int64(len(c.puts)), nil
}

// TestProducerProduce Produce→client.Put（trace 注入后 payload 含原消息）。
func TestProducerProduce(t *testing.T) {
	fc := &fakeProducerClient{}
	p, err := NewProducer(ProducerConfig{Addr: "127.0.0.1:1818"}, WithProducerClient(fc))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), "queue-x", []byte("hello")))

	fc.mu.Lock()
	defer fc.mu.Unlock()
	require.Len(t, fc.puts, 1)
	assert.Equal(t, "queue-x", fc.puts[0].queue)
	assert.Contains(t, fc.puts[0].data, "hello", "payload 应含原始消息（trace 注入追加字段）")

	_ = p.Shutdown(context.Background())
}

// TestProducerProduceBatch 批量逐条 Put。
func TestProducerProduceBatch(t *testing.T) {
	fc := &fakeProducerClient{}
	p, err := NewProducer(ProducerConfig{Addr: "127.0.0.1:1818"}, WithProducerClient(fc))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.ProduceBatch(context.Background(), "queue-y", [][]byte{[]byte("a"), []byte("b")}))

	fc.mu.Lock()
	defer fc.mu.Unlock()
	assert.Len(t, fc.puts, 2)

	_ = p.Shutdown(context.Background())
}

// TestProducerEmptyAddr 空参数报错（「未配置报错不静默」纪律）。
func TestProducerEmptyAddr(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	assert.Error(t, err)
}

// TestProduceOption 无副作用（保持接口形态）。
var _ = types.IProducer(nil)

// --- producer 指标 topic 维度（维度化契约）---

func newProducerReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })
	return reader
}

func topicSum(t *testing.T, rm metricdata.ResourceMetrics, name, topic string) int64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s 应为 Int64 Sum，实际 %T", name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value(attribute.Key("topic")); ok && v.AsString() == topic {
					return dp.Value
				}
			}
		}
	}
	t.Fatalf("未收集到 %s{topic=%s}", name, topic)
	return 0
}

func TestProducer_TopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	fc := &fakeProducerClient{}
	p, err := NewProducer(ProducerConfig{Addr: "127.0.0.1:1818"}, WithProducerClient(fc))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "httpsqs.producer.messages", "orders"); got != 1 {
		t.Errorf("orders 计数 = %d, want 1", got)
	}
	_ = p.Shutdown(context.Background())
}

func TestProducer_ErrorTopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	fc := &fakeProducerClient{err: errors.New("put failed")}
	p, err := NewProducer(ProducerConfig{Addr: "127.0.0.1:1818"}, WithProducerClient(fc))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.Error(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "httpsqs.producer.errors", "orders"); got != 1 {
		t.Errorf("orders 错误计数 = %d, want 1", got)
	}
	_ = p.Shutdown(context.Background())
}
