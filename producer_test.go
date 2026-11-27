package httpsqs

import (
	"context"
	"sync"
	"testing"

	"github.com/gomooth/httpsqs"

	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeProducerClient 记录 Put 调用的假客户端（嵌入接口覆盖目标方法）。
type fakeProducerClient struct {
	httpsqs.IClient
	mu   sync.Mutex
	puts []putCall
}

type putCall struct {
	queue, data string
}

func (c *fakeProducerClient) Put(ctx context.Context, name, data string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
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
