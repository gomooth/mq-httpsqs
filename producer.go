package httpsqs

import (
	"context"
	"errors"
	"fmt"
	"time"

	httpsqsdirect "github.com/gomooth/httpsqs"

	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/framework/xcode"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/traceutil"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ProducerConfig httpsqs 生产者装配参数。
type ProducerConfig struct {
	Addr       string
	Password   string
	TimeoutSec int64
}

// errEmptyProducerAddr Addr 与注入客户端均缺失。
var errEmptyProducerAddr = errors.New("httpsqs producer addr not configured")

// ProducerOption 生产者选项。
type ProducerOption func(*producerConfig)

// producerConfig 生产者配置（未导出）。
type producerConfig struct {
	client httpsqsdirect.IClient
}

// WithProducerClient 注入现成客户端（测试与调用方自管形态；生产部署用 Addr 形态）。
func WithProducerClient(client httpsqsdirect.IClient) ProducerOption {
	return func(c *producerConfig) {
		c.client = client
	}
}

// NewProducer 创建 httpsqs 生产者（Produce→client.Put，trace 注入同 redis 语义）。
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) (types.IProducer, error) {
	pc := &producerConfig{}
	for _, opt := range opts {
		opt(pc)
	}
	if cfg.Addr == "" && pc.client == nil {
		return nil, errEmptyProducerAddr
	}
	if pc.client == nil {
		pc.client = httpsqsdirect.NewClient(&httpsqsdirect.Config{
			Addr:     cfg.Addr,
			Password: cfg.Password,
			Timeout:  time.Duration(cfg.TimeoutSec) * time.Second,
		})
	}
	return &producer{cfg: cfg, client: pc.client, m: metrics.NewProducerMetrics("httpsqs")}, nil
}

// producer 生产者实现（httpsqs 客户端无状态：Start/Shutdown 轻语义）。
type producer struct {
	cfg    ProducerConfig
	client httpsqsdirect.IClient
	m      *metrics.ProducerMetrics
}

var _ types.IProducer = (*producer)(nil)

func (p *producer) Start(ctx context.Context) error { return nil }

func (p *producer) Shutdown(ctx context.Context) error { return nil }

func (p *producer) Produce(ctx context.Context, queue string, message []byte, _ ...types.ProduceOption) error {
	return p.publish(ctx, queue, message)
}

func (p *producer) ProduceBatch(ctx context.Context, queue string, messages [][]byte, _ ...types.ProduceOption) error {
	for _, m := range messages {
		if err := p.publish(ctx, queue, m); err != nil {
			return err
		}
	}
	return nil
}

func (p *producer) publish(ctx context.Context, queue string, message []byte) error {
	if err := ctx.Err(); err != nil {
		return xerror.WrapWithXCode(err, xcode.ErrMQPublish)
	}

	tracer := telemetry.Tracer("mq.httpsqs.producer")
	ctx, span := tracer.Start(ctx, fmt.Sprintf("%s produce", queue),
		trace.WithAttributes(
			attribute.String("messaging.system", "httpsqs"),
			attribute.String("messaging.destination", queue),
		),
		trace.WithSpanKind(trace.SpanKindProducer),
	)
	defer span.End()

	// Inject trace context（与 redis producer 同语义：payload 追加字段，异构消费方须知）
	injectedMsg := traceutil.InjectTraceContext(ctx, string(message))

	if _, err := p.client.Put(ctx, queue, injectedMsg); err != nil {
		p.m.OnError(queue)
		return xerror.WrapWithXCode(err, xcode.ErrMQPublish)
	}
	p.m.OnProduce(queue, 1)
	return nil
}
