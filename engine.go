package httpsqs

import (
	"errors"
	"time"

	httpsqsdirect "github.com/gomooth/httpsqs"

	"github.com/gomooth/mq"
)

// EngineConfig httpsqs 消费引擎的装配参数（模板 engines.go wiring 用，
// 将模板侧构造逻辑内聚为驱动自带的静态构造面）。
type EngineConfig struct {
	Addr          string
	Password      string
	TimeoutSec    int64
	FailedHandler mq.FailedHandlerFunc // nil 合法：不接失败回调
}

// errEmptyEngineAddr EngineConfig.Addr 为空（模板「未配置报错不静默」纪律）。
var errEmptyEngineAddr = errors.New("httpsqs engine addr not configured")

// NewEngine 按 EngineConfig 构造消费引擎（自建协议客户端，懒连接；
// 空 Addr 返回 error，不静默）。
func NewEngine(cfg EngineConfig) (mq.IConsumeServer, error) {
	if cfg.Addr == "" {
		return nil, errEmptyEngineAddr
	}

	client := httpsqsdirect.NewClient(&httpsqsdirect.Config{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		Timeout:  time.Duration(cfg.TimeoutSec) * time.Second,
	})

	opts := []ConsumerOption{WithHTTPSQSClient(client)}
	if cfg.FailedHandler != nil {
		opts = append(opts, WithFailedHandler(cfg.FailedHandler))
	}

	return NewConsumer(opts...), nil
}
