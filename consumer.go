package httpsqs

import (
	"time"

	"github.com/gomooth/mq/types"
)

// NewConsumer 创建消费者服务实例
func NewConsumer(opts ...ConsumerOption) types.IConsumeServer {
	cfg := consumerConfig{
		maxRetry:        3,
		emptyQueueSleep: time.Second,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newConsumerEngine(&cfg)
}
