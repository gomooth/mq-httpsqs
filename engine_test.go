package httpsqs

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewEngine 空 Addr 返回 error（模板「未配置报错不静默」纪律）。
func TestNewEngine(t *testing.T) {
	_, err := NewEngine(EngineConfig{})
	assert.Error(t, err, "空 Addr 应返回 error")
}

// TestNewEngineValid Addr 就位时返回可用 IConsumeServer（懒连接构造，
// Count 契约验证；消费链路由既有引擎测试的注入 client 形态覆盖）。
func TestNewEngineValid(t *testing.T) {
	svr, err := NewEngine(EngineConfig{Addr: "127.0.0.1:1818", TimeoutSec: 3})
	require.NoError(t, err)
	require.NotNil(t, svr)

	assert.Equal(t, uint(0), svr.Count())
}
