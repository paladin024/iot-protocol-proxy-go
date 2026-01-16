package sdk

import (
	"context"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/model"
)

// SinkAdapter 输出适配器接口
// SinkAdapter 将处理后的数据推送到外部系统
type SinkAdapter interface {
	// Adapter 嵌入基础适配器接口
	Adapter

	// Start 启动适配器
	Start(ctx context.Context) error

	// Stop 停止适配器
	Stop(ctx context.Context) error

	// Send 发送单条消息
	Send(ctx context.Context, message *model.TransformedMessage) error

	// SendBatch 批量发送消息
	SendBatch(ctx context.Context, messages []*model.TransformedMessage) error

	// GetConfig 获取适配器配置
	GetConfig() interface{}
}

// BaseSinkAdapter 基础输出适配器
type BaseSinkAdapter struct {
	id       string
	name     string
	sinkType model.SourceType
	protocol model.ProtocolType
	enabled  bool
	config   interface{}
	logger   Logger
	stats    *SinkStats
	mu       sync.RWMutex
}

// SinkStats 输出统计信息
type SinkStats struct {
	TotalSent     int64
	TotalFailed   int64
	LastSentTime  time.Time
	LastErrorTime time.Time
	LastError     string
}

// NewBaseSinkAdapter 创建基础输出适配器
func NewBaseSinkAdapter(id, name string, sinkType model.SourceType, protocol model.ProtocolType, config interface{}, logger Logger) *BaseSinkAdapter {
	return &BaseSinkAdapter{
		id:       id,
		name:     name,
		sinkType: sinkType,
		protocol: protocol,
		config:   config,
		enabled:  true,
		logger:   logger,
		stats:    &SinkStats{},
	}
}

// GetID 获取适配器ID
func (a *BaseSinkAdapter) GetID() string {
	return a.id
}

// GetName 获取适配器名称
func (a *BaseSinkAdapter) GetName() string {
	return a.name
}

// GetType 获取适配器类型
func (a *BaseSinkAdapter) GetType() string {
	return string(a.sinkType)
}

// GetProtocol 获取协议类型
func (a *BaseSinkAdapter) GetProtocol() string {
	return string(a.protocol)
}

// IsEnabled 是否启用
func (a *BaseSinkAdapter) IsEnabled() bool {
	return a.enabled
}

// SetEnabled 设置启用状态
func (a *BaseSinkAdapter) SetEnabled(enabled bool) {
	a.enabled = enabled
}

// GetConfig 获取配置
func (a *BaseSinkAdapter) GetConfig() interface{} {
	return a.config
}

// RecordSuccess 记录发送成功
func (a *BaseSinkAdapter) RecordSuccess() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stats.TotalSent++
	a.stats.LastSentTime = time.Now()
}

// RecordFailure 记录发送失败
func (a *BaseSinkAdapter) RecordFailure(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stats.TotalFailed++
	a.stats.LastErrorTime = time.Now()
	if err != nil {
		a.stats.LastError = err.Error()
	}
}

// GetStats 获取统计信息
func (a *BaseSinkAdapter) GetStats() *SinkStats {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.stats
}

// HealthCheck 健康检查（默认实现）
func (a *BaseSinkAdapter) HealthCheck() bool {
	return a.enabled
}

// Start 启动适配器（默认实现）
func (a *BaseSinkAdapter) Start(ctx context.Context) error {
	return nil
}

// Stop 停止适配器（默认实现）
func (a *BaseSinkAdapter) Stop(ctx context.Context) error {
	return nil
}

// Send 发送单条消息（默认实现，需子类覆盖）
func (a *BaseSinkAdapter) Send(ctx context.Context, message *model.TransformedMessage) error {
	return nil
}

// SendBatch 批量发送消息（默认实现，需子类覆盖）
func (a *BaseSinkAdapter) SendBatch(ctx context.Context, messages []*model.TransformedMessage) error {
	return nil
}

// GetLogger 获取日志器
func (a *BaseSinkAdapter) GetLogger() Logger {
	return a.logger
}

// SinkStatus 输出状态
type SinkStatus struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Type          string    `json:"type"`
	Protocol      string    `json:"protocol"`
	Running       bool      `json:"running"`
	Healthy       bool      `json:"healthy"`
	TotalSent     int64     `json:"totalSent"`
	TotalFailed   int64     `json:"totalFailed"`
	LastSentTime  time.Time `json:"lastSentTime,omitempty"`
	LastErrorTime time.Time `json:"lastErrorTime,omitempty"`
	LastError     string    `json:"lastError,omitempty"`
}

// GetStatus 获取状态（辅助方法）
func GetSinkStatus(sink SinkAdapter) SinkStatus {
	stats := &SinkStats{}
	if base, ok := sink.(*BaseSinkAdapter); ok {
		stats = base.GetStats()
	}

	return SinkStatus{
		ID:            sink.GetID(),
		Name:          sink.GetName(),
		Type:          sink.GetType(),
		Protocol:      sink.GetProtocol(),
		Running:       sink.IsEnabled(),
		Healthy:       sink.HealthCheck(),
		TotalSent:     stats.TotalSent,
		TotalFailed:   stats.TotalFailed,
		LastSentTime:  stats.LastSentTime,
		LastErrorTime: stats.LastErrorTime,
		LastError:     stats.LastError,
	}
}
