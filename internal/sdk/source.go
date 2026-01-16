package sdk

import (
	"context"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/model"
	"go.uber.org/zap"
)

// SourceAdapter 数据源适配器接口
// SourceAdapter 从外部系统拉取或接收数据
type SourceAdapter interface {
	// Adapter 嵌入基础适配器接口
	Adapter

	// Start 启动适配器，开始接收数据
	Start(ctx context.Context) error

	// Stop 停止适配器
	Stop(ctx context.Context) error

	// Receive 接收消息通道
	// 返回一个只读通道，用于接收解析后的消息
	Receive() <-chan *model.ParsedMessage

	// GetConfig 获取适配器配置
	GetConfig() interface{}
}

// BaseSourceAdapter 基础数据源适配器
type BaseSourceAdapter struct {
	id         string
	name       string
	sourceType model.SourceType
	protocol   model.ProtocolType
	enabled    bool
	config     interface{}
	msgChan    chan *model.ParsedMessage
	logger     Logger
}

// NewBaseSourceAdapter 创建基础数据源适配器
func NewBaseSourceAdapter(id, name string, sourceType model.SourceType, protocol model.ProtocolType, config interface{}, bufferSize int, logger Logger) *BaseSourceAdapter {
	return &BaseSourceAdapter{
		id:         id,
		name:       name,
		sourceType: sourceType,
		protocol:   protocol,
		config:     config,
		enabled:    true,
		msgChan:    make(chan *model.ParsedMessage, bufferSize),
		logger:     logger,
	}
}

// GetID 获取适配器ID
func (a *BaseSourceAdapter) GetID() string {
	return a.id
}

// GetName 获取适配器名称
func (a *BaseSourceAdapter) GetName() string {
	return a.name
}

// GetType 获取适配器类型
func (a *BaseSourceAdapter) GetType() string {
	return string(a.sourceType)
}

// GetProtocol 获取协议类型
func (a *BaseSourceAdapter) GetProtocol() string {
	return string(a.protocol)
}

// IsEnabled 是否启用
func (a *BaseSourceAdapter) IsEnabled() bool {
	return a.enabled
}

// SetEnabled 设置启用状态
func (a *BaseSourceAdapter) SetEnabled(enabled bool) {
	a.enabled = enabled
}

// GetConfig 获取配置
func (a *BaseSourceAdapter) GetConfig() interface{} {
	return a.config
}

// Receive 接收消息通道
func (a *BaseSourceAdapter) Receive() <-chan *model.ParsedMessage {
	return a.msgChan
}

// SendMessage 发送消息到通道
func (a *BaseSourceAdapter) SendMessage(msg *model.ParsedMessage) bool {
	select {
	case a.msgChan <- msg:
		return true
	default:
		// 通道满了，丢弃消息
		if a.logger != nil {
			a.logger.Warn("Source adapter message channel full, dropping message",
				zap.Any("source_id", a.id))
		}
		return false
	}
}

// HealthCheck 健康检查（默认实现）
func (a *BaseSourceAdapter) HealthCheck() bool {
	return a.enabled
}

// GetLogger 获取日志器
func (a *BaseSourceAdapter) GetLogger() Logger {
	return a.logger
}

// SourceStatus 数据源状态
type SourceStatus struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Type         string    `json:"type"`
	Protocol     string    `json:"protocol"`
	Running      bool      `json:"running"`
	Healthy      bool      `json:"healthy"`
	StartTime    time.Time `json:"startTime,omitempty"`
	MessageCount int64     `json:"messageCount"`
	ErrorCount   int64     `json:"errorCount"`
	LastError    string    `json:"lastError,omitempty"`
}

// GetStatus 获取状态（辅助方法）
func GetStatus(source SourceAdapter) SourceStatus {
	status := SourceStatus{
		ID:       source.GetID(),
		Name:     source.GetName(),
		Type:     source.GetType(),
		Protocol: source.GetProtocol(),
		Running:  source.IsEnabled(),
		Healthy:  source.HealthCheck(),
	}

	// 子类可以扩展更多状态信息
	return status
}
