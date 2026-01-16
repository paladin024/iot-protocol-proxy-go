package sdk

import (
	"go.uber.org/zap"
)

// Adapter 基础适配器接口
type Adapter interface {
	// GetID 获取适配器ID
	GetID() string

	// GetName 获取适配器名称
	GetName() string

	// GetType 获取适配器类型
	GetType() string

	// GetProtocol 获取协议类型
	GetProtocol() string

	// IsEnabled 是否启用
	IsEnabled() bool

	// SetEnabled 设置启用状态
	SetEnabled(bool)

	// HealthCheck 健康检查
	HealthCheck() bool

	// GetConfig 获取配置
	GetConfig() interface{}
}

// Logger 日志接口
type Logger interface {
	Debug(msg string, fields ...zap.Field)
	Info(msg string, fields ...zap.Field)
	Warn(msg string, fields ...zap.Field)
	Error(msg string, fields ...zap.Field)
	With(fields ...zap.Field) Logger
}

// ZapLogger zap logger 实现
type ZapLogger struct {
	logger *zap.Logger
}

// NewZapLogger 创建 zap logger
func NewZapLogger(logger *zap.Logger) Logger {
	return &ZapLogger{logger: logger}
}

// Debug 记录 Debug 日志
func (l *ZapLogger) Debug(msg string, fields ...zap.Field) {
	l.logger.Debug(msg, fields...)
}

// Info 记录 Info 日志
func (l *ZapLogger) Info(msg string, fields ...zap.Field) {
	l.logger.Info(msg, fields...)
}

// Warn 记录 Warn 日志
func (l *ZapLogger) Warn(msg string, fields ...zap.Field) {
	l.logger.Warn(msg, fields...)
}

// Error 记录 Error 日志
func (l *ZapLogger) Error(msg string, fields ...zap.Field) {
	l.logger.Error(msg, fields...)
}

// With 创建带有预设字段的 logger
func (l *ZapLogger) With(fields ...zap.Field) Logger {
	return &ZapLogger{logger: l.logger.With(fields...)}
}

// NoOpLogger 空日志实现（用于测试）
type NoOpLogger struct{}

// NewNoOpLogger 创建空日志器
func NewNoOpLogger() Logger {
	return &NoOpLogger{}
}

// Debug 记录 Debug 日志
func (l *NoOpLogger) Debug(msg string, fields ...zap.Field) {}

// Info 记录 Info 日志
func (l *NoOpLogger) Info(msg string, fields ...zap.Field) {}

// Warn 记录 Warn 日志
func (l *NoOpLogger) Warn(msg string, fields ...zap.Field) {}

// Error 记录 Error 日志
func (l *NoOpLogger) Error(msg string, fields ...zap.Field) {}

// With 创建带有预设字段的 logger
func (l *NoOpLogger) With(fields ...zap.Field) Logger {
	return l
}
