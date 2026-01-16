package sdk

import (
	"github.com/paladin/iot-protocol-proxy/internal/config"
)

// SourceFactory 数据源适配器工厂函数
type SourceFactory func(cfg config.SourceConfig, logger Logger) (SourceAdapter, error)

// SinkFactory 输出适配器工厂函数
type SinkFactory func(cfg config.SinkConfig, logger Logger) (SinkAdapter, error)
