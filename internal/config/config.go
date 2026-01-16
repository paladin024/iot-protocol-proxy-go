package config

import (
	"io"
	"time"
)

// Config 主配置结构
type Config struct {
	Version    string            `yaml:"version" validate:"required"`
	Server     ServerConfig      `yaml:"server"`
	Logging    LoggingConfig     `yaml:"logging"`
	Sources    []SourceConfig    `yaml:"sources"`
	Sinks      []SinkConfig      `yaml:"sinks"`
	Routes     []RouteConfig     `yaml:"routes"`
	Transforms []TransformConfig `yaml:"transforms,omitempty"`
	Crypto     []CryptoConfig    `yaml:"crypto,omitempty"`
	Plugins    PluginsConfig     `yaml:"plugins,omitempty"`
	Monitoring MonitoringConfig  `yaml:"monitoring,omitempty"`
	Retry      RetryConfig       `yaml:"retry,omitempty"`
	Disk       DiskConfig        `yaml:"disk,omitempty"`
}

// ServerConfig 服务器配置
type ServerConfig struct {
	Host          string `yaml:"host"`
	Port          int    `yaml:"port"`
	EnableMetrics bool   `yaml:"enableMetrics"`
	EnablePprof   bool   `yaml:"enablePprof"`
}

// LoggingConfig 日志配置
type LoggingConfig struct {
	Level  string        `yaml:"level"`
	Format string        `yaml:"format"`
	File   LogFileConfig `yaml:"file"`
}

// LogFileConfig 日志文件配置
type LogFileConfig struct {
	Enabled    bool   `yaml:"enabled"`
	Path       string `yaml:"path"`
	MaxSize    int    `yaml:"maxSize"`
	MaxBackups int    `yaml:"maxBackups"`
	MaxAge     int    `yaml:"maxAge"`
	Compress   bool   `yaml:"compress"`
}

// SourceConfig 数据源配置
type SourceConfig struct {
	ID         string                 `yaml:"id" validate:"required"`
	Name       string                 `yaml:"name"`
	Type       string                 `yaml:"type" validate:"required"`
	Enabled    bool                   `yaml:"enabled"`
	Connection map[string]interface{} `yaml:"connection"`
	Config     map[string]interface{} `yaml:"config,omitempty"`
	TLS        *TLSConfig             `yaml:"tls,omitempty"`
}

// SinkConfig 输出配置
type SinkConfig struct {
	ID         string                 `yaml:"id" validate:"required"`
	Name       string                 `yaml:"name"`
	Type       string                 `yaml:"type" validate:"required"`
	Enabled    bool                   `yaml:"enabled"`
	Connection map[string]interface{} `yaml:"connection"`
	Config     map[string]interface{} `yaml:"config,omitempty"`
	TLS        *TLSConfig             `yaml:"tls,omitempty"`
}

// RouteConfig 路由配置
type RouteConfig struct {
	ID          string          `yaml:"id" validate:"required"`
	Name        string          `yaml:"name"`
	From        string          `yaml:"from" validate:"required"`
	To          []string        `yaml:"to" validate:"required,min=1"`
	Enabled     bool            `yaml:"enabled"`
	Transform   []TransformRule `yaml:"transform,omitempty"`
	TopicFilter string          `yaml:"topicFilter,omitempty"`
	Filter      *FilterConfig   `yaml:"filter,omitempty"`
	Encrypt     *CryptoRef      `yaml:"encrypt,omitempty"`
	Condition   string          `yaml:"condition,omitempty"`
}

// TransformConfig 转换配置（全局定义）
type TransformConfig struct {
	ID     string                 `yaml:"id" validate:"required"`
	Name   string                 `yaml:"name"`
	Type   string                 `yaml:"type" validate:"required"`
	Config map[string]interface{} `yaml:"config"`
}

// TransformRule 转换规则
type TransformRule struct {
	Type   string                 `yaml:"type" validate:"required"`
	Config map[string]interface{} `yaml:"config,omitempty"`
}

// FilterConfig 过滤器配置
type FilterConfig struct {
	Type   string                 `yaml:"type" validate:"required"`
	Config map[string]interface{} `yaml:"config"`
}

// CryptoConfig 加密配置
type CryptoConfig struct {
	ID     string                 `yaml:"id" validate:"required"`
	Type   string                 `yaml:"type" validate:"required"`
	Config map[string]interface{} `yaml:"config"`
}

// CryptoRef 加密引用
type CryptoRef struct {
	ID      string `yaml:"id"`
	Enabled bool   `yaml:"enabled"`
}

// TLSConfig TLS配置
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	CertFile           string `yaml:"certFile"`
	KeyFile            string `yaml:"keyFile"`
	CAFile             string `yaml:"caFile"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
	ServerName         string `yaml:"serverName"`
	MinVersion         string `yaml:"minVersion"`
}

// PluginsConfig 插件配置
type PluginsConfig struct {
	Enabled   bool     `yaml:"enabled"`
	Paths     []string `yaml:"paths"`
	HotReload bool     `yaml:"hotReload"`
}

// MonitoringConfig 监控配置
type MonitoringConfig struct {
	Metrics   MetricsConfig   `yaml:"metrics"`
	Health    HealthConfig    `yaml:"health"`
	Alerts    []AlertRule     `yaml:"alerts,omitempty"`
	Profiling ProfilingConfig `yaml:"profiling,omitempty"`
}

// MetricsConfig 指标配置
type MetricsConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

// HealthConfig 健康检查配置
type HealthConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

// AlertRule 告警规则
type AlertRule struct {
	Name      string `yaml:"name" validate:"required"`
	Condition string `yaml:"condition" validate:"required"`
	Severity  string `yaml:"severity"`
	For       string `yaml:"for,omitempty"`
	Message   string `yaml:"message,omitempty"`
}

// ProfilingConfig 性能分析配置
type ProfilingConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

// RetryConfig 重试配置
type RetryConfig struct {
	MaxAttempts     int64         `yaml:"maxAttempts"`
	InitialBackoff  time.Duration `yaml:"initialBackoff"`
	MaxBackoff      time.Duration `yaml:"maxBackoff"`
	Multiplier      float64       `yaml:"backoffMultiplier"`
	MaxJitter       time.Duration `yaml:"maxJitter,omitempty"`
	PerRetryTimeout time.Duration `yaml:"perRetryTimeout,omitempty"`
}

// DiskConfig 磁盘配置
type DiskConfig struct {
	Enabled   bool              `yaml:"enabled"`
	LogPath   string            `yaml:"logPath"`
	MaxSize   int               `yaml:"maxSize"` // MB
	MaxFiles  int               `yaml:"maxFiles"`
	Monitor   DiskMonitorConfig `yaml:"monitor"`
	Emergency []string          `yaml:"emergencyAction"`
}

// DiskMonitorConfig 磁盘监控配置
type DiskMonitorConfig struct {
	WarningPercent  uint64        `yaml:"warningPercent"`
	CriticalPercent uint64        `yaml:"criticalPercent"`
	CheckInterval   time.Duration `yaml:"checkInterval"`
}

// ConfigLoader 配置加载器接口
type ConfigLoader interface {
	// Load 加载配置
	Load(path string) (*Config, error)

	// LoadFromReader 从Reader加载配置
	LoadFromReader(reader io.Reader) (*Config, error)

	// Validate 验证配置
	Validate(cfg *Config) error

	// Watch 监听配置文件变化
	Watch(path string, callback func(*Config, error)) error
}

// ConfigWatcher 配置监听器
type ConfigWatcher interface {
	// Start 开始监听
	Start() error

	// Stop 停止监听
	Stop() error

	// Changes 返回配置变化通道
	Changes() <-chan *Config

	// Errors 返回错误通道
	Errors() <-chan error
}

// GetDefaultConfig 获取默认配置
func GetDefaultConfig() *Config {
	return &Config{
		Version: "1.0",
		Server: ServerConfig{
			Host:          "0.0.0.0",
			Port:          8080,
			EnableMetrics: true,
			EnablePprof:   false,
		},
		Logging: LoggingConfig{
			Level:  "INFO",
			Format: "json",
			File: LogFileConfig{
				Enabled:    true,
				Path:       "/var/log/iot-proxy/proxy.log",
				MaxSize:    100,
				MaxBackups: 10,
				MaxAge:     30,
				Compress:   true,
			},
		},
		Sources:    make([]SourceConfig, 0),
		Sinks:      make([]SinkConfig, 0),
		Routes:     make([]RouteConfig, 0),
		Transforms: make([]TransformConfig, 0),
		Crypto:     make([]CryptoConfig, 0),
		Plugins: PluginsConfig{
			Enabled:   true,
			Paths:     []string{"./plugins"},
			HotReload: true,
		},
		Monitoring: MonitoringConfig{
			Metrics: MetricsConfig{
				Enabled: true,
				Path:    "/metrics",
			},
			Health: HealthConfig{
				Enabled: true,
				Path:    "/health",
			},
		},
		Retry: RetryConfig{
			MaxAttempts:    5,
			InitialBackoff: 1000 * time.Millisecond,
			MaxBackoff:     30000 * time.Millisecond,
			Multiplier:     2.0,
		},
		Disk: DiskConfig{
			Enabled:  true,
			LogPath:  "/var/log/iot-proxy",
			MaxSize:  100,
			MaxFiles: 10,
			Monitor: DiskMonitorConfig{
				WarningPercent:  80,
				CriticalPercent: 90,
				CheckInterval:   1 * time.Minute,
			},
			Emergency: []string{"DELETE_OLD_LOGS", "REDUCE_LOG_LEVEL", "NOTIFY_ADMIN"},
		},
	}
}

// FindSourceByID 根据ID查找数据源
func (c *Config) FindSourceByID(id string) *SourceConfig {
	for i := range c.Sources {
		if c.Sources[i].ID == id {
			return &c.Sources[i]
		}
	}
	return nil
}

// FindSinkByID 根据ID查找输出
func (c *Config) FindSinkByID(id string) *SinkConfig {
	for i := range c.Sinks {
		if c.Sinks[i].ID == id {
			return &c.Sinks[i]
		}
	}
	return nil
}

// FindRouteByID 根据ID查找路由
func (c *Config) FindRouteByID(id string) *RouteConfig {
	for i := range c.Routes {
		if c.Routes[i].ID == id {
			return &c.Routes[i]
		}
	}
	return nil
}

// FindCryptoByID 根据ID查找加密配置
func (c *Config) FindCryptoByID(id string) *CryptoConfig {
	for i := range c.Crypto {
		if c.Crypto[i].ID == id {
			return &c.Crypto[i]
		}
	}
	return nil
}

// GetEnabledSources 获取启用的数据源
func (c *Config) GetEnabledSources() []SourceConfig {
	result := make([]SourceConfig, 0)
	for _, src := range c.Sources {
		if src.Enabled {
			result = append(result, src)
		}
	}
	return result
}

// GetEnabledSinks 获取启用的输出
func (c *Config) GetEnabledSinks() []SinkConfig {
	result := make([]SinkConfig, 0)
	for _, sink := range c.Sinks {
		if sink.Enabled {
			result = append(result, sink)
		}
	}
	return result
}

// GetEnabledRoutes 获取启用的路由
func (c *Config) GetEnabledRoutes() []RouteConfig {
	result := make([]RouteConfig, 0)
	for _, route := range c.Routes {
		if route.Enabled {
			result = append(result, route)
		}
	}
	return result
}

// ValidateSourceIDs 验证源ID唯一性
func (c *Config) ValidateSourceIDs() error {
	seen := make(map[string]bool)
	for _, src := range c.Sources {
		if seen[src.ID] {
			return ErrDuplicateSourceID
		}
		seen[src.ID] = true
	}
	return nil
}

// ValidateSinkIDs 验证输出ID唯一性
func (c *Config) ValidateSinkIDs() error {
	seen := make(map[string]bool)
	for _, sink := range c.Sinks {
		if seen[sink.ID] {
			return ErrDuplicateSinkID
		}
		seen[sink.ID] = true
	}
	return nil
}

// ValidateRoutes 验证路由配置
func (c *Config) ValidateRoutes() error {
	for _, route := range c.Routes {
		// 检查源是否存在
		if c.FindSourceByID(route.From) == nil {
			return ErrRouteSourceNotFound
		}
		// 检查目标是否存在
		for _, targetID := range route.To {
			if c.FindSinkByID(targetID) == nil {
				return ErrRouteTargetNotFound
			}
		}
	}
	return nil
}

// Validate 验证配置
func (c *Config) Validate() error {
	// 验证版本
	if c.Version == "" {
		return NewErrorWithType("version is required")
	}

	// 验证服务器配置
	if c.Server.Port <= 0 || c.Server.Port > 65535 {
		return NewErrorWithType("invalid server port")
	}

	// 验证源ID唯一性
	if err := c.ValidateSourceIDs(); err != nil {
		return err
	}

	// 验证输出ID唯一性
	if err := c.ValidateSinkIDs(); err != nil {
		return err
	}

	// 验证路由
	if err := c.ValidateRoutes(); err != nil {
		return err
	}

	return nil
}

var (
	// ErrDuplicateSourceID 重复的源ID
	ErrDuplicateSourceID = NewErrorWithType("duplicate source ID")

	// ErrDuplicateSinkID 重复的输出ID
	ErrDuplicateSinkID = NewErrorWithType("duplicate sink ID")

	// ErrRouteSourceNotFound 路由源不存在
	ErrRouteSourceNotFound = NewErrorWithType("route source not found")

	// ErrRouteTargetNotFound 路由目标不存在
	ErrRouteTargetNotFound = NewErrorWithType("route target not found")
)

// NewErrorWithType 创建带类型的错误（配置包版本）
func NewErrorWithType(msg string) error {
	return &configError{msg: msg}
}

type configError struct {
	msg string
}

func (e *configError) Error() string {
	return e.msg
}
