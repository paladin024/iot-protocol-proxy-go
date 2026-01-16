// Package plugin 提供插件系统支持
package plugin

import (
	"context"
	"fmt"
	"path/filepath"
	"plugin"
	"sync"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/paladin/iot-protocol-proxy/internal/transformer"
	"go.uber.org/zap"
)

// PluginType 插件类型
type PluginType string

const (
	PluginTypeSource    PluginType = "source"
	PluginTypeSink      PluginType = "sink"
	PluginTypeTransform PluginType = "transform"
)

// PluginMeta 插件元数据
type PluginMeta struct {
	Name        string     `json:"name"`
	Version     string     `json:"version"`
	Type        PluginType `json:"type"`
	Description string     `json:"description"`
	Author      string     `json:"author"`
}

// Plugin 插件接口
type Plugin interface {
	// GetMeta 获取插件元数据
	GetMeta() PluginMeta

	// Init 初始化插件
	Init(logger Logger) error

	// Start 启动插件
	Start(ctx context.Context) error

	// Stop 停止插件
	Stop(ctx context.Context) error
}

// SourcePluginSource 数据源插件接口
type SourcePluginSource interface {
	Plugin
	// CreateSource 创建数据源适配器
	CreateSource(cfg config.SourceConfig) (sdk.SourceAdapter, error)
}

// SinkPluginSink 输出插件接口
type SinkPluginSink interface {
	Plugin
	// CreateSink 创建输出适配器
	CreateSink(cfg config.SinkConfig) (sdk.SinkAdapter, error)
}

// TransformPluginTransformer 转换插件接口
type TransformPluginTransformer interface {
	Plugin
	// CreateTransformer 创建转换器
	CreateTransformer(rule transformer.TransformRule) (transformer.Transformer, error)
}

// Logger 插件日志接口
type Logger interface {
	Debug(msg string, fields ...zap.Field)
	Info(msg string, fields ...zap.Field)
	Warn(msg string, fields ...zap.Field)
	Error(msg string, fields ...zap.Field)
	Fatal(msg string, fields ...zap.Field)
}

// PluginLoader 插件加载器接口
type PluginLoader interface {
	// LoadPlugin 加载插件
	LoadPlugin(path string) (Plugin, error)

	// UnloadPlugin 卸载插件
	UnloadPlugin(name string) error

	// GetPlugin 获取插件
	GetPlugin(name string) (Plugin, error)

	// ListPlugins 列出所有插件
	ListPlugins() []PluginMeta
}

// Manager 插件管理器
type Manager struct {
	plugins map[string]Plugin
	mu      sync.RWMutex
	logger  Logger
}

// NewManager 创建插件管理器
func NewManager(logger Logger) *Manager {
	return &Manager{
		plugins: make(map[string]Plugin),
		logger:  logger,
	}
}

// LoadPlugin 加载插件
func (m *Manager) LoadPlugin(path string) (Plugin, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 加载 .so 文件
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			fmt.Sprintf("failed to resolve path: %s", path))
	}

	m.logger.Info("Loading plugin",
		zap.String("path", absPath))

	plug, err := plugin.Open(absPath)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			fmt.Sprintf("failed to open plugin: %s", absPath))
	}

	// 查找插件入口函数
	sym, err := plug.Lookup("NewPlugin")
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			"plugin must export 'NewPlugin' function")
	}

	// 类型断言：检查是否是插件工厂函数
	newPluginFunc, ok := sym.(func() Plugin)
	if !ok {
		return nil, errors.NewError(errors.ErrPluginLoad,
			"plugin 'NewPlugin' must have signature 'func() Plugin'")
	}

	// 创建插件实例
	pluginInst := newPluginFunc()

	// 获取插件元数据
	meta := pluginInst.GetMeta()

	// 检查是否已加载
	if _, exists := m.plugins[meta.Name]; exists {
		return nil, errors.NewError(errors.ErrPluginLoad,
			fmt.Sprintf("plugin '%s' already loaded", meta.Name))
	}

	// 初始化插件
	if err := pluginInst.Init(m.logger); err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginInit,
			fmt.Sprintf("failed to initialize plugin: %s", meta.Name))
	}

	// 保存插件
	m.plugins[meta.Name] = pluginInst

	m.logger.Info("Plugin loaded successfully",
		zap.String("name", meta.Name),
		zap.String("version", meta.Version),
		zap.String("type", string(meta.Type)))

	return pluginInst, nil
}

// UnloadPlugin 卸载插件
func (m *Manager) UnloadPlugin(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	pluginInst, ok := m.plugins[name]
	if !ok {
		return errors.NewError(errors.ErrPluginLoad,
			fmt.Sprintf("plugin '%s' not found", name))
	}

	// 停止插件
	if err := pluginInst.Stop(context.Background()); err != nil {
		m.logger.Warn("Failed to stop plugin during unload",
			zap.String("name", name),
			zap.Error(err))
	}

	// 从列表中移除
	delete(m.plugins, name)

	m.logger.Info("Plugin unloaded",
		zap.String("name", name))

	return nil
}

// GetPlugin 获取插件
func (m *Manager) GetPlugin(name string) (Plugin, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	pluginInst, ok := m.plugins[name]
	if !ok {
		return nil, errors.NewError(errors.ErrPluginLoad,
			fmt.Sprintf("plugin '%s' not found", name))
	}

	return pluginInst, nil
}

// ListPlugins 列出所有插件
func (m *Manager) ListPlugins() []PluginMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metas := make([]PluginMeta, 0, len(m.plugins))
	for _, pluginInst := range m.plugins {
		metas = append(metas, pluginInst.GetMeta())
	}

	return metas
}

// CreateSourceFromPlugin 从插件创建数据源适配器
func (m *Manager) CreateSourceFromPlugin(pluginName string, cfg config.SourceConfig) (sdk.SourceAdapter, error) {
	pluginInst, err := m.GetPlugin(pluginName)
	if err != nil {
		return nil, err
	}

	sourcePlugin, ok := pluginInst.(SourcePluginSource)
	if !ok {
		return nil, errors.NewError(errors.ErrPluginExec,
			fmt.Sprintf("plugin '%s' is not a source plugin", pluginName))
	}

	adapter, err := sourcePlugin.CreateSource(cfg)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginExec,
			fmt.Sprintf("failed to create source from plugin: %s", pluginName))
	}

	return adapter, nil
}

// CreateSinkFromPlugin 从插件创建输出适配器
func (m *Manager) CreateSinkFromPlugin(pluginName string, cfg config.SinkConfig) (sdk.SinkAdapter, error) {
	pluginInst, err := m.GetPlugin(pluginName)
	if err != nil {
		return nil, err
	}

	sinkPlugin, ok := pluginInst.(SinkPluginSink)
	if !ok {
		return nil, errors.NewError(errors.ErrPluginExec,
			fmt.Sprintf("plugin '%s' is not a sink plugin", pluginName))
	}

	adapter, err := sinkPlugin.CreateSink(cfg)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginExec,
			fmt.Sprintf("failed to create sink from plugin: %s", pluginName))
	}

	return adapter, nil
}

// CreateTransformerFromPlugin 从插件创建转换器
func (m *Manager) CreateTransformerFromPlugin(pluginName string, rule transformer.TransformRule) (transformer.Transformer, error) {
	pluginInst, err := m.GetPlugin(pluginName)
	if err != nil {
		return nil, err
	}

	transformPlugin, ok := pluginInst.(TransformPluginTransformer)
	if !ok {
		return nil, errors.NewError(errors.ErrPluginExec,
			fmt.Sprintf("plugin '%s' is not a transformer plugin", pluginName))
	}

	trans, err := transformPlugin.CreateTransformer(rule)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginExec,
			fmt.Sprintf("failed to create transformer from plugin: %s", pluginName))
	}

	return trans, nil
}

// StopAll 停止所有插件
func (m *Manager) StopAll(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var lastErr error
	for name, pluginInst := range m.plugins {
		if err := pluginInst.Stop(ctx); err != nil {
			m.logger.Error("Failed to stop plugin",
				zap.String("name", name),
				zap.Error(err))
			lastErr = err
		}
	}

	m.plugins = make(map[string]Plugin)
	return lastErr
}
