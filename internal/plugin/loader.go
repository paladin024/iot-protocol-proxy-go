// Package plugin 提供插件加载器
package plugin

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"plugin"
	"strings"
	"sync"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"go.uber.org/zap"
)

// Loader 插件加载器
type Loader struct {
	pluginDir string
	plugins   map[string]*plugin.Plugin
	mu        sync.RWMutex
	logger    Logger
}

// NewLoader 创建插件加载器
func NewLoader(pluginDir string, logger Logger) *Loader {
	return &Loader{
		pluginDir: pluginDir,
		plugins:   make(map[string]*plugin.Plugin),
		logger:    logger,
	}
}

// LoadFromDirectory 从目录加载所有插件
func (l *Loader) LoadFromDirectory() (map[string]Plugin, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	loadedPlugins := make(map[string]Plugin)

	// 确保插件目录存在
	if _, err := os.Stat(l.pluginDir); os.IsNotExist(err) {
		l.logger.Info("Plugin directory does not exist, skipping",
			zap.String("dir", l.pluginDir))
		return loadedPlugins, nil
	}

	// 遍历插件目录
	entries, err := os.ReadDir(l.pluginDir)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			fmt.Sprintf("failed to read plugin directory: %s", l.pluginDir))
	}

	for _, entry := range entries {
		// 跳过非 .so 文件
		if !strings.HasSuffix(entry.Name(), ".so") {
			continue
		}

		pluginPath := filepath.Join(l.pluginDir, entry.Name())

		// 加载插件
		plug, err := l.loadSinglePlugin(pluginPath)
		if err != nil {
			l.logger.Warn("Failed to load plugin",
				zap.String("path", pluginPath),
				zap.Error(err))
			continue
		}

		// 保存加载的插件
		l.plugins[entry.Name()] = plug

		// 创建插件实例
		pluginInst, err := l.createPluginInstance(plug)
		if err != nil {
			l.logger.Warn("Failed to create plugin instance",
				zap.String("path", pluginPath),
				zap.Error(err))
			continue
		}

		meta := pluginInst.GetMeta()
		loadedPlugins[meta.Name] = pluginInst

		l.logger.Info("Plugin loaded",
			zap.String("file", entry.Name()),
			zap.String("name", meta.Name),
			zap.String("version", meta.Version))
	}

	return loadedPlugins, nil
}

// loadSinglePlugin 加载单个插件文件
func (l *Loader) loadSinglePlugin(path string) (*plugin.Plugin, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			fmt.Sprintf("failed to resolve path: %s", path))
	}

	plug, err := plugin.Open(absPath)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			fmt.Sprintf("failed to open plugin: %s", absPath))
	}

	return plug, nil
}

// createPluginInstance 创建插件实例
func (l *Loader) createPluginInstance(plug *plugin.Plugin) (Plugin, error) {
	// 查找插件工厂函数
	sym, err := plug.Lookup("NewPlugin")
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginLoad,
			"plugin must export 'NewPlugin' function")
	}

	// 检查函数签名
	newPluginFunc, ok := sym.(func() Plugin)
	if !ok {
		return nil, errors.NewError(errors.ErrPluginLoad,
			"plugin 'NewPlugin' must have signature 'func() Plugin'")
	}

	// 创建实例
	pluginInst := newPluginFunc()

	// 初始化插件
	if err := pluginInst.Init(l.logger); err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginInit,
			"failed to initialize plugin")
	}

	return pluginInst, nil
}

// Unload 卸载插件
func (l *Loader) Unload(name string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	plug, ok := l.plugins[name]
	if !ok {
		return errors.NewError(errors.ErrPluginLoad,
			fmt.Sprintf("plugin not found: %s", name))
	}

	// 查找插件实例并停止
	sym, err := plug.Lookup("NewPlugin")
	if err != nil {
		return err
	}

	newPluginFunc, ok := sym.(func() Plugin)
	if !ok {
		return errors.NewError(errors.ErrPluginLoad, "invalid plugin signature")
	}

	pluginInst := newPluginFunc()
	_ = pluginInst.Stop(context.Background())

	delete(l.plugins, name)

	return nil
}

// PluginLoggerWrapper 插件日志包装器
type PluginLoggerWrapper struct {
	logger *zap.Logger
}

// NewPluginLoggerWrapper 创建插件日志包装器
func NewPluginLoggerWrapper(logger *zap.Logger) Logger {
	return &PluginLoggerWrapper{logger: logger}
}

// Debug 记录调试日志
func (w *PluginLoggerWrapper) Debug(msg string, fields ...zap.Field) {
	w.logger.Debug(msg, fields...)
}

// Info 记录信息日志
func (w *PluginLoggerWrapper) Info(msg string, fields ...zap.Field) {
	w.logger.Info(msg, fields...)
}

// Warn 记录警告日志
func (w *PluginLoggerWrapper) Warn(msg string, fields ...zap.Field) {
	w.logger.Warn(msg, fields...)
}

// Error 记录错误日志
func (w *PluginLoggerWrapper) Error(msg string, fields ...zap.Field) {
	w.logger.Error(msg, fields...)
}

// Fatal 记录致命日志
func (w *PluginLoggerWrapper) Fatal(msg string, fields ...zap.Field) {
	w.logger.Fatal(msg, fields...)
}

// ScanPlugins 扫描插件目录，返回可加载的插件列表
func ScanPlugins(pluginDir string) ([]string, error) {
	var plugins []string

	// 确保目录存在
	if _, err := os.Stat(pluginDir); os.IsNotExist(err) {
		return plugins, nil
	}

	// 读取目录
	entries, err := os.ReadDir(pluginDir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".so") {
			plugins = append(plugins, entry.Name())
		}
	}

	return plugins, nil
}
