package registry

import (
	"context"
	"fmt"
	"sync"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	loggerpkg "github.com/paladin/iot-protocol-proxy/internal/logger"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Registry 适配器注册表
type Registry struct {
	mu              sync.RWMutex
	sources         map[string]sdk.SourceAdapter
	sinks           map[string]sdk.SinkAdapter
	sourceFactories map[string]SourceFactory
	sinkFactories   map[string]SinkFactory
	logger          sdk.Logger
}

// SourceFactory 数据源适配器工厂函数
type SourceFactory func(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error)

// SinkFactory 输出适配器工厂函数
type SinkFactory func(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error)

// NewRegistry 创建适配器注册表
func NewRegistry(logger sdk.Logger) *Registry {
	if logger == nil {
		logger = sdk.NewZapLogger(loggerpkg.GetLogger())
	}

	return &Registry{
		sources:         make(map[string]sdk.SourceAdapter),
		sinks:           make(map[string]sdk.SinkAdapter),
		sourceFactories: make(map[string]SourceFactory),
		sinkFactories:   make(map[string]SinkFactory),
		logger:          logger,
	}
}

// RegisterSourceFactory 注册数据源适配器工厂
func (r *Registry) RegisterSourceFactory(adapterType string, factory SourceFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sourceFactories[adapterType] = factory
}

// RegisterSinkFactory 注册输出适配器工厂
func (r *Registry) RegisterSinkFactory(adapterType string, factory SinkFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sinkFactories[adapterType] = factory
}

// CreateSource 创建数据源适配器
func (r *Registry) CreateSource(cfg config.SourceConfig) (sdk.SourceAdapter, error) {
	r.mu.RLock()
	factory, ok := r.sourceFactories[cfg.Type]
	r.mu.RUnlock()

	if !ok {
		return nil, errors.NewErrorWithDetails(errors.ErrProtocolNotSupported,
			fmt.Sprintf("unsupported source adapter type: %s", cfg.Type),
			"Please register the adapter factory first")
	}

	adapter, err := factory(cfg, r.logger)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginInit,
			fmt.Sprintf("failed to create source adapter: %s", cfg.ID))
	}

	r.mu.Lock()
	r.sources[cfg.ID] = adapter
	r.mu.Unlock()

	r.logger.Info("Source adapter created",
		zap.String("id", cfg.ID),
		zap.String("type", cfg.Type))

	return adapter, nil
}

// CreateSink 创建输出适配器
func (r *Registry) CreateSink(cfg config.SinkConfig) (sdk.SinkAdapter, error) {
	r.mu.RLock()
	factory, ok := r.sinkFactories[cfg.Type]
	r.mu.RUnlock()

	if !ok {
		return nil, errors.NewErrorWithDetails(errors.ErrProtocolNotSupported,
			fmt.Sprintf("unsupported sink adapter type: %s", cfg.Type),
			"Please register the adapter factory first")
	}

	adapter, err := factory(cfg, r.logger)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrPluginInit,
			fmt.Sprintf("failed to create sink adapter: %s", cfg.ID))
	}

	r.mu.Lock()
	r.sinks[cfg.ID] = adapter
	r.mu.Unlock()

	r.logger.Info("Sink adapter created",
		zap.String("id", cfg.ID),
		zap.String("type", cfg.Type))

	return adapter, nil
}

// GetSource 获取数据源适配器
func (r *Registry) GetSource(id string) (sdk.SourceAdapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	adapter, ok := r.sources[id]
	return adapter, ok
}

// GetSink 获取输出适配器
func (r *Registry) GetSink(id string) (sdk.SinkAdapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	adapter, ok := r.sinks[id]
	return adapter, ok
}

// GetAllSources 获取所有数据源适配器
func (r *Registry) GetAllSources() []sdk.SourceAdapter {
	r.mu.RLock()
	defer r.mu.RUnlock()

	sources := make([]sdk.SourceAdapter, 0, len(r.sources))
	for _, adapter := range r.sources {
		sources = append(sources, adapter)
	}
	return sources
}

// GetAllSinks 获取所有输出适配器
func (r *Registry) GetAllSinks() []sdk.SinkAdapter {
	r.mu.RLock()
	defer r.mu.RUnlock()

	sinks := make([]sdk.SinkAdapter, 0, len(r.sinks))
	for _, adapter := range r.sinks {
		sinks = append(sinks, adapter)
	}
	return sinks
}

// RemoveSource 移除数据源适配器
func (r *Registry) RemoveSource(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if adapter, ok := r.sources[id]; ok {
		if err := adapter.Stop(context.Background()); err != nil {
			r.logger.Warn("Failed to stop source during remove",
				zap.String("id", id),
				zap.Error(err))
		}
		delete(r.sources, id)
		r.logger.Info("Source adapter removed", zap.String("id", id))
	}
}

// RemoveSink 移除输出适配器
func (r *Registry) RemoveSink(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if adapter, ok := r.sinks[id]; ok {
		if err := adapter.Stop(context.Background()); err != nil {
			r.logger.Warn("Failed to stop sink during remove",
				zap.String("id", id),
				zap.Error(err))
		}
		delete(r.sinks, id)
		r.logger.Info("Sink adapter removed", zap.String("id", id))
	}
}

// StartAll 启动所有适配器
func (r *Registry) StartAll(ctx context.Context) error {
	// 启动所有数据源
	for _, source := range r.GetAllSources() {
		if source.IsEnabled() {
			if err := source.Start(ctx); err != nil {
				r.logger.Error("Failed to start source adapter",
					zap.String("id", source.GetID()),
					zap.Error(err))
				// 继续启动其他适配器
			}
		}
	}

	// 启动所有输出
	for _, sink := range r.GetAllSinks() {
		if sink.IsEnabled() {
			if err := sink.Start(ctx); err != nil {
				r.logger.Error("Failed to start sink adapter",
					zap.String("id", sink.GetID()),
					zap.Error(err))
			}
		}
	}

	return nil
}

// StopAll 停止所有适配器
func (r *Registry) StopAll(ctx context.Context) error {
	var lastErr error

	// 停止所有数据源
	for _, source := range r.GetAllSources() {
		if err := source.Stop(ctx); err != nil {
			r.logger.Error("Failed to stop source adapter",
				zap.String("id", source.GetID()),
				zap.Error(err))
			lastErr = err
		}
	}

	// 停止所有输出
	for _, sink := range r.GetAllSinks() {
		if err := sink.Stop(ctx); err != nil {
			r.logger.Error("Failed to stop sink adapter",
				zap.String("id", sink.GetID()),
				zap.Error(err))
			lastErr = err
		}
	}

	return lastErr
}

// GetSourceStatuses 获取所有数据源状态
func (r *Registry) GetSourceStatuses() []sdk.SourceStatus {
	statuses := make([]sdk.SourceStatus, 0)
	for _, source := range r.GetAllSources() {
		statuses = append(statuses, sdk.GetStatus(source))
	}
	return statuses
}

// GetSinkStatuses 获取所有输出状态
func (r *Registry) GetSinkStatuses() []sdk.SinkStatus {
	statuses := make([]sdk.SinkStatus, 0)
	for _, sink := range r.GetAllSinks() {
		statuses = append(statuses, sdk.GetSinkStatus(sink))
	}
	return statuses
}

// Clear 清除所有适配器（用于配置重载）
func (r *Registry) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 停止并清除所有数据源
	for id, adapter := range r.sources {
		if err := adapter.Stop(context.Background()); err != nil {
			r.logger.Warn("Failed to stop source during clear",
				zap.String("id", id),
				zap.Error(err))
		}
		delete(r.sources, id)
	}

	// 停止并清除所有输出
	for id, adapter := range r.sinks {
		if err := adapter.Stop(context.Background()); err != nil {
			r.logger.Warn("Failed to stop sink during clear",
				zap.String("id", id),
				zap.Error(err))
		}
		delete(r.sinks, id)
	}

	r.logger.Info("Adapter registry cleared")
}
