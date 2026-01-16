package router

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/core/registry"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/paladin/iot-protocol-proxy/internal/transformer"
	"go.uber.org/zap"
)

// Router 消息路由器
type Router struct {
	mu          sync.RWMutex
	routes      map[string]*route
	registry    *registry.Registry
	transformer *transformer.Engine
	logger      sdk.Logger
	workerPool  chan struct{}
	stats       *RouterStats
}

// route 路由信息
type route struct {
	config       config.RouteConfig
	topicMatcher *topicMatcher
	transformer  *transformer.Chain
}

// RouterStats 路由统计信息
type RouterStats struct {
	TotalMessages int64
	TotalRouted   int64
	TotalFailed   int64
	TotalDropped  int64
	LastRouteTime time.Time
}

// NewRouter 创建消息路由器
func NewRouter(cfg *config.Config, registry *registry.Registry, transformerEngine *transformer.Engine, logger sdk.Logger) *Router {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	r := &Router{
		routes:      make(map[string]*route),
		registry:    registry,
		transformer: transformerEngine,
		logger:      logger,
		workerPool:  make(chan struct{}, 100), // 最多100个并发worker
		stats:       &RouterStats{},
	}

	// 加载路由配置
	r.loadRoutes(cfg)

	return r
}

// loadRoutes 加载路由配置
func (r *Router) loadRoutes(cfg *config.Config) {
	for _, routeCfg := range cfg.Routes {
		if !routeCfg.Enabled {
			continue
		}

		route := &route{
			config: routeCfg,
		}

		// 创建主题匹配器
		if routeCfg.TopicFilter != "" {
			route.topicMatcher = newTopicMatcher(routeCfg.TopicFilter)
		}

		// 创建转换链
		if len(routeCfg.Transform) > 0 {
			transformRules := make([]transformer.TransformRule, 0, len(routeCfg.Transform))
			for _, tr := range routeCfg.Transform {
				transformRules = append(transformRules, transformer.TransformRule{
					Type:   tr.Type,
					Config: tr.Config,
				})
			}
			route.transformer = transformer.NewChain(transformRules)
		}

		r.mu.Lock()
		r.routes[routeCfg.ID] = route
		r.mu.Unlock()

		r.logger.Debug("Route loaded",
			zap.String("route_id", routeCfg.ID),
			zap.String("from", routeCfg.From),
			zap.Any("to", routeCfg.To))
	}
}

// Route 路由消息
func (r *Router) Route(ctx context.Context, message *model.ParsedMessage) error {
	// 获取所有目标路由
	targets := r.FindTargets(message)
	if len(targets) == 0 {
		r.stats.TotalDropped++
		return errors.NewError(errors.ErrRouteNotFound,
			fmt.Sprintf("no route found for source: %s", message.SourceID))
	}

	r.stats.TotalMessages++

	// 异步处理路由
	go r.processRoutes(ctx, message, targets)

	return nil
}

// FindTargets 查找消息的目标适配器
func (r *Router) FindTargets(message *model.ParsedMessage) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	targetSet := make(map[string]bool)

	for _, route := range r.routes {
		// 检查源是否匹配
		if route.config.From != message.SourceID {
			continue
		}

		// 检查主题过滤器
		if route.topicMatcher != nil {
			if !route.topicMatcher.Match(message.Topic) {
				continue
			}
		}

		// 添加所有目标
		for _, targetID := range route.config.To {
			targetSet[targetID] = true
		}
	}

	targets := make([]string, 0, len(targetSet))
	for targetID := range targetSet {
		targets = append(targets, targetID)
	}

	return targets
}

// processRoutes 处理路由
func (r *Router) processRoutes(ctx context.Context, message *model.ParsedMessage, targetIDs []string) {
	// 获取 worker
	select {
	case r.workerPool <- struct{}{}:
		defer func() { <-r.workerPool }()
	case <-ctx.Done():
		r.logger.Error("Router context cancelled",
			zap.String("source_id", message.SourceID),
			zap.Error(ctx.Err()))
		return
	}

	// 构建转换后的消息
	builder := model.NewTransformedMessageBuilder().FromParsedMessage(message)
	builder.SetTargets(targetIDs)

	transformedMsg := builder.Build()

	// 应用转换
	for _, route := range r.routes {
		if route.config.From != message.SourceID {
			continue
		}

		if route.transformer != nil {
			result, err := route.transformer.Apply(ctx, transformedMsg)
			if err != nil {
				r.logger.Error("Transform failed",
					zap.String("route_id", route.config.ID),
					zap.Error(err))
				// 不记录转换配置，只记录失败
				continue
			}
			transformedMsg = result
		}
	}

	// 发送到目标
	for _, targetID := range targetIDs {
		if err := r.sendToSink(ctx, transformedMsg, targetID); err != nil {
			r.logger.Error("Failed to send to sink",
				zap.String("target_id", targetID),
				zap.Error(err))
			r.stats.TotalFailed++
		} else {
			r.stats.TotalRouted++
		}
	}

	r.stats.LastRouteTime = time.Now()
}

// sendToSink 发送消息到输出适配器
func (r *Router) sendToSink(ctx context.Context, message *model.TransformedMessage, sinkID string) error {
	sink, ok := r.registry.GetSink(sinkID)
	if !ok {
		return errors.NewError(errors.ErrRouteTargetNotFound,
			fmt.Sprintf("sink not found: %s", sinkID))
	}

	if !sink.IsEnabled() {
		return errors.NewError(errors.ErrDisconnected,
			fmt.Sprintf("sink is disabled: %s", sinkID))
	}

	return sink.Send(ctx, message)
}

// AddRoute 添加路由
func (r *Router) AddRoute(routeCfg config.RouteConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.routes[routeCfg.ID]; exists {
		return errors.NewError(errors.ErrRouteConflict,
			fmt.Sprintf("route already exists: %s", routeCfg.ID))
	}

	route := &route{
		config: routeCfg,
	}

	if routeCfg.TopicFilter != "" {
		route.topicMatcher = newTopicMatcher(routeCfg.TopicFilter)
	}

	r.routes[routeCfg.ID] = route

	r.logger.Info("Route added", zap.String("route_id", routeCfg.ID))
	return nil
}

// RemoveRoute 移除路由
func (r *Router) RemoveRoute(routeID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.routes[routeID]; !exists {
		return errors.NewError(errors.ErrRouteNotFound,
			fmt.Sprintf("route not found: %s", routeID))
	}

	delete(r.routes, routeID)

	r.logger.Info("Route removed", zap.String("route_id", routeID))
	return nil
}

// UpdateRoute 更新路由
func (r *Router) UpdateRoute(routeCfg config.RouteConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.routes[routeCfg.ID]; !exists {
		return errors.NewError(errors.ErrRouteNotFound,
			fmt.Sprintf("route not found: %s", routeCfg.ID))
	}

	route := &route{
		config: routeCfg,
	}

	if routeCfg.TopicFilter != "" {
		route.topicMatcher = newTopicMatcher(routeCfg.TopicFilter)
	}

	r.routes[routeCfg.ID] = route

	r.logger.Info("Route updated", zap.String("route_id", routeCfg.ID))
	return nil
}

// GetStats 获取统计信息
func (r *Router) GetStats() *RouterStats {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return &RouterStats{
		TotalMessages: r.stats.TotalMessages,
		TotalRouted:   r.stats.TotalRouted,
		TotalFailed:   r.stats.TotalFailed,
		TotalDropped:  r.stats.TotalDropped,
		LastRouteTime: r.stats.LastRouteTime,
	}
}

// GetRoutes 获取所有路由
func (r *Router) GetRoutes() []config.RouteConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()

	routes := make([]config.RouteConfig, 0, len(r.routes))
	for _, route := range r.routes {
		routes = append(routes, route.config)
	}
	return routes
}

// UpdateConfig 更新路由配置（用于配置重载）
func (r *Router) UpdateConfig(cfg *config.Config) {
	r.logger.Info("Updating router configuration...")

	// 清空现有路由
	r.mu.Lock()
	r.routes = make(map[string]*route)
	r.mu.Unlock()

	// 重新加载路由
	r.loadRoutes(cfg)

	r.logger.Info("Router configuration updated",
		zap.Int("routes", len(r.routes)))
}

// Shutdown 关闭路由器
func (r *Router) Shutdown(ctx context.Context) error {
	r.logger.Info("Router shutting down...")
	// 等待所有 worker 完成
	for i := 0; i < cap(r.workerPool); i++ {
		select {
		case r.workerPool <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
