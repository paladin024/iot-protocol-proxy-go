package app

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/core/registry"
	"github.com/paladin/iot-protocol-proxy/internal/logger"
	"github.com/paladin/iot-protocol-proxy/internal/monitor"
	"github.com/paladin/iot-protocol-proxy/internal/router"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/paladin/iot-protocol-proxy/internal/transformer"
	"go.uber.org/zap"
)

// App 应用程序
type App struct {
	cfg           *config.Config
	cfgPath       string
	cfgLoader     *config.Loader
	registry      *registry.Registry
	router        *router.Router
	transformer   *transformer.Engine
	apiServer     *Server
	metricsServer *monitor.MetricsServer
	logger        sdk.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.RWMutex
	running bool
}

// Config 应用配置
type Config struct {
	ConfigPath string
}

// NewApp 创建应用程序
func NewApp(cfg *Config) (*App, error) {
	// 初始化日志系统
	if err := logger.FromConfig(
		"/var/log/iot-proxy/proxy.log",
		"INFO",
		"json",
		100,  // maxSize
		10,   // maxBackups
		30,   // maxAge
		true, // compress
	); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		return nil, err
	}

	zapLogger := logger.GetLogger()
	appLogger := sdk.NewZapLogger(zapLogger.Named("app"))

	// 加载配置
	cfgLoader := config.NewLoader()
	appCfg, err := cfgLoader.Load(cfg.ConfigPath)
	if err != nil {
		zapLogger.Error("Failed to load config", zap.Error(err))
		return nil, fmt.Errorf("failed to load config: %w", err)
	}

	// 创建上下文
	ctx, cancel := context.WithCancel(context.Background())

	app := &App{
		cfg:       appCfg,
		cfgPath:   cfg.ConfigPath,
		cfgLoader: cfgLoader,
		logger:    appLogger,
		ctx:       ctx,
		cancel:    cancel,
	}

	// 初始化组件
	if err := app.initComponents(); err != nil {
		cancel()
		return nil, fmt.Errorf("failed to initialize components: %w", err)
	}

	return app, nil
}

// initComponents 初始化组件
func (a *App) initComponents() error {
	// 创建适配器注册表
	a.registry = registry.NewRegistry(a.logger)

	// 注册内置适配器工厂
	a.registerBuiltinAdapters()

	// 创建转换引擎
	a.transformer = transformer.NewEngine()
	a.registerBuiltinTransformers()

	// 创建路由器
	a.router = router.NewRouter(a.cfg, a.registry, a.transformer, a.logger)

	// 创建 API 服务器
	a.apiServer = NewServer(a.cfg, a.registry, a.router, a.logger)
	a.apiServer.SetApp(a) // 设置应用引用以支持配置重载等功能

	// 创建指标服务器
	if a.cfg.Monitoring.Metrics.Enabled {
		a.metricsServer = monitor.NewMetricsServer(a.cfg.Monitoring.Metrics.Path, a.logger)
	}

	return nil
}

// registerBuiltinAdapters 注册内置适配器
func (a *App) registerBuiltinAdapters() {
	// 使用新的适配器包注册所有内置适配器
	sources.RegisterBuiltinSources(a.registry)
	sinks.RegisterBuiltinSinks(a.registry)

	a.logger.Info("Builtin adapters registered")
}

// registerBuiltinTransformers 注册内置转换器
func (a *App) registerBuiltinTransformers() {
	mappingTransformer := transformer.NewMappingTransformer()
	a.transformer.Register("MAPPING", mappingTransformer)
	a.transformer.Register("MAP", mappingTransformer)

	// 其他转换器可以在后续实现中添加

	a.logger.Info("Builtin transformers registered")
}

// Start 启动应用程序
func (a *App) Start() error {
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return fmt.Errorf("application is already running")
	}
	a.running = true
	a.mu.Unlock()

	a.logger.Info("Starting IoT Protocol Proxy...")

	// 创建数据源和输出适配器
	if err := a.createAdapters(); err != nil {
		return fmt.Errorf("failed to create adapters: %w", err)
	}

	// 启动所有适配器
	if err := a.registry.StartAll(a.ctx); err != nil {
		a.logger.Error("Failed to start some adapters", zap.Error(err))
	}

	// 启动路由器消息处理
	a.wg.Add(1)
	go a.runRouter()

	// 启动指标服务器
	if a.metricsServer != nil {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			if err := a.metricsServer.Start(a.ctx); err != nil {
				a.logger.Error("Metrics server error", zap.Error(err))
			}
		}()
	}

	// 启动 API 服务器
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		if err := a.apiServer.Start(a.ctx); err != nil {
			a.logger.Error("API server error", zap.Error(err))
		}
	}()

	a.logger.Info("IoT Protocol Proxy started",
		zap.String("version", a.cfg.Version),
		zap.String("host", a.cfg.Server.Host),
		zap.Int("port", a.cfg.Server.Port))

	return nil
}

// createAdapters 创建适配器
func (a *App) createAdapters() error {
	// 创建数据源适配器
	for _, srcCfg := range a.cfg.Sources {
		if !srcCfg.Enabled {
			continue
		}

		_, err := a.registry.CreateSource(srcCfg)
		if err != nil {
			a.logger.Error("Failed to create source adapter",
				zap.String("id", srcCfg.ID),
				zap.Error(err))
			continue
		}
	}

	// 创建输出适配器
	for _, sinkCfg := range a.cfg.Sinks {
		if !sinkCfg.Enabled {
			continue
		}

		_, err := a.registry.CreateSink(sinkCfg)
		if err != nil {
			a.logger.Error("Failed to create sink adapter",
				zap.String("id", sinkCfg.ID),
				zap.Error(err))
			continue
		}
	}

	return nil
}

// runRouter 运行路由器
func (a *App) runRouter() {
	defer a.wg.Done()

	sources := a.registry.GetAllSources()

	for _, source := range sources {
		if !source.IsEnabled() {
			continue
		}

		a.wg.Add(1)
		go func(s sdk.SourceAdapter) {
			defer a.wg.Done()
			a.handleSourceMessages(s)
		}(source)
	}
}

// handleSourceMessages 处理数据源消息
func (a *App) handleSourceMessages(source sdk.SourceAdapter) {
	sourceID := source.GetID()
	msgChan := source.Receive()

	a.logger.Info("Started handling messages from source",
		zap.String("source_id", sourceID))

	for {
		select {
		case <-a.ctx.Done():
			a.logger.Info("Stopped handling messages from source",
				zap.String("source_id", sourceID))
			return

		case msg, ok := <-msgChan:
			if !ok {
				a.logger.Warn("Source message channel closed",
					zap.String("source_id", sourceID))
				return
			}

			if msg == nil {
				continue
			}

			// 路由消息
			if err := a.router.Route(a.ctx, msg); err != nil {
				a.logger.Error("Failed to route message",
					zap.String("source_id", sourceID),
					zap.Error(err))
			}
		}
	}
}

// Stop 停止应用程序
func (a *App) Stop() error {
	a.logger.Info("Stopping IoT Protocol Proxy...")

	a.mu.Lock()
	if !a.running {
		a.mu.Unlock()
		return nil
	}
	a.running = false
	a.mu.Unlock()

	// 取消上下文
	a.cancel()

	// 停止路由器
	if err := a.router.Shutdown(a.ctx); err != nil {
		a.logger.Error("Failed to shutdown router", zap.Error(err))
	}

	// 停止所有适配器
	if err := a.registry.StopAll(a.ctx); err != nil {
		a.logger.Error("Failed to stop adapters", zap.Error(err))
	}

	// 等待所有 goroutine 完成
	done := make(chan struct{})
	go func() {
		a.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		a.logger.Info("All components stopped")
	case <-time.After(30 * time.Second):
		a.logger.Warn("Timeout waiting for components to stop")
	}

	// 刷新日志
	logger.Sync()

	return nil
}

// Run 运行应用程序（阻塞直到收到信号）
func (a *App) Run() error {
	if err := a.Start(); err != nil {
		return err
	}

	// 等待信号
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)

	sig := <-sigCh
	a.logger.Info("Received signal, shutting down...",
		zap.String("signal", sig.String()))

	return a.Stop()
}

// ReloadConfig 重新加载配置
func (a *App) ReloadConfig() error {
	a.logger.Info("Reloading configuration...")

	// 1. 加载新配置
	newCfg, err := a.cfgLoader.Load(a.cfgPath)
	if err != nil {
		a.logger.Error("Failed to load new configuration", zap.Error(err))
		return fmt.Errorf("failed to load config: %w", err)
	}

	// 2. 验证新配置
	if err := newCfg.Validate(); err != nil {
		a.logger.Error("New configuration validation failed", zap.Error(err))
		return fmt.Errorf("config validation failed: %w", err)
	}

	// 3. 停止所有现有适配器
	a.logger.Info("Stopping existing adapters...")
	if err := a.registry.StopAll(a.ctx); err != nil {
		a.logger.Warn("Some adapters failed to stop", zap.Error(err))
	}

	// 4. 清理注册表中的适配器
	a.logger.Info("Clearing adapter registry...")
	a.registry.Clear()

	// 5. 更新配置
	a.mu.Lock()
	oldCfg := a.cfg
	a.cfg = newCfg
	a.mu.Unlock()

	// 6. 重新创建适配器
	a.logger.Info("Creating new adapters...")
	if err := a.createAdapters(); err != nil {
		// 如果创建失败，尝试回滚
		a.logger.Error("Failed to create new adapters, attempting rollback", zap.Error(err))
		a.mu.Lock()
		a.cfg = oldCfg
		a.mu.Unlock()
		a.createAdapters()
		return fmt.Errorf("failed to create adapters: %w", err)
	}

	// 7. 启动所有适配器
	a.logger.Info("Starting new adapters...")
	if err := a.registry.StartAll(a.ctx); err != nil {
		a.logger.Error("Failed to start some adapters", zap.Error(err))
		// 不完全失败，部分启动成功也可以接受
	}

	// 8. 更新路由器配置
	a.logger.Info("Updating router configuration...")
	a.router.UpdateConfig(newCfg)

	// 9. 更新 API 服务器配置引用
	a.apiServer.UpdateConfig(newCfg)

	a.logger.Info("Configuration reloaded successfully",
		zap.Int("sources", len(a.registry.GetAllSources())),
		zap.Int("sinks", len(a.registry.GetAllSinks())))

	return nil
}

// GetStatus 获取应用状态
func (a *App) GetStatus() *AppStatus {
	return &AppStatus{
		Running:    a.running,
		Version:    a.cfg.Version,
		Sources:    a.registry.GetSourceStatuses(),
		Sinks:      a.registry.GetSinkStatuses(),
		RouteStats: a.router.GetStats(),
	}
}

// AppStatus 应用状态
type AppStatus struct {
	Running    bool                `json:"running"`
	Version    string              `json:"version"`
	Sources    []sdk.SourceStatus  `json:"sources"`
	Sinks      []sdk.SinkStatus    `json:"sinks"`
	RouteStats *router.RouterStats `json:"routeStats"`
}
