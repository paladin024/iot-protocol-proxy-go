package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/core/registry"
	"github.com/paladin/iot-protocol-proxy/internal/router"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Server API 服务器
type Server struct {
	cfg       *config.Config
	registry  *registry.Registry
	router    *router.Router
	logger    sdk.Logger
	server    *http.Server
	startTime time.Time
	app       *App
	mu        sync.RWMutex
}

// NewServer 创建 API 服务器
func NewServer(cfg *config.Config, registry *registry.Registry, router *router.Router, logger sdk.Logger) *Server {
	return &Server{
		cfg:      cfg,
		registry: registry,
		router:   router,
		logger:   logger,
	}
}

// SetApp 设置应用实例（用于配置重载等功能）
func (s *Server) SetApp(app *App) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.app = app
}

// UpdateConfig 更新配置引用（用于配置重载）
func (s *Server) UpdateConfig(cfg *config.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	s.logger.Info("Server configuration updated")
}

// Start 启动 API 服务器
func (s *Server) Start(ctx context.Context) error {
	// 记录启动时间
	s.mu.Lock()
	s.startTime = time.Now()
	s.mu.Unlock()

	r := mux.NewRouter()

	// 健康检查
	r.HandleFunc("/health", s.handleHealth).Methods("GET")
	r.HandleFunc("/health/{component}", s.handleComponentHealth).Methods("GET")

	// 注意：指标端点由独立的 MetricsServer 处理

	// API 路由
	api := r.PathPrefix("/api").Subrouter()
	api.HandleFunc("/status", s.handleStatus).Methods("GET")
	api.HandleFunc("/config", s.handleGetConfig).Methods("GET")
	api.HandleFunc("/config/reload", s.handleReloadConfig).Methods("POST")

	// 适配器管理
	adapterAPI := api.PathPrefix("/adapters").Subrouter()
	adapterAPI.HandleFunc("/sources", s.handleListSources).Methods("GET")
	adapterAPI.HandleFunc("/sinks", s.handleListSinks).Methods("GET")
	adapterAPI.HandleFunc("/sources/{id}", s.handleGetSource).Methods("GET")
	adapterAPI.HandleFunc("/sinks/{id}", s.handleGetSink).Methods("GET")
	adapterAPI.HandleFunc("/sources/{id}/enable", s.handleEnableSource).Methods("POST")
	adapterAPI.HandleFunc("/sources/{id}/disable", s.handleDisableSource).Methods("POST")
	adapterAPI.HandleFunc("/sinks/{id}/enable", s.handleEnableSink).Methods("POST")
	adapterAPI.HandleFunc("/sinks/{id}/disable", s.handleDisableSink).Methods("POST")

	// 路由管理
	routeAPI := api.PathPrefix("/routes").Subrouter()
	routeAPI.HandleFunc("", s.handleListRoutes).Methods("GET")
	routeAPI.HandleFunc("/{id}", s.handleGetRoute).Methods("GET")
	routeAPI.HandleFunc("", s.handleCreateRoute).Methods("POST")
	routeAPI.HandleFunc("/{id}", s.handleUpdateRoute).Methods("PUT")
	routeAPI.HandleFunc("/{id}", s.handleDeleteRoute).Methods("DELETE")

	// 添加中间件
	r.Use(s.loggingMiddleware)
	r.Use(s.corsMiddleware)
	r.Use(s.recoveryMiddleware)

	s.server = &http.Server{
		Addr:         fmt.Sprintf("%s:%d", s.cfg.Server.Host, s.cfg.Server.Port),
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	s.logger.Info("API server starting",
		zap.String("addr", s.server.Addr))

	// 启动服务器
	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("API server error", zap.Error(err))
		}
	}()

	// 等待上下文取消
	<-ctx.Done()

	// 优雅关闭
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		s.logger.Error("API server shutdown error", zap.Error(err))
		return err
	}

	s.logger.Info("API server stopped")
	return nil
}

// handleHealth 处理健康检查
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	health := map[string]interface{}{
		"status": "healthy",
		"components": map[string]interface{}{
			"api": map[string]interface{}{
				"status": "healthy",
			},
			"adapters": map[string]interface{}{
				"status":  "healthy",
				"sources": len(s.registry.GetAllSources()),
				"sinks":   len(s.registry.GetAllSinks()),
			},
			"router": map[string]interface{}{
				"status": "healthy",
				"routes": len(s.router.GetRoutes()),
			},
		},
	}

	s.respondJSON(w, http.StatusOK, health)
}

// handleComponentHealth 处理组件健康检查
func (s *Server) handleComponentHealth(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	component := vars["component"]

	status := "unknown"
	details := make(map[string]interface{})

	switch component {
	case "router":
		status = "healthy"
		details["routes"] = len(s.router.GetRoutes())
	case "sources":
		status = "healthy"
		sources := s.registry.GetSourceStatuses()
		details["total"] = len(sources)
		details["healthy"] = 0
		for _, s := range sources {
			if s.Healthy {
				details["healthy"] = details["healthy"].(int) + 1
			}
		}
	case "sinks":
		status = "healthy"
		sinks := s.registry.GetSinkStatuses()
		details["total"] = len(sinks)
		details["healthy"] = 0
		for _, s := range sinks {
			if s.Healthy {
				details["healthy"] = details["healthy"].(int) + 1
			}
		}
	default:
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("unknown component: %s", component))
		return
	}

	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"component": component,
		"status":    status,
		"details":   details,
	})
}

// handleStatus 处理状态查询
func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	uptime := time.Since(s.startTime)
	s.mu.RUnlock()

	status := map[string]interface{}{
		"version": s.cfg.Version,
		"running": true,
		"uptime":  uptime.String(),
	}

	s.respondJSON(w, http.StatusOK, status)
}

// handleGetConfig 处理配置查询
func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	s.respondJSON(w, http.StatusOK, s.cfg)
}

// handleReloadConfig 处理配置重载
func (s *Server) handleReloadConfig(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	app := s.app
	s.mu.RUnlock()

	if app == nil {
		s.respondError(w, http.StatusServiceUnavailable, "App instance not available")
		return
	}

	// 异步执行配置重载
	go func() {
		if err := app.ReloadConfig(); err != nil {
			s.logger.Error("Failed to reload configuration", zap.Error(err))
		}
	}()

	s.respondJSON(w, http.StatusAccepted, map[string]interface{}{
		"message": "Configuration reload initiated",
		"status":  "processing",
		"note":    "Configuration reload is asynchronous, check logs for completion status",
	})
}

// handleListSources 处理数据源列表查询
func (s *Server) handleListSources(w http.ResponseWriter, r *http.Request) {
	sources := s.registry.GetSourceStatuses()
	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"sources": sources,
		"total":   len(sources),
	})
}

// handleListSinks 处理输出列表查询
func (s *Server) handleListSinks(w http.ResponseWriter, r *http.Request) {
	sinks := s.registry.GetSinkStatuses()
	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"sinks": sinks,
		"total": len(sinks),
	})
}

// handleGetSource 处理单个数据源查询
func (s *Server) handleGetSource(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	source, ok := s.registry.GetSource(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("source not found: %s", id))
		return
	}

	status := sdk.GetStatus(source)
	s.respondJSON(w, http.StatusOK, status)
}

// handleGetSink 处理单个输出查询
func (s *Server) handleGetSink(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	sink, ok := s.registry.GetSink(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("sink not found: %s", id))
		return
	}

	status := sdk.GetSinkStatus(sink)
	s.respondJSON(w, http.StatusOK, status)
}

// handleEnableSource 启用数据源
func (s *Server) handleEnableSource(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	source, ok := s.registry.GetSource(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("source not found: %s", id))
		return
	}

	source.SetEnabled(true)
	s.logger.Info("Source enabled", zap.String("id", id))

	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"message": "Source enabled",
		"id":      id,
	})
}

// handleDisableSource 禁用数据源
func (s *Server) handleDisableSource(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	source, ok := s.registry.GetSource(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("source not found: %s", id))
		return
	}

	source.SetEnabled(false)
	s.logger.Info("Source disabled", zap.String("id", id))

	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"message": "Source disabled",
		"id":      id,
	})
}

// handleEnableSink 启用输出
func (s *Server) handleEnableSink(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	sink, ok := s.registry.GetSink(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("sink not found: %s", id))
		return
	}

	sink.SetEnabled(true)
	s.logger.Info("Sink enabled", zap.String("id", id))

	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"message": "Sink enabled",
		"id":      id,
	})
}

// handleDisableSink 禁用输出
func (s *Server) handleDisableSink(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	sink, ok := s.registry.GetSink(id)
	if !ok {
		s.respondError(w, http.StatusNotFound, fmt.Sprintf("sink not found: %s", id))
		return
	}

	sink.SetEnabled(false)
	s.logger.Info("Sink disabled", zap.String("id", id))

	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"message": "Sink disabled",
		"id":      id,
	})
}

// handleListRoutes 处理路由列表查询
func (s *Server) handleListRoutes(w http.ResponseWriter, r *http.Request) {
	routes := s.router.GetRoutes()
	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"routes": routes,
		"total":  len(routes),
	})
}

// handleGetRoute 处理单个路由查询
func (s *Server) handleGetRoute(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	routes := s.router.GetRoutes()
	for _, route := range routes {
		if route.ID == id {
			s.respondJSON(w, http.StatusOK, route)
			return
		}
	}

	s.respondError(w, http.StatusNotFound, fmt.Sprintf("route not found: %s", id))
}

// handleCreateRoute 创建路由
func (s *Server) handleCreateRoute(w http.ResponseWriter, r *http.Request) {
	var routeCfg config.RouteConfig
	if err := json.NewDecoder(r.Body).Decode(&routeCfg); err != nil {
		s.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if err := s.router.AddRoute(routeCfg); err != nil {
		s.respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.logger.Info("Route created via API", zap.String("route_id", routeCfg.ID))
	s.respondJSON(w, http.StatusCreated, routeCfg)
}

// handleUpdateRoute 更新路由
func (s *Server) handleUpdateRoute(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	var routeCfg config.RouteConfig
	if err := json.NewDecoder(r.Body).Decode(&routeCfg); err != nil {
		s.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	routeCfg.ID = id

	if err := s.router.UpdateRoute(routeCfg); err != nil {
		s.respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.logger.Info("Route updated via API", zap.String("route_id", id))
	s.respondJSON(w, http.StatusOK, routeCfg)
}

// handleDeleteRoute 删除路由
func (s *Server) handleDeleteRoute(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	if err := s.router.RemoveRoute(id); err != nil {
		s.respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.logger.Info("Route deleted via API", zap.String("route_id", id))
	s.respondJSON(w, http.StatusOK, map[string]interface{}{
		"message": "Route deleted",
		"id":      id,
	})
}

// respondJSON 响应 JSON
func (s *Server) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// respondError 响应错误
func (s *Server) respondError(w http.ResponseWriter, status int, message string) {
	s.respondJSON(w, status, map[string]interface{}{
		"error": message,
	})
}

// loggingMiddleware 日志中间件
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		s.logger.Debug("API request",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path))

		next.ServeHTTP(w, r)

		s.logger.Debug("API request completed",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Duration("duration", time.Since(start)))
	})
}

// corsMiddleware CORS 中间件
func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// recoveryMiddleware 恢复中间件
func (s *Server) recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				s.logger.Error("API panic recovered",
					zap.String("method", r.Method),
					zap.String("path", r.URL.Path),
					zap.Any("error", err))
				http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			}
		}()

		next.ServeHTTP(w, r)
	})
}
