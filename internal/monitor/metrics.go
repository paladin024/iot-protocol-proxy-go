package monitor

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// MetricsServer 指标服务器
type MetricsServer struct {
	path     string
	registry *prometheus.Registry
	server   *http.Server
	logger   sdk.Logger
	mu       sync.RWMutex
}

// NewMetricsServer 创建指标服务器
func NewMetricsServer(path string, logger sdk.Logger) *MetricsServer {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	registry := prometheus.NewRegistry()
	registerDefaultMetrics(registry)

	return &MetricsServer{
		path:     path,
		registry: registry,
		logger:   logger,
	}
}

// registerDefaultMetrics 注册默认指标
func registerDefaultMetrics(registry *prometheus.Registry) {
	// 消息处理指标
	messagesReceived := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iotproxy_messages_received_total",
			Help: "Total number of messages received",
		},
		[]string{"source_type", "protocol"},
	)

	messagesSent := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iotproxy_messages_sent_total",
			Help: "Total number of messages sent",
		},
		[]string{"sink_type", "protocol"},
	)

	messagesFailed := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iotproxy_messages_failed_total",
			Help: "Total number of failed messages",
		},
		[]string{"stage", "error_type"},
	)

	messageDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "iotproxy_message_processing_duration_seconds",
			Help:    "Message processing duration",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"operation_type", "status"},
	)

	// 适配器指标
	adapterConnections := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "iotproxy_adapter_connections_current",
			Help: "Current number of adapter connections",
		},
		[]string{"adapter_id", "adapter_type"},
	)

	adapterUp := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "iotproxy_adapter_up",
			Help: "Whether the adapter is up (1) or down (0)",
		},
		[]string{"adapter_id", "adapter_type"},
	)

	// 路由指标
	routeMessages := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iotproxy_router_messages_total",
			Help: "Total number of messages routed",
		},
		[]string{"route_id"},
	)

	routeDropped := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iotproxy_router_messages_dropped_total",
			Help: "Total number of messages dropped",
		},
		[]string{"route_id"},
	)

	registry.MustRegister(
		messagesReceived,
		messagesSent,
		messagesFailed,
		messageDuration,
		adapterConnections,
		adapterUp,
		routeMessages,
		routeDropped,
	)
}

// Start 启动指标服务器
func (s *MetricsServer) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	// 注册指标端点
	mux.Handle(s.path, promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))

	// 健康检查端点
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"healthy"}`))
	})

	s.server = &http.Server{
		Addr:    ":9090",
		Handler: mux,
	}

	s.logger.Info("Metrics server starting", zap.String("path", s.path))

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("Metrics server error", zap.Error(err))
		}
	}()

	// 等待上下文取消
	<-ctx.Done()

	// 优雅关闭
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		s.logger.Error("Metrics server shutdown error", zap.Error(err))
		return err
	}

	s.logger.Info("Metrics server stopped")
	return nil
}

// StartOnPort 在指定端口启动指标服务器
func (s *MetricsServer) StartOnPort(ctx context.Context, port int) error {
	mux := http.NewServeMux()
	mux.Handle(s.path, promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))

	s.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}

	s.logger.Info("Metrics server starting", zap.Int("port", port))

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("Metrics server error", zap.Error(err))
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}

	return nil
}
