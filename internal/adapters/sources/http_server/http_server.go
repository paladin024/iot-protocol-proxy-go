// Package http_server 提供 HTTP Server 适配器实现
package http_server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source HTTP 服务器数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	server    *http.Server
	router    *mux.Router
	address   string
	path      string
	method    string
	timeout   time.Duration
	connectMu sync.Mutex
}

// NewSource 创建 HTTP 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":8080"
	}
	path, _ := cfg.Config["path"].(string)
	if path == "" {
		path = "/webhook"
	}
	method, _ := cfg.Config["method"].(string)
	if method == "" {
		method = "POST"
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := time.Duration(timeoutSec) * time.Second

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeHTTPServer,
		model.ProtocolTypeHTTP,
		cfg,
		1000,
		logger,
	)

	router := mux.NewRouter()

	source := &Source{
		BaseSourceAdapter: base,
		server: &http.Server{
			Addr:         address,
			Handler:      router,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  60 * time.Second,
		},
		router:  router,
		address: address,
		path:    path,
		method:  method,
		timeout: timeout,
	}

	router.HandleFunc(path, source.handleRequest).Methods(method)

	return source, nil
}

// Start 启动 HTTP 服务器
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting HTTP server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address),
		zap.String("path", s.path),
		zap.String("method", s.method))

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.GetLogger().Error("HTTP server error",
				zap.String("source_id", s.GetID()),
				zap.Error(err))
		}
	}()

	return nil
}

// Stop 停止 HTTP 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping HTTP server source", zap.String("source_id", s.GetID()))

	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}

	return nil
}

// handleRequest 处理 HTTP 请求
func (s *Source) handleRequest(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		s.GetLogger().Error("Failed to read request body",
			zap.String("source_id", s.GetID()),
			zap.Error(err))
		return
	}
	defer r.Body.Close()

	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeHTTPServer
	parsed.Protocol = model.ProtocolTypeHTTP
	parsed.Topic = r.URL.Path
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = body

	if len(body) > 0 && (body[0] == '{' || body[0] == '[') {
		parsed.DataType = model.DataTypeJSON
		var payload interface{}
		if err := json.Unmarshal(body, &payload); err == nil {
			parsed.Payload = payload
		}
	}

	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["method"] = r.Method
	parsed.Metadata["content_type"] = r.Header.Get("Content-Type")
	parsed.Metadata["remote_addr"] = r.RemoteAddr
	parsed.Metadata["user_agent"] = r.Header.Get("User-Agent")

	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()))
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "success",
		"message": "Data received",
		"latency": time.Since(startTime).Milliseconds(),
	})
}
