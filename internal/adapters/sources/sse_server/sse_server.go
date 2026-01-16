// Package sse_server 提供 SSE Server 适配器实现
package sse_server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source SSE 服务器数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	server    *http.Server
	address   string
	path      string
	clients   map[chan *model.ParsedMessage]bool
	clientsMu sync.RWMutex
	timeout   time.Duration
	running   bool
}

// NewSource 创建 SSE 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":8082"
	}
	path, _ := cfg.Config["path"].(string)
	if path == "" {
		path = "/events"
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeHTTPServer,
		model.ProtocolTypeHTTP,
		cfg,
		1000,
		logger,
	)

	mux := http.NewServeMux()

	source := &Source{
		BaseSourceAdapter: base,
		server: &http.Server{
			Addr:         address,
			Handler:      mux,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  60 * time.Second,
		},
		path:    path,
		timeout: timeout,
		clients: make(map[chan *model.ParsedMessage]bool),
		running: false,
	}

	mux.HandleFunc(path, source.handleSSE)

	return source, nil
}

// Start 启动 SSE 服务器
func (s *Source) Start(ctx context.Context) error {
	s.GetLogger().Info("Starting SSE server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address),
		zap.String("path", s.path))

	s.running = true

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.GetLogger().Error("SSE server error",
				zap.String("source_id", s.GetID()),
				zap.Error(err))
		}
	}()

	return nil
}

// Stop 停止 SSE 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.GetLogger().Info("Stopping SSE server source", zap.String("source_id", s.GetID()))

	s.running = false

	s.clientsMu.Lock()
	for ch := range s.clients {
		close(ch)
	}
	s.clients = make(map[chan *model.ParsedMessage]bool)
	s.clientsMu.Unlock()

	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}

	return nil
}

// handleSSE 处理 SSE 连接
func (s *Source) handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	clientChan := make(chan *model.ParsedMessage, 100)

	s.clientsMu.Lock()
	s.clients[clientChan] = true
	s.clientsMu.Unlock()

	remoteAddr := r.RemoteAddr
	s.GetLogger().Info("New SSE connection",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))

	fmt.Fprintf(w, "event: connected\ndata: {\"status\":\"connected\",\"time\":\"%s\"}\n\n", time.Now().Format(time.RFC3339))
	flusher.Flush()

	ctx := r.Context()

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case msg, ok := <-clientChan:
			if !ok {
				break loop
			}
			s.sendSSEMessage(w, msg)
			flusher.Flush()
		}
	}

	s.clientsMu.Lock()
	delete(s.clients, clientChan)
	s.clientsMu.Unlock()

	close(clientChan)

	s.GetLogger().Info("SSE connection closed",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))
}

// sendSSEMessage 发送 SSE 消息
func (s *Source) sendSSEMessage(w http.ResponseWriter, msg *model.ParsedMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		s.GetLogger().Error("Failed to marshal SSE message",
			zap.String("source_id", s.GetID()),
			zap.Error(err))
		return
	}

	fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
}

// BroadcastToClients 广播消息到所有 SSE 客户端
func (s *Source) BroadcastToClients(msg *model.ParsedMessage) {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()

	for clientChan := range s.clients {
		select {
		case clientChan <- msg:
		default:
		}
	}
}
