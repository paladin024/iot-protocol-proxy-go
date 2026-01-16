// Package websocket_server 提供 WebSocket Server 适配器实现
package websocket_server

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// WebSocketUpgrader WebSocket 升级器
var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // 允许所有来源，生产环境应该验证
	},
}

// Source WebSocket 服务器数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	server    *http.Server
	router    *mux.Router
	address   string
	path      string
	timeout   time.Duration
	clients   map[*websocket.Conn]bool
	clientsMu sync.RWMutex
	connectMu sync.Mutex
	running   bool
}

// NewSource 创建 WebSocket 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":8081"
	}
	path, _ := cfg.Config["path"].(string)
	if path == "" {
		path = "/ws"
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeWebSocketServer,
		model.ProtocolTypeWebSocket,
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
		timeout: timeout,
		clients: make(map[*websocket.Conn]bool),
		running: false,
	}

	router.HandleFunc(path, source.handleConnection)

	return source, nil
}

// Start 启动 WebSocket 服务器
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting WebSocket server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address),
		zap.String("path", s.path))

	s.running = true

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.GetLogger().Error("WebSocket server error",
				zap.String("source_id", s.GetID()),
				zap.Error(err))
		}
	}()

	return nil
}

// Stop 停止 WebSocket 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping WebSocket server source", zap.String("source_id", s.GetID()))

	s.running = false

	s.clientsMu.Lock()
	for conn := range s.clients {
		conn.Close()
	}
	s.clientsMu.Unlock()

	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := s.server.Shutdown(shutdownCtx); err != nil {
		return err
	}

	return nil
}

// handleConnection 处理 WebSocket 连接
func (s *Source) handleConnection(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.GetLogger().Error("Failed to upgrade WebSocket connection",
			zap.String("source_id", s.GetID()),
			zap.Error(err))
		return
	}

	s.clientsMu.Lock()
	s.clients[conn] = true
	s.clientsMu.Unlock()

	remoteAddr := conn.RemoteAddr().String()
	s.GetLogger().Info("New WebSocket connection",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))

	if s.timeout > 0 {
		conn.SetReadDeadline(time.Now().Add(s.timeout))
	}

	go s.handleConnectionMessages(conn, remoteAddr)
}

// handleConnectionMessages 处理连接消息
func (s *Source) handleConnectionMessages(conn *websocket.Conn, remoteAddr string) {
	defer func() {
		s.clientsMu.Lock()
		delete(s.clients, conn)
		s.clientsMu.Unlock()
		conn.Close()
	}()

	for {
		messageType, data, err := conn.ReadMessage()
		if err != nil {
			if s.running {
				s.GetLogger().Debug("WebSocket connection closed",
					zap.String("source_id", s.GetID()),
					zap.String("remote_addr", remoteAddr),
					zap.Error(err))
			}
			break
		}

		parsed := model.NewParsedMessage()
		parsed.SourceID = s.GetID()
		parsed.SourceType = model.SourceTypeWebSocketServer
		parsed.Protocol = model.ProtocolTypeWebSocket
		parsed.Topic = remoteAddr
		parsed.DataType = model.DataTypeBytes
		parsed.RawData = data

		if parsed.Metadata == nil {
			parsed.Metadata = make(map[string]string)
		}
		parsed.Metadata["message_type"] = messageTypeToString(messageType)
		parsed.Metadata["remote_addr"] = remoteAddr

		if len(data) > 0 && (data[0] == '{' || data[0] == '[') {
			parsed.DataType = model.DataTypeJSON
			var payload interface{}
			if err := json.Unmarshal(data, &payload); err == nil {
				parsed.Payload = payload
			}
		}

		if !s.SendMessage(parsed) {
			s.GetLogger().Warn("Failed to send message to channel",
				zap.String("source_id", s.GetID()),
				zap.String("remote_addr", remoteAddr))
		}
	}

	s.GetLogger().Info("WebSocket connection closed",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))
}

// messageTypeToString 消息类型转字符串
func messageTypeToString(messageType int) string {
	switch messageType {
	case websocket.TextMessage:
		return "text"
	case websocket.BinaryMessage:
		return "binary"
	case websocket.CloseMessage:
		return "close"
	case websocket.PingMessage:
		return "ping"
	case websocket.PongMessage:
		return "pong"
	default:
		return "unknown"
	}
}
