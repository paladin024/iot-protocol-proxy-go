// Package websocket_client 提供 WebSocket Client 适配器实现
package websocket_client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Sink WebSocket 客户端输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	url          string
	dialer       *websocket.Dialer
	conn         *websocket.Conn
	connectMu    sync.Mutex
	timeout      time.Duration
	reconnect    bool
	pingInterval time.Duration
}

// NewSink 创建 WebSocket 客户端输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	url, _ := cfg.Connection["url"].(string)
	if url == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "WebSocket URL is required")
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}
	reconnect, _ := cfg.Config["reconnect"].(bool)
	pingIntervalSec, _ := cfg.Config["pingInterval"].(int64)
	pingInterval := 30 * time.Second
	if pingIntervalSec > 0 {
		pingInterval = time.Duration(pingIntervalSec) * time.Second
	}

	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeWebSocketClient,
		model.ProtocolTypeWebSocket,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		url:             url,
		dialer: &websocket.Dialer{
			HandshakeTimeout: timeout,
		},
		timeout:      timeout,
		reconnect:    reconnect,
		pingInterval: pingInterval,
	}

	return sink, nil
}

// Start 启动 WebSocket 客户端输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("WebSocket client sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url))
	return nil
}

// Stop 停止 WebSocket 客户端输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("WebSocket client sink stopped", zap.String("sink_id", s.GetID()))

	if s.conn != nil {
		return s.conn.Close()
	}

	return nil
}

// getOrCreateConn 获取或创建连接
func (s *Sink) getOrCreateConn() (*websocket.Conn, error) {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	if s.conn != nil {
		return s.conn, nil
	}

	conn, _, err := s.dialer.Dial(s.url, nil)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrConnectFailed,
			fmt.Sprintf("failed to connect to WebSocket: %s", s.url))
	}

	s.conn = conn

	if s.pingInterval > 0 {
		go s.startPing()
	}

	return conn, nil
}

// startPing 启动 ping 心跳
func (s *Sink) startPing() {
	ticker := time.NewTicker(s.pingInterval)
	defer ticker.Stop()

	for range ticker.C {
		s.connectMu.Lock()
		conn := s.conn
		s.connectMu.Unlock()

		if conn == nil {
			return
		}

		if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
			s.GetLogger().Warn("Failed to send ping",
				zap.String("sink_id", s.GetID()),
				zap.Error(err))
			s.connectMu.Lock()
			s.conn = nil
			s.connectMu.Unlock()
		}
	}
}

// Send 发送单条消息
func (s *Sink) Send(ctx context.Context, message *model.TransformedMessage) error {
	var data []byte
	if message.Data != nil {
		data = message.Data
	} else if message.Payload != nil {
		serialized, err := model.SerializePayload(message.Payload)
		if err != nil {
			s.RecordFailure(err)
			return err
		}
		data = serialized
	} else {
		s.RecordFailure(errors.NewError(errors.ErrInvalidParam, "no data in message"))
		return errors.NewError(errors.ErrInvalidParam, "message has no data")
	}

	conn, err := s.getOrCreateConn()
	if err != nil {
		s.RecordFailure(err)
		return err
	}

	if s.timeout > 0 {
		conn.SetWriteDeadline(time.Now().Add(s.timeout))
	}

	err = conn.WriteMessage(websocket.TextMessage, data)
	if err != nil {
		s.connectMu.Lock()
		s.conn = nil
		s.connectMu.Unlock()
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to send WebSocket data to %s", s.url))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent via WebSocket",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url),
		zap.Int("data_size", len(data)))

	return nil
}

// SendBatch 批量发送消息
func (s *Sink) SendBatch(ctx context.Context, messages []*model.TransformedMessage) error {
	for _, msg := range messages {
		if err := s.Send(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}
