// Package tcp_server 提供 TCP Server 适配器实现
package tcp_server

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source TCP 服务器数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	listener  net.Listener
	address   string
	timeout   time.Duration
	connectMu sync.Mutex
	running   bool
}

// NewSource 创建 TCP 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":9000"
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeTCPServer,
		model.ProtocolTypeTCP,
		cfg,
		1000,
		logger,
	)

	source := &Source{
		BaseSourceAdapter: base,
		address:           address,
		timeout:           timeout,
		running:           false,
	}

	return source, nil
}

// Start 启动 TCP 服务器
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting TCP server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address))

	listener, err := net.Listen("tcp", s.address)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to start TCP server")
	}

	s.listener = listener
	s.running = true

	go s.acceptConnections(ctx)

	return nil
}

// Stop 停止 TCP 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping TCP server source", zap.String("source_id", s.GetID()))

	s.running = false
	if s.listener != nil {
		return s.listener.Close()
	}

	return nil
}

// acceptConnections 接受连接
func (s *Source) acceptConnections(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if !s.running {
				return
			}

			conn, err := s.listener.Accept()
			if err != nil {
				if s.running {
					s.GetLogger().Error("Failed to accept connection",
						zap.String("source_id", s.GetID()),
						zap.Error(err))
				}
				continue
			}

			go s.handleConnection(conn)
		}
	}
}

// handleConnection 处理连接
func (s *Source) handleConnection(conn net.Conn) {
	defer conn.Close()

	remoteAddr := conn.RemoteAddr().String()
	s.GetLogger().Info("New TCP connection",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))

	if s.timeout > 0 {
		conn.SetDeadline(time.Now().Add(s.timeout))
	}

	buffer := make([]byte, 4096)
	for {
		n, err := conn.Read(buffer)
		if err != nil {
			if n == 0 {
				break
			}
			continue
		}

		data := make([]byte, n)
		copy(data, buffer[:n])

		parsed := model.NewParsedMessage()
		parsed.SourceID = s.GetID()
		parsed.SourceType = model.SourceTypeTCPServer
		parsed.Protocol = model.ProtocolTypeTCP
		parsed.Topic = remoteAddr
		parsed.DataType = model.DataTypeBytes
		parsed.RawData = data

		if len(data) > 0 && (data[0] == '{' || data[0] == '[') {
			parsed.DataType = model.DataTypeJSON
			var payload interface{}
			if err := json.Unmarshal(data, &payload); err == nil {
				parsed.Payload = payload
			}
		}

		if parsed.Metadata == nil {
			parsed.Metadata = make(map[string]string)
		}
		parsed.Metadata["remote_addr"] = remoteAddr

		if !s.SendMessage(parsed) {
			s.GetLogger().Warn("Failed to send message to channel",
				zap.String("source_id", s.GetID()),
				zap.String("remote_addr", remoteAddr))
		}
	}

	s.GetLogger().Info("TCP connection closed",
		zap.String("source_id", s.GetID()),
		zap.String("remote_addr", remoteAddr))
}
