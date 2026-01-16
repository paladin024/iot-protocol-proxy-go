// Package udp_server 提供 UDP Server 适配器实现
package udp_server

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

// Source UDP 服务器数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	conn       *net.UDPConn
	address    string
	bufferSize int
	connectMu  sync.Mutex
	running    bool
}

// NewSource 创建 UDP 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":9001"
	}
	bufferSize, _ := cfg.Config["bufferSize"].(int64)
	if bufferSize == 0 {
		bufferSize = 4096
	}

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeUDPServer,
		model.ProtocolTypeUDP,
		cfg,
		1000,
		logger,
	)

	source := &Source{
		BaseSourceAdapter: base,
		address:           address,
		bufferSize:        int(bufferSize),
		running:           false,
	}

	return source, nil
}

// Start 启动 UDP 服务器
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting UDP server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address))

	addr, err := net.ResolveUDPAddr("udp", s.address)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to resolve UDP address")
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to start UDP server")
	}

	s.conn = conn
	s.running = true

	go s.receivePackets(ctx)

	return nil
}

// Stop 停止 UDP 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping UDP server source", zap.String("source_id", s.GetID()))

	s.running = false
	if s.conn != nil {
		return s.conn.Close()
	}

	return nil
}

// receivePackets 接收数据包
func (s *Source) receivePackets(ctx context.Context) {
	buffer := make([]byte, s.bufferSize)

	for s.running {
		select {
		case <-ctx.Done():
			return
		default:
			s.conn.SetReadDeadline(time.Now().Add(1 * time.Second))

			n, remoteAddr, err := s.conn.ReadFromUDP(buffer)
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				if s.running {
					s.GetLogger().Error("Failed to read UDP packet",
						zap.String("source_id", s.GetID()),
						zap.Error(err))
				}
				continue
			}

			if n > 0 {
				data := make([]byte, n)
				copy(data, buffer[:n])

				parsed := model.NewParsedMessage()
				parsed.SourceID = s.GetID()
				parsed.SourceType = model.SourceTypeUDPServer
				parsed.Protocol = model.ProtocolTypeUDP
				parsed.Topic = remoteAddr.String()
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
				parsed.Metadata["remote_addr"] = remoteAddr.String()

				if !s.SendMessage(parsed) {
					s.GetLogger().Warn("Failed to send message to channel",
						zap.String("source_id", s.GetID()))
				}
			}
		}
	}
}
