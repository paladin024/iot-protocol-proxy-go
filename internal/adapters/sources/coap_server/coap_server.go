// Package coap_server 提供 CoAP Server 适配器实现
package coap_server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

const (
	CoAPPort          = "5683"
	CoAPMaxPacketSize = 1152
)

// Source CoAP 服务器数据源适配器（简化版 UDP 实现）
type Source struct {
	*sdk.BaseSourceAdapter
	address   string
	conn      *net.UDPConn
	timeout   time.Duration
	connectMu sync.Mutex
	running   bool
}

// NewSource 创建 CoAP 服务器数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = ":" + CoAPPort
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeCoAPServer,
		model.ProtocolTypeCoAP,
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

// Start 启动 CoAP 服务器
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting CoAP server source",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address))

	addr, err := net.ResolveUDPAddr("udp", s.address)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to resolve CoAP address")
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to start CoAP server")
	}

	s.conn = conn
	s.running = true

	go s.receivePackets(ctx)

	return nil
}

// Stop 停止 CoAP 服务器
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping CoAP server source", zap.String("source_id", s.GetID()))

	s.running = false

	if s.conn != nil {
		s.conn.Close()
	}

	return nil
}

// receivePackets 接收数据包
func (s *Source) receivePackets(ctx context.Context) {
	buffer := make([]byte, CoAPMaxPacketSize)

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
					s.GetLogger().Error("Failed to read CoAP packet",
						zap.String("source_id", s.GetID()),
						zap.Error(err))
				}
				continue
			}

			if n > 0 {
				s.handlePacket(buffer[:n], remoteAddr)
			}
		}
	}
}

// handlePacket 处理 CoAP 数据包
func (s *Source) handlePacket(data []byte, remoteAddr *net.UDPAddr) {
	remoteAddrStr := remoteAddr.String()

	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeCoAPServer
	parsed.Protocol = model.ProtocolTypeCoAP
	parsed.Topic = remoteAddrStr
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = data

	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["remote_addr"] = remoteAddrStr
	parsed.Metadata["packet_size"] = fmt.Sprintf("%d", len(data))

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
			zap.String("remote_addr", remoteAddrStr))
	}
}
