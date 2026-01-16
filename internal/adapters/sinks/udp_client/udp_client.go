// Package udp_client 提供 UDP Client 适配器实现
package udp_client

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Sink UDP 客户端输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	conn    *net.UDPConn
	address string
	timeout time.Duration
}

// NewSink 创建 UDP 客户端输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "UDP address is required")
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeUDPClient,
		model.ProtocolTypeUDP,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		address:         address,
		timeout:         timeout,
	}

	return sink, nil
}

// Start 启动 UDP 客户端输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("UDP client sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("address", s.address))
	return nil
}

// Stop 停止 UDP 客户端输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.GetLogger().Info("UDP client sink stopped", zap.String("sink_id", s.GetID()))

	if s.conn != nil {
		return s.conn.Close()
	}

	return nil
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

	addr, err := net.ResolveUDPAddr("udp", s.address)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrInvalidParam,
			fmt.Sprintf("failed to resolve UDP address: %s", s.address))
	}

	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrConnectFailed,
			fmt.Sprintf("failed to dial UDP: %s", s.address))
	}
	defer conn.Close()

	if s.timeout > 0 {
		conn.SetWriteDeadline(time.Now().Add(s.timeout))
	}

	_, err = conn.Write(data)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to send UDP data to %s", s.address))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent via UDP",
		zap.String("sink_id", s.GetID()),
		zap.String("address", s.address),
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
