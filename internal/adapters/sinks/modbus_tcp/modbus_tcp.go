// Package modbus_tcp 提供 ModBus TCP 输出适配器实现
package modbus_tcp

import (
	"context"
	"encoding/binary"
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

// ModBus 功能码
const (
	ModBusFuncWriteSingleCoil        = 0x05
	ModBusFuncWriteSingleRegister    = 0x06
	ModBusFuncWriteMultipleCoils     = 0x0F
	ModBusFuncWriteMultipleRegisters = 0x10
)

// Sink ModBus TCP 输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	address   string
	slaveID   byte
	conn      net.Conn
	connectMu sync.Mutex
	timeout   time.Duration
}

// NewSink 创建 ModBus TCP 输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "ModBus TCP address is required")
	}
	slaveID, _ := cfg.Config["slaveID"].(int64)
	if slaveID == 0 {
		slaveID = 1
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 10 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeModBusMaster,
		model.ProtocolTypeModBus,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		address:         address,
		slaveID:         byte(slaveID),
		timeout:         timeout,
	}

	return sink, nil
}

// Start 启动 ModBus TCP 输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("ModBus TCP sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("address", s.address))
	return nil
}

// Stop 停止 ModBus TCP 输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("ModBus TCP sink stopped", zap.String("sink_id", s.GetID()))

	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}

	return nil
}

// getOrCreateConn 获取或创建连接
func (s *Sink) getOrCreateConn() (net.Conn, error) {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	if s.conn != nil {
		return s.conn, nil
	}

	conn, err := net.DialTimeout("tcp", s.address, s.timeout)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to ModBus TCP device")
	}

	s.conn = conn
	return conn, nil
}

// Send 发送单条消息
func (s *Sink) Send(ctx context.Context, message *model.TransformedMessage) error {
	// 获取消息数据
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

	// 获取或创建连接
	conn, err := s.getOrCreateConn()
	if err != nil {
		s.RecordFailure(err)
		return err
	}

	// 从元数据获取 ModBus 参数
	slaveID := s.slaveID
	function := ModBusFuncWriteMultipleRegisters
	regAddr := uint16(0)
	if message.Metadata != nil {
		if addr, ok := message.Metadata["slave_id"]; ok {
			fmt.Sscanf(addr, "%d", &slaveID)
		}
		if addr, ok := message.Metadata["register_address"]; ok {
			fmt.Sscanf(addr, "%d", &regAddr)
		}
	}

	// 构建 ModBus 写入请求
	request := s.buildWriteRequest(slaveID, byte(function), regAddr, data)

	// 发送请求
	_, err = conn.Write(request)
	if err != nil {
		s.connectMu.Lock()
		s.conn = nil
		s.connectMu.Unlock()
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			"failed to write ModBus data")
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent via ModBus TCP",
		zap.String("sink_id", s.GetID()),
		zap.String("address", s.address),
		zap.Int("data_size", len(data)))

	return nil
}

// buildWriteRequest 构建写入请求
func (s *Sink) buildWriteRequest(slaveID, function byte, regAddr uint16, data []byte) []byte {
	request := make([]byte, 9+len(data))

	// MBAP Header
	binary.BigEndian.PutUint16(request[0:2], 0x0001) // Transaction ID
	binary.BigEndian.PutUint16(request[2:4], 0x0000) // Protocol ID
	length := uint16(6 + len(data))
	binary.BigEndian.PutUint16(request[4:6], length) // Length
	request[6] = slaveID                             // Unit ID
	request[7] = function                            // Function Code

	// PDU
	binary.BigEndian.PutUint16(request[8:10], regAddr) // Starting Address
	quantity := uint16(len(data) / 2)
	binary.BigEndian.PutUint16(request[10:12], quantity) // Quantity
	request[12] = byte(len(data))                        // Byte Count
	copy(request[13:], data)                             // Data

	return request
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
