// Package modbus_tcp_master 提供 ModBus TCP 主站数据源适配器实现
package modbus_tcp_master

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

// ModBus 协议常量
const (
	ModBusTCPDefaultPort = "502"
	ModBusMaxRegisters   = 125
	ModBusMaxCoils       = 2000
)

// ModBus 功能码
const (
	ModBusFuncReadCoils              = 0x01
	ModBusFuncReadDiscreteInputs     = 0x02
	ModBusFuncReadHoldingRegisters   = 0x03
	ModBusFuncReadInputRegisters     = 0x04
	ModBusFuncWriteSingleCoil        = 0x05
	ModBusFuncWriteSingleRegister    = 0x06
	ModBusFuncWriteMultipleCoils     = 0x0F
	ModBusFuncWriteMultipleRegisters = 0x10
)

// Source ModBus TCP 主站数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	address   string
	slaveID   byte
	function  byte
	regAddr   uint16
	quantity  uint16
	interval  time.Duration
	conn      net.Conn
	running   bool
	connectMu sync.Mutex
}

// NewSource 创建 ModBus TCP 主站数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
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
	function, _ := cfg.Config["function"].(int64)
	if function == 0 {
		function = ModBusFuncReadHoldingRegisters
	}
	regAddr, _ := cfg.Config["address"].(int64)
	quantity, _ := cfg.Config["quantity"].(int64)
	if quantity == 0 {
		quantity = 10
	}
	intervalSec, _ := cfg.Config["interval"].(int64)
	interval := 5 * time.Second
	if intervalSec > 0 {
		interval = time.Duration(intervalSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeModBusMaster,
		model.ProtocolTypeModBus,
		cfg,
		1000,
		logger,
	)

	source := &Source{
		BaseSourceAdapter: base,
		address:           address,
		slaveID:           byte(slaveID),
		function:          byte(function),
		regAddr:           uint16(regAddr),
		quantity:          uint16(quantity),
		interval:          interval,
		running:           false,
	}

	return source, nil
}

// Start 启动 ModBus TCP 主站
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting ModBus TCP master",
		zap.String("source_id", s.GetID()),
		zap.String("address", s.address))

	s.running = true

	// 启动轮询
	go s.poll(ctx)

	return nil
}

// Stop 停止 ModBus TCP 主站
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping ModBus TCP master", zap.String("source_id", s.GetID()))

	s.running = false

	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}

	return nil
}

// poll 轮询 ModBus 设备
func (s *Source) poll(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for s.running {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.readData(); err != nil {
				s.GetLogger().Error("Failed to read ModBus data",
					zap.String("source_id", s.GetID()),
					zap.Error(err))
			}
		}
	}
}

// readData 读取 ModBus 数据
func (s *Source) readData() error {
	// 连接到设备
	if s.conn == nil {
		conn, err := net.DialTimeout("tcp", s.address, 10*time.Second)
		if err != nil {
			return errors.Wrap(err, errors.ErrConnectFailed,
				"failed to connect to ModBus TCP device")
		}
		s.conn = conn
	}

	// 构建 ModBus TCP 请求
	// MBAP Header (7 bytes) + PDU
	request := s.buildModBusRequest()

	// 发送请求
	if _, err := s.conn.Write(request); err != nil {
		s.conn.Close()
		s.conn = nil
		return errors.Wrap(err, errors.ErrDisconnected,
			"failed to write ModBus request")
	}

	// 设置读取超时
	s.conn.SetReadDeadline(time.Now().Add(10 * time.Second))

	// 读取响应
	response := make([]byte, 256)
	n, err := s.conn.Read(response)
	if err != nil {
		s.conn.Close()
		s.conn = nil
		return errors.Wrap(err, errors.ErrDisconnected,
			"failed to read ModBus response")
	}

	// 处理响应数据
	s.handleResponse(response[:n])

	return nil
}

// buildModbusRequest 构建 ModBus 请求
func (s *Source) buildModBusRequest() []byte {
	// ModBus TCP MBAP Header (7 bytes)
	request := make([]byte, 12)

	// Transaction ID (2 bytes)
	binary.BigEndian.PutUint16(request[0:2], 0x0001)

	// Protocol ID (2 bytes) - 0 for ModBus
	binary.BigEndian.PutUint16(request[2:4], 0x0000)

	// Length (2 bytes) - 字节数 (单元标识符 + PDU)
	binary.BigEndian.PutUint16(request[4:6], 0x0006)

	// Unit ID (1 byte) - 从站地址
	request[6] = s.slaveID

	// Function Code (1 byte)
	request[7] = s.function

	// Starting Address (2 bytes)
	binary.BigEndian.PutUint16(request[8:10], s.regAddr)

	// Quantity of registers (2 bytes)
	binary.BigEndian.PutUint16(request[10:12], s.quantity)

	return request
}

// handleResponse 处理 ModBus 响应
func (s *Source) handleResponse(data []byte) {
	if len(data) < 9 {
		s.GetLogger().Warn("Invalid ModBus response length",
			zap.String("source_id", s.GetID()),
			zap.Int("length", len(data)))
		return
	}

	// 跳过 MBAP Header (7 bytes) + Function Code (1 byte)
	dataStart := 8
	byteCount := int(data[7])

	if len(data) < dataStart+byteCount {
		s.GetLogger().Warn("ModBus response too short",
			zap.String("source_id", s.GetID()),
			zap.Int("expected", dataStart+byteCount),
			zap.Int("actual", len(data)))
		return
	}

	payload := data[dataStart : dataStart+byteCount]

	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeModBusMaster
	parsed.Protocol = model.ProtocolTypeModBus
	parsed.Topic = fmt.Sprintf("modbus://%s/%d", s.address, s.slaveID)
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = payload

	// 添加 ModBus 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["address"] = s.address
	parsed.Metadata["slave_id"] = fmt.Sprintf("%d", s.slaveID)
	parsed.Metadata["function"] = fmt.Sprintf("%d", s.function)
	parsed.Metadata["register_address"] = fmt.Sprintf("%d", s.regAddr)
	parsed.Metadata["quantity"] = fmt.Sprintf("%d", s.quantity)
	parsed.Metadata["byte_count"] = fmt.Sprintf("%d", byteCount)

	// 发送到消息通道
	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()))
	}
}
