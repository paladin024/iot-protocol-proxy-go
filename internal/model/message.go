package model

import (
	"time"
)

// DataType 数据类型枚举
type DataType string

const (
	DataTypeJSON   DataType = "JSON"
	DataTypeString DataType = "STRING"
	DataTypeBytes  DataType = "BYTES"
	DataTypeXML    DataType = "XML"
	DataTypeBinary DataType = "BINARY"
)

// ProtocolType 协议类型枚举
type ProtocolType string

const (
	ProtocolTypeMQTT      ProtocolType = "MQTT"
	ProtocolTypeHTTP      ProtocolType = "HTTP"
	ProtocolTypeTCP       ProtocolType = "TCP"
	ProtocolTypeUDP       ProtocolType = "UDP"
	ProtocolTypeModBus    ProtocolType = "MODBUS"
	ProtocolTypeOPCUA     ProtocolType = "OPCUA"
	ProtocolTypeWebSocket ProtocolType = "WEBSOCKET"
	ProtocolTypeKafka     ProtocolType = "KAFKA"
	ProtocolTypeAMQP      ProtocolType = "AMQP"
	ProtocolTypeRedis     ProtocolType = "REDIS"
	ProtocolTypeCoAP      ProtocolType = "COAP"
	ProtocolTypeSSE       ProtocolType = "SSE"
	ProtocolTypeInfluxDB  ProtocolType = "INFLUXDB"
	ProtocolTypeJDBC      ProtocolType = "JDBC"
	ProtocolTypeZigbee    ProtocolType = "ZIGBEE"
	ProtocolTypeBLE       ProtocolType = "BLE"
	ProtocolTypeAliyun    ProtocolType = "ALIYUN"
	ProtocolTypeTencent   ProtocolType = "TENCENT"
)

// SourceType 数据源类型枚举
type SourceType string

const (
	// Source 类型
	SourceTypeMQTTClient        SourceType = "MQTT_CLIENT"
	SourceTypeHTTPServer        SourceType = "HTTP_SERVER"
	SourceTypeTCPServer         SourceType = "TCP_SERVER"
	SourceTypeUDPServer         SourceType = "UDP_SERVER"
	SourceTypeWebSocketServer   SourceType = "WEBSOCKET_SERVER"
	SourceTypeKafkaConsumer     SourceType = "KAFKA_CONSUMER"
	SourceTypeAMQPConsumer      SourceType = "AMQP_CONSUMER"
	SourceTypeRedisSubscribe    SourceType = "REDIS_SUBSCRIBE"
	SourceTypeRedisStream       SourceType = "REDIS_STREAM"
	SourceTypeModBusMaster      SourceType = "MODBUS_MASTER"
	SourceTypeOPCUAClient       SourceType = "OPCUA_CLIENT"
	SourceTypeCoAPServer        SourceType = "COAP_SERVER"
	SourceTypeSSEServer         SourceType = "SSE_SERVER"
	SourceTypeBLEScanner        SourceType = "BLE_SCANNER"
	SourceTypeZigbeeCoordinator SourceType = "ZIGBEE_COORDINATOR"
	SourceTypeJDBCSource        SourceType = "JDBC_SOURCE"

	// Sink 类型
	SourceTypeMQTTPublisher   SourceType = "MQTT_PUBLISHER"
	SourceTypeHTTPClient      SourceType = "HTTP_CLIENT"
	SourceTypeKafkaProducer   SourceType = "KAFKA_PRODUCER"
	SourceTypeAMQPProducer    SourceType = "AMQP_PRODUCER"
	SourceTypeRedisPublish    SourceType = "REDIS_PUBLISH"
	SourceTypeWebSocketClient SourceType = "WEBSOCKET_CLIENT"
	SourceTypeTCPClient       SourceType = "TCP_CLIENT"
	SourceTypeUDPClient       SourceType = "UDP_CLIENT"
	SourceTypeCoAPClient      SourceType = "COAP_CLIENT"
	SourceTypeSSEClient       SourceType = "SSE_CLIENT"
	SourceTypeInfluxDB        SourceType = "INFLUXDB"
	SourceTypeJDBCSink        SourceType = "JDBC_SINK"
	SourceTypeAliyunIoT       SourceType = "ALIYUN_IOT"
	SourceTypeTencentIoT      SourceType = "TENCENT_IOT"
)

// Message 基础消息接口
type Message interface {
	// GetTimestamp 获取消息时间戳
	GetTimestamp() time.Time

	// GetDataType 获取数据类型
	GetDataType() DataType

	// GetData 获取原始数据
	GetData() []byte

	// GetMetadata 获取元数据
	GetMetadata() map[string]string

	// SetMetadata 设置元数据
	SetMetadata(key, value string)
}

// BaseMessage 基础消息实现
type BaseMessage struct {
	Timestamp time.Time         `json:"timestamp"`
	DataType  DataType          `json:"dataType"`
	Data      []byte            `json:"data"`
	Metadata  map[string]string `json:"metadata"`
}

// NewBaseMessage 创建基础消息
func NewBaseMessage(dataType DataType, data []byte) *BaseMessage {
	return &BaseMessage{
		Timestamp: time.Now(),
		DataType:  dataType,
		Data:      data,
		Metadata:  make(map[string]string),
	}
}

// GetTimestamp 获取消息时间戳
func (m *BaseMessage) GetTimestamp() time.Time {
	return m.Timestamp
}

// GetDataType 获取数据类型
func (m *BaseMessage) GetDataType() DataType {
	return m.DataType
}

// GetData 获取原始数据
func (m *BaseMessage) GetData() []byte {
	return m.Data
}

// GetMetadata 获取元数据
func (m *BaseMessage) GetMetadata() map[string]string {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	return m.Metadata
}

// SetMetadata 设置元数据
func (m *BaseMessage) SetMetadata(key, value string) {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	m.Metadata[key] = value
}

// MessageBuilder 消息构建器
type MessageBuilder struct {
	message *BaseMessage
}

// NewMessageBuilder 创建消息构建器
func NewMessageBuilder() *MessageBuilder {
	return &MessageBuilder{
		message: &BaseMessage{
			Timestamp: time.Now(),
			Metadata:  make(map[string]string),
		},
	}
}

// SetDataType 设置数据类型
func (b *MessageBuilder) SetDataType(dataType DataType) *MessageBuilder {
	b.message.DataType = dataType
	return b
}

// SetData 设置原始数据
func (b *MessageBuilder) SetData(data []byte) *MessageBuilder {
	b.message.Data = data
	return b
}

// SetTimestamp 设置时间戳
func (b *MessageBuilder) SetTimestamp(ts time.Time) *MessageBuilder {
	b.message.Timestamp = ts
	return b
}

// AddMetadata 添加元数据
func (b *MessageBuilder) AddMetadata(key, value string) *MessageBuilder {
	b.message.Metadata[key] = value
	return b
}

// SetMetadata 设置所有元数据
func (b *MessageBuilder) SetMetadata(metadata map[string]string) *MessageBuilder {
	b.message.Metadata = metadata
	return b
}

// Build 构建消息
func (b *MessageBuilder) Build() Message {
	return b.message
}
