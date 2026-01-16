package model

import (
	"encoding/json"
	"time"
)

// ParsedMessage 解析后的消息
type ParsedMessage struct {
	// 基础信息
	SourceID   string       `json:"sourceId"`
	SourceType SourceType   `json:"sourceType"`
	Protocol   ProtocolType `json:"protocol"`
	Timestamp  time.Time    `json:"timestamp"`

	// 数据内容
	DataType DataType    `json:"dataType"`
	Payload  interface{} `json:"payload"`
	RawData  []byte      `json:"rawData,omitempty"`

	// 路由信息
	Topic     string `json:"topic,omitempty"`
	QoS       int    `json:"qos,omitempty"`
	MessageID string `json:"messageId,omitempty"`

	// 元数据
	Metadata map[string]string `json:"metadata"`

	// 扩展字段（用于存储协议特定的信息）
	Extensions map[string]interface{} `json:"extensions,omitempty"`
}

// NewParsedMessage 创建解析后的消息
func NewParsedMessage() *ParsedMessage {
	return &ParsedMessage{
		Timestamp:  time.Now(),
		Metadata:   make(map[string]string),
		Extensions: make(map[string]interface{}),
	}
}

// GetTimestamp 获取消息时间戳
func (m *ParsedMessage) GetTimestamp() time.Time {
	return m.Timestamp
}

// GetDataType 获取数据类型
func (m *ParsedMessage) GetDataType() DataType {
	return m.DataType
}

// GetData 获取原始数据
func (m *ParsedMessage) GetData() []byte {
	return m.RawData
}

// GetMetadata 获取元数据
func (m *ParsedMessage) GetMetadata() map[string]string {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	return m.Metadata
}

// SetMetadata 设置元数据
func (m *ParsedMessage) SetMetadata(key, value string) {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	m.Metadata[key] = value
}

// GetPayloadAsMap 获取Payload为Map格式
func (m *ParsedMessage) GetPayloadAsMap() (map[string]interface{}, error) {
	if m.Payload == nil {
		return make(map[string]interface{}), nil
	}

	if payloadMap, ok := m.Payload.(map[string]interface{}); ok {
		return payloadMap, nil
	}

	// 尝试从JSON字节数组解析
	if len(m.RawData) > 0 && m.DataType == DataTypeJSON {
		var result map[string]interface{}
		if err := json.Unmarshal(m.RawData, &result); err != nil {
			return nil, err
		}
		m.Payload = result
		return result, nil
	}

	return nil, ErrInvalidPayloadType
}

// GetPayloadString 获取Payload为字符串
func (m *ParsedMessage) GetPayloadString() string {
	if str, ok := m.Payload.(string); ok {
		return str
	}
	if len(m.RawData) > 0 {
		return string(m.RawData)
	}
	return ""
}

// GetExtension 获取扩展字段
func (m *ParsedMessage) GetExtension(key string) (interface{}, bool) {
	if m.Extensions == nil {
		return nil, false
	}
	val, ok := m.Extensions[key]
	return val, ok
}

// SetExtension 设置扩展字段
func (m *ParsedMessage) SetExtension(key string, value interface{}) {
	if m.Extensions == nil {
		m.Extensions = make(map[string]interface{})
	}
	m.Extensions[key] = value
}

// ParsedMessageBuilder 解析后消息构建器
type ParsedMessageBuilder struct {
	message *ParsedMessage
}

// NewParsedMessageBuilder 创建解析后消息构建器
func NewParsedMessageBuilder() *ParsedMessageBuilder {
	return &ParsedMessageBuilder{
		message: NewParsedMessage(),
	}
}

// SetSourceID 设置源ID
func (b *ParsedMessageBuilder) SetSourceID(sourceID string) *ParsedMessageBuilder {
	b.message.SourceID = sourceID
	return b
}

// SetSourceType 设置源类型
func (b *ParsedMessageBuilder) SetSourceType(sourceType SourceType) *ParsedMessageBuilder {
	b.message.SourceType = sourceType
	return b
}

// SetProtocol 设置协议类型
func (b *ParsedMessageBuilder) SetProtocol(protocol ProtocolType) *ParsedMessageBuilder {
	b.message.Protocol = protocol
	return b
}

// SetDataType 设置数据类型
func (b *ParsedMessageBuilder) SetDataType(dataType DataType) *ParsedMessageBuilder {
	b.message.DataType = dataType
	return b
}

// SetPayload 设置Payload
func (b *ParsedMessageBuilder) SetPayload(payload interface{}) *ParsedMessageBuilder {
	b.message.Payload = payload
	return b
}

// SetJSONData 设置JSON数据（自动序列化为[]byte）
func (b *ParsedMessageBuilder) SetJSONData(data interface{}) *ParsedMessageBuilder {
	b.message.DataType = DataTypeJSON
	b.message.Payload = data
	if bytes, err := json.Marshal(data); err == nil {
		b.message.RawData = bytes
	}
	return b
}

// SetRawData 设置原始数据
func (b *ParsedMessageBuilder) SetRawData(data []byte) *ParsedMessageBuilder {
	b.message.RawData = data
	return b
}

// SetTopic 设置主题
func (b *ParsedMessageBuilder) SetTopic(topic string) *ParsedMessageBuilder {
	b.message.Topic = topic
	return b
}

// SetQoS 设置QoS
func (b *ParsedMessageBuilder) SetQoS(qos int) *ParsedMessageBuilder {
	b.message.QoS = qos
	return b
}

// SetMessageID 设置消息ID
func (b *ParsedMessageBuilder) SetMessageID(messageID string) *ParsedMessageBuilder {
	b.message.MessageID = messageID
	return b
}

// AddMetadata 添加元数据
func (b *ParsedMessageBuilder) AddMetadata(key, value string) *ParsedMessageBuilder {
	b.message.Metadata[key] = value
	return b
}

// SetMetadata 设置所有元数据
func (b *ParsedMessageBuilder) SetMetadata(metadata map[string]string) *ParsedMessageBuilder {
	b.message.Metadata = metadata
	return b
}

// SetExtension 设置扩展字段
func (b *ParsedMessageBuilder) SetExtension(key string, value interface{}) *ParsedMessageBuilder {
	b.message.Extensions[key] = value
	return b
}

// SetTimestamp 设置时间戳
func (b *ParsedMessageBuilder) SetTimestamp(ts time.Time) *ParsedMessageBuilder {
	b.message.Timestamp = ts
	return b
}

// Build 构建解析后的消息
func (b *ParsedMessageBuilder) Build() *ParsedMessage {
	return b.message
}

var (
	// ErrInvalidPayloadType 无效的Payload类型
	ErrInvalidPayloadType = NewErrorWithType("invalid payload type")
)

// NewErrorWithType 创建带类型的错误（辅助函数）
func NewErrorWithType(msg string) error {
	return &TypeError{msg: msg}
}

type TypeError struct {
	msg string
}

func (e *TypeError) Error() string {
	return e.msg
}
