package model

import (
	"time"
)

// TransformedMessage 转换后的消息
type TransformedMessage struct {
	// 基础信息
	SourceID   string       `json:"sourceId"`
	SourceType SourceType   `json:"sourceType"`
	Protocol   ProtocolType `json:"protocol"`
	Timestamp  time.Time    `json:"timestamp"`

	// 转换后的数据
	DataType DataType    `json:"dataType"`
	Payload  interface{} `json:"payload"`
	Data     []byte      `json:"data,omitempty"`

	// 目标信息
	Targets []string `json:"targets,omitempty"`

	// 元数据
	Metadata map[string]string `json:"metadata"`

	// 转换信息
	Transforms []TransformInfo `json:"transforms,omitempty"`
}

// TransformInfo 转换信息
type TransformInfo struct {
	Type      string                 `json:"type"`
	Config    map[string]interface{} `json:"config,omitempty"`
	Timestamp time.Time              `json:"timestamp"`
	Success   bool                   `json:"success"`
	Error     string                 `json:"error,omitempty"`
}

// NewTransformedMessage 创建转换后的消息
func NewTransformedMessage() *TransformedMessage {
	return &TransformedMessage{
		Timestamp:  time.Now(),
		Metadata:   make(map[string]string),
		Transforms: make([]TransformInfo, 0),
		Targets:    make([]string, 0),
	}
}

// GetTimestamp 获取消息时间戳
func (m *TransformedMessage) GetTimestamp() time.Time {
	return m.Timestamp
}

// GetDataType 获取数据类型
func (m *TransformedMessage) GetDataType() DataType {
	return m.DataType
}

// GetData 获取原始数据
func (m *TransformedMessage) GetData() []byte {
	return m.Data
}

// GetMetadata 获取元数据
func (m *TransformedMessage) GetMetadata() map[string]string {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	return m.Metadata
}

// SetMetadata 设置元数据
func (m *TransformedMessage) SetMetadata(key, value string) {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	m.Metadata[key] = value
}

// AddTransform 添加转换信息
func (m *TransformedMessage) AddTransform(transformType string, config map[string]interface{}, success bool, errMsg string) {
	m.Transforms = append(m.Transforms, TransformInfo{
		Type:      transformType,
		Config:    config,
		Timestamp: time.Now(),
		Success:   success,
		Error:     errMsg,
	})
}

// AddTarget 添加目标
func (m *TransformedMessage) AddTarget(target string) {
	m.Targets = append(m.Targets, target)
}

// HasTransforms 检查是否有转换记录
func (m *TransformedMessage) HasTransforms() bool {
	return len(m.Transforms) > 0
}

// IsTransformSuccessful 检查所有转换是否成功
func (m *TransformedMessage) IsTransformSuccessful() bool {
	for _, t := range m.Transforms {
		if !t.Success {
			return false
		}
	}
	return true
}

// TransformedMessageBuilder 转换后消息构建器
type TransformedMessageBuilder struct {
	message *TransformedMessage
}

// NewTransformedMessageBuilder 创建转换后消息构建器
func NewTransformedMessageBuilder() *TransformedMessageBuilder {
	return &TransformedMessageBuilder{
		message: NewTransformedMessage(),
	}
}

// SetSourceID 设置源ID
func (b *TransformedMessageBuilder) SetSourceID(sourceID string) *TransformedMessageBuilder {
	b.message.SourceID = sourceID
	return b
}

// SetSourceType 设置源类型
func (b *TransformedMessageBuilder) SetSourceType(sourceType SourceType) *TransformedMessageBuilder {
	b.message.SourceType = sourceType
	return b
}

// SetProtocol 设置协议类型
func (b *TransformedMessageBuilder) SetProtocol(protocol ProtocolType) *TransformedMessageBuilder {
	b.message.Protocol = protocol
	return b
}

// SetDataType 设置数据类型
func (b *TransformedMessageBuilder) SetDataType(dataType DataType) *TransformedMessageBuilder {
	b.message.DataType = dataType
	return b
}

// SetPayload 设置Payload
func (b *TransformedMessageBuilder) SetPayload(payload interface{}) *TransformedMessageBuilder {
	b.message.Payload = payload
	return b
}

// SetData 设置数据
func (b *TransformedMessageBuilder) SetData(data []byte) *TransformedMessageBuilder {
	b.message.Data = data
	return b
}

// SetTargets 设置目标列表
func (b *TransformedMessageBuilder) SetTargets(targets []string) *TransformedMessageBuilder {
	b.message.Targets = targets
	return b
}

// AddTarget 添加目标
func (b *TransformedMessageBuilder) AddTarget(target string) *TransformedMessageBuilder {
	b.message.Targets = append(b.message.Targets, target)
	return b
}

// SetMetadata 设置所有元数据
func (b *TransformedMessageBuilder) SetMetadata(metadata map[string]string) *TransformedMessageBuilder {
	b.message.Metadata = metadata
	return b
}

// AddMetadata 添加元数据
func (b *TransformedMessageBuilder) AddMetadata(key, value string) *TransformedMessageBuilder {
	b.message.Metadata[key] = value
	return b
}

// SetTransforms 设置转换信息
func (b *TransformedMessageBuilder) SetTransforms(transforms []TransformInfo) *TransformedMessageBuilder {
	b.message.Transforms = transforms
	return b
}

// AddTransform 添加转换信息
func (b *TransformedMessageBuilder) AddTransform(transformType string, config map[string]interface{}, success bool, errMsg string) *TransformedMessageBuilder {
	b.message.AddTransform(transformType, config, success, errMsg)
	return b
}

// SetTimestamp 设置时间戳
func (b *TransformedMessageBuilder) SetTimestamp(ts time.Time) *TransformedMessageBuilder {
	b.message.Timestamp = ts
	return b
}

// Build 构建转换后的消息
func (b *TransformedMessageBuilder) Build() *TransformedMessage {
	return b.message
}

// FromParsedMessage 从解析后的消息创建转换后消息
func (b *TransformedMessageBuilder) FromParsedMessage(pm *ParsedMessage) *TransformedMessageBuilder {
	b.message.SourceID = pm.SourceID
	b.message.SourceType = pm.SourceType
	b.message.Protocol = pm.Protocol
	b.message.Timestamp = pm.Timestamp
	b.message.DataType = pm.DataType
	b.message.Payload = pm.Payload
	b.message.Data = pm.RawData

	// 复制元数据
	for k, v := range pm.Metadata {
		b.message.Metadata[k] = v
	}

	return b
}
