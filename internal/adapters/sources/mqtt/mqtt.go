// Package mqtt 提供 MQTT 协议适配器实现
package mqtt

import (
	"context"
	"fmt"
	"sync"

	"github.com/eclipse/paho.mqtt.golang"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source MQTT 数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	client        mqtt.Client
	topic         string
	qos           byte
	autoReconnect bool
	connectMu     sync.Mutex
}

// NewSource 创建 MQTT 数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	broker, _ := cfg.Connection["broker"].(string)
	clientID, _ := cfg.Connection["clientID"].(string)
	username, _ := cfg.Connection["username"].(string)
	password, _ := cfg.Connection["password"].(string)
	topic, _ := cfg.Config["topic"].(string)
	qosInt, _ := cfg.Config["qos"].(int64)
	autoReconnect, _ := cfg.Config["autoReconnect"].(bool)

	if broker == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "MQTT broker address is required")
	}
	if topic == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "MQTT topic is required")
	}

	if clientID == "" {
		clientID = fmt.Sprintf("iot-proxy-source-%s", cfg.ID)
	}

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeMQTTClient,
		model.ProtocolTypeMQTT,
		cfg,
		1000, // 消息缓冲区大小
		logger,
	)

	source := &Source{
		BaseSourceAdapter: base,
		topic:             topic,
		qos:               byte(qosInt),
		autoReconnect:     autoReconnect,
	}

	// 配置 MQTT 客户端选项
	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(clientID)
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetAutoReconnect(autoReconnect)
	opts.SetOnConnectHandler(source.onConnect)
	opts.SetConnectionLostHandler(source.onConnectionLost)
	opts.SetReconnectingHandler(source.onReconnecting)

	// 设置消息处理器
	opts.SetDefaultPublishHandler(func(c mqtt.Client, msg mqtt.Message) {
		source.handleMessage(msg)
	})

	source.client = mqtt.NewClient(opts)

	return source, nil
}

// Start 启动 MQTT 数据源
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting MQTT source",
		zap.String("source_id", s.GetID()),
		zap.String("topic", s.topic))

	if token := s.client.Connect(); token.Wait() && token.Error() != nil {
		return errors.Wrap(token.Error(), errors.ErrConnectFailed,
			"failed to connect to MQTT broker")
	}

	return nil
}

// Stop 停止 MQTT 数据源
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping MQTT source", zap.String("source_id", s.GetID()))

	if s.client.IsConnected() {
		if token := s.client.Unsubscribe(s.topic); token.Wait() && token.Error() != nil {
			s.GetLogger().Warn("Failed to unsubscribe",
				zap.String("topic", s.topic),
				zap.Error(token.Error()))
		}
		s.client.Disconnect(250)
	}

	return nil
}

// onConnect 连接成功回调
func (s *Source) onConnect(client mqtt.Client) {
	s.GetLogger().Info("MQTT connected",
		zap.String("source_id", s.GetID()),
		zap.String("topic", s.topic))

	if token := client.Subscribe(s.topic, s.qos, nil); token.Wait() && token.Error() != nil {
		s.GetLogger().Error("Failed to subscribe",
			zap.String("topic", s.topic),
			zap.Error(token.Error()))
	}
}

// onConnectionLost 连接丢失回调
func (s *Source) onConnectionLost(client mqtt.Client, err error) {
	s.GetLogger().Error("MQTT connection lost",
		zap.String("source_id", s.GetID()),
		zap.Error(err))
}

// onReconnecting 重连中回调
func (s *Source) onReconnecting(client mqtt.Client, opts *mqtt.ClientOptions) {
	s.GetLogger().Info("MQTT reconnecting",
		zap.String("source_id", s.GetID()))
}

// handleMessage 处理接收到的消息
func (s *Source) handleMessage(msg mqtt.Message) {
	topic := msg.Topic()
	payload := msg.Payload()

	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeMQTTClient
	parsed.Protocol = model.ProtocolTypeMQTT
	parsed.Topic = topic
	parsed.QoS = int(msg.Qos())
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = payload

	if len(payload) > 0 && (payload[0] == '{' || payload[0] == '[') {
		parsed.DataType = model.DataTypeJSON
	}

	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()),
			zap.String("topic", topic))
	}
}
