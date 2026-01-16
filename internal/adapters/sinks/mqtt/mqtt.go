// Package mqtt 提供 MQTT 发布适配器实现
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

// Sink MQTT 输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	client       mqtt.Client
	defaultTopic string
	defaultQos   byte
	retained     bool
	connectMu    sync.Mutex
}

// NewSink 创建 MQTT 输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	broker, _ := cfg.Connection["broker"].(string)
	clientID, _ := cfg.Connection["clientID"].(string)
	username, _ := cfg.Connection["username"].(string)
	password, _ := cfg.Connection["password"].(string)
	defaultTopic, _ := cfg.Config["topic"].(string)
	qosInt, _ := cfg.Config["qos"].(int64)
	retained, _ := cfg.Config["retained"].(bool)

	if broker == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "MQTT broker address is required")
	}

	if clientID == "" {
		clientID = fmt.Sprintf("iot-proxy-sink-%s", cfg.ID)
	}

	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeMQTTPublisher,
		model.ProtocolTypeMQTT,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		defaultTopic:    defaultTopic,
		defaultQos:      byte(qosInt),
		retained:        retained,
	}

	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(clientID)
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetAutoReconnect(true)
	opts.SetOnConnectHandler(sink.onConnect)
	opts.SetConnectionLostHandler(sink.onConnectionLost)

	sink.client = mqtt.NewClient(opts)

	return sink, nil
}

// Start 启动 MQTT 输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting MQTT sink",
		zap.String("sink_id", s.GetID()))

	if token := s.client.Connect(); token.Wait() && token.Error() != nil {
		return errors.Wrap(token.Error(), errors.ErrConnectFailed,
			"failed to connect to MQTT broker")
	}

	return nil
}

// Stop 停止 MQTT 输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping MQTT sink", zap.String("sink_id", s.GetID()))

	if s.client.IsConnected() {
		s.client.Disconnect(250)
	}

	return nil
}

// Send 发送单条消息
func (s *Sink) Send(ctx context.Context, message *model.TransformedMessage) error {
	topic := s.defaultTopic
	if message.Metadata != nil {
		if t, ok := message.Metadata["topic"]; ok && t != "" {
			topic = t
		}
	}

	if topic == "" {
		s.RecordFailure(errors.NewError(errors.ErrInvalidParam, "no topic specified"))
		return errors.NewError(errors.ErrInvalidParam, "MQTT topic is required")
	}

	var payload []byte
	if message.Data != nil {
		payload = message.Data
	} else if message.Payload != nil {
		data, err := model.SerializePayload(message.Payload)
		if err != nil {
			s.RecordFailure(err)
			return err
		}
		payload = data
	} else {
		s.RecordFailure(errors.NewError(errors.ErrInvalidParam, "no data in message"))
		return errors.NewError(errors.ErrInvalidParam, "message has no data")
	}

	token := s.client.Publish(topic, s.defaultQos, s.retained, payload)
	if token.Wait() && token.Error() != nil {
		s.RecordFailure(token.Error())
		return errors.Wrap(token.Error(), errors.ErrDisconnected,
			fmt.Sprintf("failed to publish to topic: %s", topic))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message published to MQTT",
		zap.String("sink_id", s.GetID()),
		zap.String("topic", topic),
		zap.Int("payload_size", len(payload)))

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

// onConnect 连接成功回调
func (s *Sink) onConnect(client mqtt.Client) {
	s.GetLogger().Info("MQTT sink connected",
		zap.String("sink_id", s.GetID()))
}

// onConnectionLost 连接丢失回调
func (s *Sink) onConnectionLost(client mqtt.Client, err error) {
	s.GetLogger().Error("MQTT sink connection lost",
		zap.String("sink_id", s.GetID()),
		zap.Error(err))
}
