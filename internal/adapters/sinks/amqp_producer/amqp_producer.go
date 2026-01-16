// Package amqp_producer 提供 AMQP 生产者输出适配器实现
package amqp_producer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

// Sink AMQP 生产者输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	conn         *amqp.Connection
	channel      *amqp.Channel
	exchange     string
	routingKey   string
	mandatory    bool
	immediate    bool
	deliveryMode uint8
	connectMu    sync.Mutex
	timeout      time.Duration
}

// NewSink 创建 AMQP 生产者输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	url, _ := cfg.Connection["url"].(string)
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	exchange, _ := cfg.Config["exchange"].(string)
	routingKey, _ := cfg.Config["routingKey"].(string)
	if routingKey == "" {
		routingKey = ""
	}
	mandatory, _ := cfg.Config["mandatory"].(bool)
	immediate, _ := cfg.Config["immediate"].(bool)
	deliveryMode, _ := cfg.Config["deliveryMode"].(int64)
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeAMQPProducer,
		model.ProtocolTypeAMQP,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		exchange:        exchange,
		routingKey:      routingKey,
		mandatory:       mandatory,
		immediate:       immediate,
		deliveryMode:    uint8(deliveryMode),
		timeout:         timeout,
	}

	return sink, nil
}

// Start 启动 AMQP 生产者
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("AMQP producer started",
		zap.String("sink_id", s.GetID()),
		zap.String("exchange", s.exchange),
		zap.String("routing_key", s.routingKey))
	return nil
}

// Stop 停止 AMQP 生产者
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("AMQP producer stopped", zap.String("sink_id", s.GetID()))

	if s.channel != nil {
		s.channel.Close()
	}

	if s.conn != nil {
		s.conn.Close()
	}

	return nil
}

// getOrCreateConn 获取或创建连接
func (s *Sink) getOrCreateConn() (*amqp.Connection, *amqp.Channel, error) {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	if s.conn != nil && s.channel != nil {
		return s.conn, s.channel, nil
	}

	// 连接到 RabbitMQ
	var err error
	s.conn, err = amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		return nil, nil, errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to AMQP broker")
	}

	// 创建 channel
	s.channel, err = s.conn.Channel()
	if err != nil {
		s.conn.Close()
		return nil, nil, errors.Wrap(err, errors.ErrConnectFailed,
			"failed to open AMQP channel")
	}

	return s.conn, s.channel, nil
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
	_, ch, err := s.getOrCreateConn()
	if err != nil {
		s.RecordFailure(err)
		return err
	}

	// 确定路由键
	routingKey := s.routingKey
	if message.Metadata != nil {
		if rk, ok := message.Metadata["routing_key"]; ok && rk != "" {
			routingKey = rk
		}
	}

	// 发布消息
	pubCtx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	err = ch.PublishWithContext(
		pubCtx,
		s.exchange,
		routingKey,
		s.mandatory,
		s.immediate,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: s.deliveryMode,
			Body:         data,
			Timestamp:    time.Now(),
		},
	)
	if err != nil {
		s.connectMu.Lock()
		s.conn = nil
		s.channel = nil
		s.connectMu.Unlock()
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to publish to AMQP exchange: %s", s.exchange))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message published to AMQP",
		zap.String("sink_id", s.GetID()),
		zap.String("exchange", s.exchange),
		zap.String("routing_key", routingKey),
		zap.Int("body_size", len(data)))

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
