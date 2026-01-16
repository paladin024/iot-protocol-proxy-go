// Package amqp_consumer 提供 AMQP 消费者数据源适配器实现
package amqp_consumer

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

// Source AMQP 消费者数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	conn        *amqp.Connection
	channel     *amqp.Channel
	queue       string
	exchange    string
	routingKey  string
	autoAck     bool
	reconnect   bool
	connectMu   sync.Mutex
	running     bool
	consumerTag string
}

// NewSource 创建 AMQP 消费者数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	url, _ := cfg.Connection["url"].(string)
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	queue, _ := cfg.Config["queue"].(string)
	if queue == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "AMQP queue is required")
	}
	exchange, _ := cfg.Config["exchange"].(string)
	routingKey, _ := cfg.Config["routingKey"].(string)
	autoAck, _ := cfg.Config["autoAck"].(bool)
	reconnect, _ := cfg.Config["reconnect"].(bool)

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeAMQPConsumer,
		model.ProtocolTypeAMQP,
		cfg,
		1000,
		logger,
	)

	source := &Source{
		BaseSourceAdapter: base,
		queue:             queue,
		exchange:          exchange,
		routingKey:        routingKey,
		autoAck:           autoAck,
		reconnect:         reconnect,
		running:           false,
		consumerTag:       fmt.Sprintf("iot-proxy-consumer-%s", cfg.ID),
	}

	return source, nil
}

// Start 启动 AMQP 消费者
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting AMQP consumer",
		zap.String("source_id", s.GetID()),
		zap.String("queue", s.queue))

	// 连接到 RabbitMQ
	conn, err := amqp.Dial(s.getConnectionURL())
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to AMQP broker")
	}

	// 创建 channel
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to open AMQP channel")
	}

	s.conn = conn
	s.channel = ch
	s.running = true

	// 声明队列
	_, err = ch.QueueDeclare(
		s.queue,
		true,  // durable
		false, // autoDelete
		false, // exclusive
		false, // noWait
		nil,   // args
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to declare AMQP queue")
	}

	// 绑定交换器（如果配置了交换器）
	if s.exchange != "" {
		err = ch.QueueBind(
			s.queue,
			s.routingKey,
			s.exchange,
			false,
			nil,
		)
		if err != nil {
			s.GetLogger().Warn("Failed to bind queue to exchange",
				zap.String("queue", s.queue),
				zap.String("exchange", s.exchange),
				zap.Error(err))
		}
	}

	// 开始消费消息
	go s.consumeMessages(ctx)

	return nil
}

// Stop 停止 AMQP 消费者
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping AMQP consumer", zap.String("source_id", s.GetID()))

	s.running = false

	if s.channel != nil {
		s.channel.Cancel(s.consumerTag, false)
		s.channel.Close()
	}

	if s.conn != nil {
		s.conn.Close()
	}

	return nil
}

// consumeMessages 消费消息
func (s *Source) consumeMessages(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if !s.running {
				return
			}

			msgs, err := s.channel.Consume(
				s.queue,
				s.consumerTag,
				s.autoAck,
				false, // exclusive
				false, // noLocal
				false, // noWait
				nil,   // args
			)
			if err != nil {
				s.GetLogger().Error("Failed to register AMQP consumer",
					zap.String("source_id", s.GetID()),
					zap.Error(err))
				if s.reconnect {
					time.Sleep(5 * time.Second)
					continue
				}
				return
			}

			for msg := range msgs {
				s.handleMessage(msg)
			}
		}
	}
}

// handleMessage 处理消息
func (s *Source) handleMessage(msg amqp.Delivery) {
	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeAMQPConsumer
	parsed.Protocol = model.ProtocolTypeAMQP
	parsed.Topic = msg.RoutingKey
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = msg.Body

	// 添加 AMQP 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["exchange"] = msg.Exchange
	parsed.Metadata["routing_key"] = msg.RoutingKey
	parsed.Metadata["delivery_tag"] = fmt.Sprintf("%d", msg.DeliveryTag)
	parsed.Metadata["content_type"] = msg.ContentType
	parsed.Metadata["reply_to"] = msg.ReplyTo

	// 尝试解析为 JSON
	if len(msg.Body) > 0 && (msg.Body[0] == '{' || msg.Body[0] == '[') {
		parsed.DataType = model.DataTypeJSON
	}

	// 发送到消息通道
	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()))
	}

	// 手动确认消息（如果未启用 autoAck）
	if !s.autoAck {
		msg.Ack(false)
	}
}

// getConnectionURL 获取连接 URL
func (s *Source) getConnectionURL() string {
	// 从配置中获取 URL，如果未配置则使用默认值
	// 这里简化处理，实际应该从 connection 配置中获取完整 URL
	return "amqp://guest:guest@localhost:5672/"
}
