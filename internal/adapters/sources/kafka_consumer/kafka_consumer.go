// Package kafka_consumer 提供 Kafka 消费者数据源适配器实现
package kafka_consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source Kafka 消费者数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	brokers   []string
	topic     string
	groupID   string
	partition int32
	offset    int64
	consumer  sarama.ConsumerGroup
	handler   *kafkaConsumerHandler
	running   bool
	connectMu sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
}

// kafkaConsumerHandler Kafka 消费者处理器
type kafkaConsumerHandler struct {
	source *Source
}

// NewKafkaConsumerHandler 创建 Kafka 消费者处理器
func NewKafkaConsumerHandler(source *Source) *kafkaConsumerHandler {
	return &kafkaConsumerHandler{source: source}
}

// Setup 初始化会话
func (h *kafkaConsumerHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

// Cleanup 清理会话
func (h *kafkaConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim 消费消息
func (h *kafkaConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.handleMessage(msg)
		session.MarkMessage(msg, "")
	}
	return nil
}

// handleMessage 处理消息
func (h *kafkaConsumerHandler) handleMessage(msg *sarama.ConsumerMessage) {
	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = h.source.GetID()
	parsed.SourceType = model.SourceTypeKafkaConsumer
	parsed.Protocol = model.ProtocolTypeKafka
	parsed.Topic = msg.Topic
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = msg.Value

	// 添加 Kafka 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["partition"] = fmt.Sprintf("%d", msg.Partition)
	parsed.Metadata["offset"] = fmt.Sprintf("%d", msg.Offset)
	parsed.Metadata["key"] = string(msg.Key)
	parsed.Metadata["headers"] = fmt.Sprintf("%v", msg.Headers)

	// 尝试解析为 JSON
	if len(msg.Value) > 0 && (msg.Value[0] == '{' || msg.Value[0] == '[') {
		parsed.DataType = model.DataTypeJSON
		var payload interface{}
		if err := json.Unmarshal(msg.Value, &payload); err == nil {
			parsed.Payload = payload
		}
	}

	// 发送到消息通道
	if !h.source.SendMessage(parsed) {
		h.source.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", h.source.GetID()),
			zap.String("topic", msg.Topic))
	}
}

// NewSource 创建 Kafka 消费者数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	brokersConfig, _ := cfg.Connection["brokers"].([]interface{})
	brokers := make([]string, 0, len(brokersConfig))
	for _, b := range brokersConfig {
		if bStr, ok := b.(string); ok {
			brokers = append(brokers, bStr)
		}
	}
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}

	topic, _ := cfg.Config["topic"].(string)
	if topic == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "Kafka topic is required")
	}

	groupID, _ := cfg.Config["groupID"].(string)
	if groupID == "" {
		groupID = "iot-proxy-consumer"
	}

	partition, _ := cfg.Config["partition"].(int64)
	offset, _ := cfg.Config["offset"].(int64)

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeKafkaConsumer,
		model.ProtocolTypeKafka,
		cfg,
		1000,
		logger,
	)

	ctx, cancel := context.WithCancel(context.Background())

	source := &Source{
		BaseSourceAdapter: base,
		brokers:           brokers,
		topic:             topic,
		groupID:           groupID,
		partition:         int32(partition),
		offset:            offset,
		running:           false,
		ctx:               ctx,
		cancel:            cancel,
	}

	return source, nil
}

// Start 启动 Kafka 消费者
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting Kafka consumer source",
		zap.String("source_id", s.GetID()),
		zap.Strings("brokers", s.brokers),
		zap.String("topic", s.topic),
		zap.String("group_id", s.groupID))

	// 创建 Sarama 配置
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0 // 指定 Kafka 版本
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	// 创建消费者组
	consumer, err := sarama.NewConsumerGroup(s.brokers, s.groupID, config)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to create Kafka consumer group")
	}

	s.consumer = consumer
	s.handler = NewKafkaConsumerHandler(s)
	s.running = true

	// 启动消费
	go s.consume()

	return nil
}

// Stop 停止 Kafka 消费者
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping Kafka consumer source", zap.String("source_id", s.GetID()))

	s.running = false
	s.cancel()

	if s.consumer != nil {
		if err := s.consumer.Close(); err != nil {
			s.GetLogger().Error("Failed to close Kafka consumer",
				zap.String("source_id", s.GetID()),
				zap.Error(err))
		}
	}

	return nil
}

// consume 消费消息
func (s *Source) consume() {
	for s.running {
		select {
		case <-s.ctx.Done():
			return
		default:
			if err := s.consumer.Consume(s.ctx, []string{s.topic}, s.handler); err != nil {
				if s.running {
					s.GetLogger().Error("Kafka consumer error",
						zap.String("source_id", s.GetID()),
						zap.Error(err))
					time.Sleep(5 * time.Second)
				}
			}
		}
	}
}
