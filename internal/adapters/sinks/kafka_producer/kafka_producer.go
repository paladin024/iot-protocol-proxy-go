// Package kafka_producer 提供 Kafka 生产者输出适配器实现
package kafka_producer

import (
	"context"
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

// Sink Kafka 生产者输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	brokers      []string
	topic        string
	partitioner  string
	requiredAcks sarama.RequiredAcks
	timeout      time.Duration
	producer     sarama.SyncProducer
	connectMu    sync.Mutex
}

// NewSink 创建 Kafka 生产者输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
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

	partitioner, _ := cfg.Config["partitioner"].(string)
	if partitioner == "" {
		partitioner = "roundrobin"
	}

	requiredAcksStr, _ := cfg.Config["requiredAcks"].(string)
	requiredAcks := sarama.WaitForLocal
	switch requiredAcksStr {
	case "none":
		requiredAcks = sarama.NoResponse
	case "leader":
		requiredAcks = sarama.WaitForLocal
	case "all":
		requiredAcks = sarama.WaitForAll
	default:
		requiredAcks = sarama.WaitForLocal
	}

	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeKafkaProducer,
		model.ProtocolTypeKafka,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		brokers:         brokers,
		topic:           topic,
		partitioner:     partitioner,
		requiredAcks:    requiredAcks,
		timeout:         timeout,
	}

	return sink, nil
}

// Start 启动 Kafka 生产者
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("Kafka producer sink started",
		zap.String("sink_id", s.GetID()),
		zap.Strings("brokers", s.brokers),
		zap.String("topic", s.topic))

	// 创建 Sarama 配置
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0
	config.Producer.RequiredAcks = s.requiredAcks
	config.Producer.Timeout = s.timeout

	// 设置分区器
	switch s.partitioner {
	case "hash":
		config.Producer.Partitioner = sarama.NewHashPartitioner
	case "random":
		config.Producer.Partitioner = sarama.NewRandomPartitioner
	default:
		config.Producer.Partitioner = sarama.NewRoundRobinPartitioner
	}

	// 创建同步生产者
	producer, err := sarama.NewSyncProducer(s.brokers, config)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to create Kafka producer")
	}

	s.producer = producer

	return nil
}

// Stop 停止 Kafka 生产者
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Kafka producer sink stopped", zap.String("sink_id", s.GetID()))

	if s.producer != nil {
		if err := s.producer.Close(); err != nil {
			s.GetLogger().Error("Failed to close Kafka producer",
				zap.String("sink_id", s.GetID()),
				zap.Error(err))
		}
	}

	return nil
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

	// 确定目标主题
	topic := s.topic
	if message.Metadata != nil {
		if t, ok := message.Metadata["topic"]; ok && t != "" {
			topic = t
		}
	}

	// 从元数据获取 key
	var key []byte
	if message.Metadata != nil {
		if k, ok := message.Metadata["key"]; ok {
			key = []byte(k)
		}
	}

	// 创建 Kafka 消息
	kafkaMsg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(data),
	}

	// 发送消息
	partition, offset, err := s.producer.SendMessage(kafkaMsg)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to send message to Kafka topic: %s", topic))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent to Kafka",
		zap.String("sink_id", s.GetID()),
		zap.String("topic", topic),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
		zap.Int("data_size", len(data)))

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
