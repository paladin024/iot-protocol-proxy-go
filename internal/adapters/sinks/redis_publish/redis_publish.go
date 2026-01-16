// Package redis_publish 提供 Redis 发布输出适配器实现
package redis_publish

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Sink Redis 发布输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	client    *redis.Client
	channel   string
	connectMu sync.Mutex
	timeout   time.Duration
}

// NewSink 创建 Redis 发布输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	address, _ := cfg.Connection["address"].(string)
	if address == "" {
		address = "localhost:6379"
	}
	password, _ := cfg.Connection["password"].(string)
	db, _ := cfg.Connection["db"].(int64)
	if db < 0 {
		db = 0
	}
	channel, _ := cfg.Config["channel"].(string)
	if channel == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "Redis channel is required")
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 5 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeRedisPublish,
		model.ProtocolTypeRedis,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		channel:         channel,
		timeout:         timeout,
	}

	// 创建 Redis 客户端
	sink.client = redis.NewClient(&redis.Options{
		Addr:     address,
		Password: password,
		DB:       int(db),
	})

	return sink, nil
}

// Start 启动 Redis 发布输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("Redis publish sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("channel", s.channel))

	// 测试连接
	if err := s.client.Ping(context.Background()).Err(); err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to Redis")
	}

	return nil
}

// Stop 停止 Redis 发布输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Redis publish sink stopped", zap.String("sink_id", s.GetID()))

	if s.client != nil {
		s.client.Close()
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

	// 确定目标频道
	channel := s.channel
	if message.Metadata != nil {
		if ch, ok := message.Metadata["channel"]; ok && ch != "" {
			channel = ch
		}
	}

	// 设置超时上下文
	pubCtx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	// 发布消息
	err := s.client.Publish(pubCtx, channel, data).Err()
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to publish to Redis channel: %s", channel))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message published to Redis",
		zap.String("sink_id", s.GetID()),
		zap.String("channel", channel),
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
