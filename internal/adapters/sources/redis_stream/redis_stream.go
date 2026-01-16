// Package redis_stream 提供 Redis Stream 数据源适配器实现
package redis_stream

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

// Source Redis Stream 数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	client    *redis.Client
	stream    string
	group     string
	consumer  string
	count     int64
	blockTime time.Duration
	connectMu sync.Mutex
	running   bool
	ctx       context.Context
	cancel    context.CancelFunc
}

// NewSource 创建 Redis Stream 数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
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
	stream, _ := cfg.Config["stream"].(string)
	if stream == "" {
		stream = "iot-proxy-stream"
	}
	group, _ := cfg.Config["group"].(string)
	consumer, _ := cfg.Config["consumer"].(string)
	if consumer == "" {
		consumer = cfg.ID
	}
	count, _ := cfg.Config["count"].(int64)
	if count <= 0 {
		count = 10
	}
	blockTimeSec, _ := cfg.Config["blockTime"].(int64)
	blockTime := 5 * time.Second
	if blockTimeSec > 0 {
		blockTime = time.Duration(blockTimeSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeRedisStream,
		model.ProtocolTypeRedis,
		cfg,
		1000,
		logger,
	)

	ctx, cancel := context.WithCancel(context.Background())

	source := &Source{
		BaseSourceAdapter: base,
		stream:            stream,
		group:             group,
		consumer:          consumer,
		count:             count,
		blockTime:         blockTime,
		running:           false,
		ctx:               ctx,
		cancel:            cancel,
	}

	// 创建 Redis 客户端
	source.client = redis.NewClient(&redis.Options{
		Addr:     address,
		Password: password,
		DB:       int(db),
	})

	return source, nil
}

// Start 启动 Redis Stream 读取
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting Redis Stream source",
		zap.String("source_id", s.GetID()),
		zap.String("stream", s.stream),
		zap.String("group", s.group))

	// 测试连接
	if err := s.client.Ping(context.Background()).Err(); err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to Redis")
	}

	// 创建消费者组（如果配置了）
	if s.group != "" {
		s.client.XGroupCreate(context.Background(), s.stream, s.group, "0").Err()
	}

	s.running = true

	// 启动读取
	go s.readStream()

	return nil
}

// Stop 停止 Redis Stream 读取
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping Redis Stream source", zap.String("source_id", s.GetID()))

	s.running = false
	s.cancel()

	if s.client != nil {
		s.client.Close()
	}

	return nil
}

// readStream 读取 Stream
func (s *Source) readStream() {
	for s.running {
		select {
		case <-s.ctx.Done():
			return
		default:
			var streams []redis.XStream
			var err error

			if s.group != "" {
				// 使用消费者组读取
				streams, err = s.client.XReadGroup(s.ctx, &redis.XReadGroupArgs{
					Group:    s.group,
					Consumer: s.consumer,
					Count:    s.count,
					Streams:  []string{s.stream, ">"},
					Block:    s.blockTime,
				}).Result()
			} else {
				// 普通读取
				streams, err = s.client.XRead(s.ctx, &redis.XReadArgs{
					Count:   s.count,
					Streams: []string{s.stream, "$"},
					Block:   s.blockTime,
				}).Result()
			}

			if err != nil && err != redis.Nil {
				s.GetLogger().Error("Failed to read from Redis Stream",
					zap.String("source_id", s.GetID()),
					zap.Error(err))
				time.Sleep(time.Second)
				continue
			}

			// 处理消息
			for _, stream := range streams {
				for _, streamMsg := range stream.Messages {
					s.handleStreamMessage(&streamMsg)
				}
			}
		}
	}
}

// handleStreamMessage 处理 Stream 消息
func (s *Source) handleStreamMessage(msg *redis.XMessage) {
	// 获取消息内容
	payload := fmt.Sprintf("%v", msg.Values)

	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeRedisStream
	parsed.Protocol = model.ProtocolTypeRedis
	parsed.Topic = s.stream
	parsed.DataType = model.DataTypeJSON
	parsed.RawData = []byte(payload)

	// 添加 Stream 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["stream"] = s.stream
	parsed.Metadata["message_id"] = msg.ID
	if s.group != "" {
		parsed.Metadata["group"] = s.group
		parsed.Metadata["consumer"] = s.consumer
	}

	// 发送到消息通道
	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()),
			zap.String("stream", s.stream))
	}

	// 确认消息（如果使用消费者组）
	if s.group != "" {
		s.client.XAck(context.Background(), s.stream, s.group, msg.ID)
	}
}
