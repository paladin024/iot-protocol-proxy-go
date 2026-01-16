// Package redis_subscribe 提供 Redis 订阅数据源适配器实现
package redis_subscribe

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Source Redis 订阅数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	client    *redis.Client
	channels  []string
	pattern   bool
	connectMu sync.Mutex
	running   bool
	ctx       context.Context
	cancel    context.CancelFunc
}

// NewSource 创建 Redis 订阅数据源适配器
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

	// 从配置中提取订阅参数
	channelsConfig, _ := cfg.Config["channels"].([]interface{})
	channels := make([]string, 0, len(channelsConfig))
	for _, ch := range channelsConfig {
		if chStr, ok := ch.(string); ok {
			channels = append(channels, chStr)
		}
	}
	if len(channels) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "Redis channels are required")
	}
	pattern, _ := cfg.Config["pattern"].(bool)

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeRedisSubscribe,
		model.ProtocolTypeRedis,
		cfg,
		1000,
		logger,
	)

	ctx, cancel := context.WithCancel(context.Background())

	source := &Source{
		BaseSourceAdapter: base,
		channels:          channels,
		pattern:           pattern,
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

// Start 启动 Redis 订阅
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting Redis subscribe source",
		zap.String("source_id", s.GetID()),
		zap.Strings("channels", s.channels))

	// 测试连接
	if err := s.client.Ping(context.Background()).Err(); err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to Redis")
	}

	s.running = true

	// 启动订阅
	go s.subscribe()

	return nil
}

// Stop 停止 Redis 订阅
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping Redis subscribe source", zap.String("source_id", s.GetID()))

	s.running = false
	s.cancel()

	if s.client != nil {
		s.client.Close()
	}

	return nil
}

// subscribe 订阅消息
func (s *Source) subscribe() {
	if s.pattern {
		s.subscribePatterns()
	} else {
		s.subscribeChannels()
	}
}

// subscribeChannels 订阅频道
func (s *Source) subscribeChannels() {
	sub := s.client.Subscribe(s.ctx, s.channels...)
	ch := sub.Channel()

	for {
		select {
		case <-s.ctx.Done():
			sub.Close()
			return
		case msg := <-ch:
			s.handleMessage(msg.Channel, msg.Payload, msg.Pattern)
		}
	}
}

// subscribePatterns 订阅模式
func (s *Source) subscribePatterns() {
	sub := s.client.PSubscribe(s.ctx, s.channels...)
	ch := sub.Channel()

	for {
		select {
		case <-s.ctx.Done():
			sub.Close()
			return
		case msg := <-ch:
			s.handleMessage(msg.Channel, msg.Payload, msg.Pattern)
		}
	}
}

// handleMessage 处理消息
func (s *Source) handleMessage(channel, payload, pattern string) {
	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeRedisSubscribe
	parsed.Protocol = model.ProtocolTypeRedis
	parsed.Topic = channel
	parsed.DataType = model.DataTypeBytes
	parsed.RawData = []byte(payload)

	// 添加 Redis 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["channel"] = channel
	parsed.Metadata["pattern"] = pattern

	// 尝试解析为 JSON
	if len(payload) > 0 && (payload[0] == '{' || payload[0] == '[') {
		parsed.DataType = model.DataTypeJSON
		var payloadData interface{}
		if err := json.Unmarshal([]byte(payload), &payloadData); err == nil {
			parsed.Payload = payloadData
		}
	}

	// 发送到消息通道
	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()),
			zap.String("channel", channel))
	}
}
