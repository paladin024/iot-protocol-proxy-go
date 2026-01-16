// Package sse_client 提供 SSE Client 适配器实现
package sse_client

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Sink SSE 客户端输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	url         string
	client      *http.Client
	timeout     time.Duration
	reconnect   bool
	lastEventID string
}

// NewSink 创建 SSE 客户端输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	url, _ := cfg.Connection["url"].(string)
	if url == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "SSE URL is required")
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}
	reconnect, _ := cfg.Config["reconnect"].(bool)

	base := sdk.NewBaseSinkAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeHTTPClient,
		model.ProtocolTypeHTTP,
		cfg,
		logger,
	)

	sink := &Sink{
		BaseSinkAdapter: base,
		url:             url,
		client: &http.Client{
			Timeout: timeout,
		},
		timeout:   timeout,
		reconnect: reconnect,
	}

	return sink, nil
}

// Start 启动 SSE 客户端输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("SSE client sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url))
	return nil
}

// Stop 停止 SSE 客户端输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.GetLogger().Info("SSE client sink stopped", zap.String("sink_id", s.GetID()))
	return nil
}

// Send 发送单条消息
func (s *Sink) Send(ctx context.Context, message *model.TransformedMessage) error {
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

	req, err := http.NewRequestWithContext(ctx, "POST", s.url, bytes.NewReader(data))
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrInvalidParam,
			fmt.Sprintf("failed to create request: %s", s.url))
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := s.client.Do(req)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to send SSE data to %s", s.url))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err := errors.NewError(errors.ErrDisconnected,
			fmt.Sprintf("SSE server returned status: %d", resp.StatusCode))
		s.RecordFailure(err)
		return err
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent via SSE",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url),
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
