// Package http_client 提供 HTTP Client 适配器实现
package http_client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Sink HTTP 客户端输出适配器
type Sink struct {
	*sdk.BaseSinkAdapter
	client    *http.Client
	url       string
	method    string
	headers   map[string]string
	timeout   time.Duration
	connectMu sync.Mutex
}

// NewSink 创建 HTTP 客户端输出适配器
func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	url, _ := cfg.Connection["url"].(string)
	if url == "" {
		return nil, errors.NewError(errors.ErrInvalidParam, "HTTP URL is required")
	}
	method, _ := cfg.Config["method"].(string)
	if method == "" {
		method = "POST"
	}
	timeoutSec, _ := cfg.Config["timeout"].(int64)
	timeout := 30 * time.Second
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec) * time.Second
	}

	headers := make(map[string]string)
	if h, ok := cfg.Config["headers"].(map[string]interface{}); ok {
		for k, v := range h {
			if vs, ok := v.(string); ok {
				headers[k] = vs
			}
		}
	}

	if _, exists := headers["Content-Type"]; !exists {
		headers["Content-Type"] = "application/json"
	}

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
		client: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		url:     url,
		method:  method,
		headers: headers,
		timeout: timeout,
	}

	return sink, nil
}

// Start 启动 HTTP 客户端输出适配器
func (s *Sink) Start(ctx context.Context) error {
	s.GetLogger().Info("HTTP client sink started",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url),
		zap.String("method", s.method))
	return nil
}

// Stop 停止 HTTP 客户端输出适配器
func (s *Sink) Stop(ctx context.Context) error {
	s.GetLogger().Info("HTTP client sink stopped", zap.String("sink_id", s.GetID()))
	s.client.CloseIdleConnections()
	return nil
}

// Send 发送单条消息
func (s *Sink) Send(ctx context.Context, message *model.TransformedMessage) error {
	var body []byte
	if message.Data != nil {
		body = message.Data
	} else if message.Payload != nil {
		data, err := model.SerializePayload(message.Payload)
		if err != nil {
			s.RecordFailure(err)
			return err
		}
		body = data
	} else {
		s.RecordFailure(errors.NewError(errors.ErrInvalidParam, "no data in message"))
		return errors.NewError(errors.ErrInvalidParam, "message has no data")
	}

	req, err := http.NewRequestWithContext(ctx, s.method, s.url, nil)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			"failed to create HTTP request")
	}

	if len(body) > 0 {
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
	} else {
		req.Body = http.NoBody
	}

	for k, v := range s.headers {
		req.Header.Set(k, v)
	}

	if message.Metadata != nil {
		for k, v := range message.Metadata {
			headerName := fmt.Sprintf("X-IoT-Proxy-%s", k)
			req.Header.Set(headerName, v)
		}
	}

	resp, err := s.client.Do(req)
	if err != nil {
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("failed to send HTTP request to %s", s.url))
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err := fmt.Errorf("HTTP request failed with status %d", resp.StatusCode)
		s.RecordFailure(err)
		return errors.Wrap(err, errors.ErrDisconnected,
			fmt.Sprintf("HTTP request to %s failed", s.url))
	}

	s.RecordSuccess()
	s.GetLogger().Debug("Message sent via HTTP",
		zap.String("sink_id", s.GetID()),
		zap.String("url", s.url),
		zap.Int("status", resp.StatusCode),
		zap.Int("body_size", len(body)))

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
