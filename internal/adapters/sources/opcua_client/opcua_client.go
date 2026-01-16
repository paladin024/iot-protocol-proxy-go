// Package opcua_client 提供 OPC UA 客户端数据源适配器实现
package opcua_client

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"
	"github.com/paladin/iot-protocol-proxy/internal/config"
	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"github.com/paladin/iot-protocol-proxy/internal/model"
	"github.com/paladin/iot-protocol-proxy/internal/sdk"
	"go.uber.org/zap"
)

// Source OPC UA 客户端数据源适配器
type Source struct {
	*sdk.BaseSourceAdapter
	endpoint  string
	nodeIDs   []string
	interval  time.Duration
	client    *opcua.Client
	running   bool
	connectMu sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
}

// NewSource 创建 OPC UA 客户端数据源适配器
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
	if logger == nil {
		logger = sdk.NewNoOpLogger()
	}

	// 从配置中提取参数
	endpoint, _ := cfg.Connection["endpoint"].(string)
	if endpoint == "" {
		endpoint = "opc.tcp://localhost:4840"
	}

	nodeIDsConfig, _ := cfg.Config["nodeIDs"].([]interface{})
	nodeIDs := make([]string, 0, len(nodeIDsConfig))
	for _, n := range nodeIDsConfig {
		if nStr, ok := n.(string); ok {
			nodeIDs = append(nodeIDs, nStr)
		}
	}
	if len(nodeIDs) == 0 {
		nodeIDs = []string{"ns=2;s=Machine.State"}
	}

	intervalSec, _ := cfg.Config["interval"].(int64)
	interval := 5 * time.Second
	if intervalSec > 0 {
		interval = time.Duration(intervalSec) * time.Second
	}

	// 创建基础适配器
	base := sdk.NewBaseSourceAdapter(
		cfg.ID,
		cfg.Name,
		model.SourceTypeOPCUAClient,
		model.ProtocolTypeOPCUA,
		cfg,
		1000,
		logger,
	)

	ctx, cancel := context.WithCancel(context.Background())

	source := &Source{
		BaseSourceAdapter: base,
		endpoint:          endpoint,
		nodeIDs:           nodeIDs,
		interval:          interval,
		running:           false,
		ctx:               ctx,
		cancel:            cancel,
	}

	return source, nil
}

// Start 启动 OPC UA 客户端
func (s *Source) Start(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Starting OPC UA client source",
		zap.String("source_id", s.GetID()),
		zap.String("endpoint", s.endpoint))

	// 创建 OPC UA 客户端配置
	clientOpts := []opcua.Option{
		opcua.SecurityMode(ua.MessageSecurityModeNone),
	}

	client, err := opcua.NewClient(s.endpoint, clientOpts...)
	if err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to create OPC UA client")
	}

	s.client = client
	s.running = true

	// 连接到服务器
	if err := s.client.Connect(ctx); err != nil {
		return errors.Wrap(err, errors.ErrConnectFailed,
			"failed to connect to OPC UA server")
	}

	// 使用轮询模式读取节点
	go s.pollNodes()

	return nil
}

// Stop 停止 OPC UA 客户端
func (s *Source) Stop(ctx context.Context) error {
	s.connectMu.Lock()
	defer s.connectMu.Unlock()

	s.GetLogger().Info("Stopping OPC UA client source", zap.String("source_id", s.GetID()))

	s.running = false
	s.cancel()

	if s.client != nil {
		s.client.Close(ctx)
	}

	return nil
}

// pollNodes 轮询节点
func (s *Source) pollNodes() {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for s.running {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			for _, nodeIDStr := range s.nodeIDs {
				if err := s.readNode(nodeIDStr); err != nil {
					s.GetLogger().Error("Failed to read OPC UA node",
						zap.String("source_id", s.GetID()),
						zap.String("node_id", nodeIDStr),
						zap.Error(err))
				}
			}
		}
	}
}

// readNode 读取节点值
func (s *Source) readNode(nodeIDStr string) error {
	nodeID, err := ua.ParseNodeID(nodeIDStr)
	if err != nil {
		return err
	}

	req := &ua.ReadRequest{
		MaxAge:             2000,
		TimestampsToReturn: ua.TimestampsToReturnBoth,
		NodesToRead: []*ua.ReadValueID{
			{
				NodeID:      nodeID,
				AttributeID: ua.AttributeIDValue,
			},
		},
	}

	resp, err := s.client.Read(s.ctx, req)
	if err != nil {
		return err
	}

	if len(resp.Results) > 0 {
		s.handleNodeValue(nodeIDStr, resp.Results[0])
	}

	return nil
}

// handleNodeValue 处理节点值
func (s *Source) handleNodeValue(nodeIDStr string, value *ua.DataValue) {
	if value == nil || value.Value == nil {
		return
	}

	// 创建解析后的消息
	parsed := model.NewParsedMessage()
	parsed.SourceID = s.GetID()
	parsed.SourceType = model.SourceTypeOPCUAClient
	parsed.Protocol = model.ProtocolTypeOPCUA
	parsed.Topic = nodeIDStr
	parsed.DataType = model.DataTypeJSON

	// 构建数据
	data := map[string]interface{}{
		"node_id":   nodeIDStr,
		"value":     value.Value.Value(),
		"type":      value.Value.Type().String(),
		"timestamp": time.Now().Format(time.RFC3339),
		"quality":   "good",
	}

	payloadBytes, err := json.Marshal(data)
	if err == nil {
		parsed.Payload = data
	}
	parsed.RawData = payloadBytes

	// 添加 OPC UA 元数据
	if parsed.Metadata == nil {
		parsed.Metadata = make(map[string]string)
	}
	parsed.Metadata["endpoint"] = s.endpoint
	parsed.Metadata["node_id"] = nodeIDStr
	if value.Value != nil {
		parsed.Metadata["data_type"] = value.Value.Type().String()
	}

	// 发送到消息通道
	if !s.SendMessage(parsed) {
		s.GetLogger().Warn("Failed to send message to channel",
			zap.String("source_id", s.GetID()),
			zap.String("node_id", nodeIDStr))
	}
}
