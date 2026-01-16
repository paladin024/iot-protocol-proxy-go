// Package sinks 提供 Sink 适配器注册
package sinks

import (
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/amqp_producer"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/coap_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/http_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/kafka_producer"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/modbus_tcp"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/mqtt"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/redis_publish"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/sse_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/tcp_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/udp_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sinks/websocket_client"
	"github.com/paladin/iot-protocol-proxy/internal/core/registry"
)

// SinkFactory 输出适配器工厂函数类型别名
type SinkFactory = registry.SinkFactory

// RegisterBuiltinSinks 注册所有内置 Sink 适配器
func RegisterBuiltinSinks(reg *registry.Registry) {
	// MQTT
	reg.RegisterSinkFactory("MQTT_PUBLISHER", mqtt.NewSink)

	// HTTP Client
	reg.RegisterSinkFactory("HTTP_CLIENT", http_client.NewSink)

	// TCP/UDP Client
	reg.RegisterSinkFactory("TCP_CLIENT", tcp_client.NewSink)
	reg.RegisterSinkFactory("UDP_CLIENT", udp_client.NewSink)

	// WebSocket Client
	reg.RegisterSinkFactory("WEBSOCKET_CLIENT", websocket_client.NewSink)

	// CoAP Client
	reg.RegisterSinkFactory("COAP_CLIENT", coap_client.NewSink)

	// SSE Client
	reg.RegisterSinkFactory("SSE_CLIENT", sse_client.NewSink)

	// Redis
	reg.RegisterSinkFactory("REDIS_PUBLISH", redis_publish.NewSink)

	// AMQP
	reg.RegisterSinkFactory("AMQP_PRODUCER", amqp_producer.NewSink)

	// Kafka
	reg.RegisterSinkFactory("KAFKA_PRODUCER", kafka_producer.NewSink)

	// ModBus
	reg.RegisterSinkFactory("MODBUS_TCP", modbus_tcp.NewSink)

	// TODO: 添加以下适配器（需要完整实现）
	// registry.RegisterSinkFactory("OPCUA_SERVER", opcua_server.NewSink)  // 需要完整实现
	// registry.RegisterSinkFactory("ALIYUN_IOT", aliyun_iot.NewSink)
	// registry.RegisterSinkFactory("TENCENT_IOT", tencent_iot.NewSink)
}
