// Package sources 提供 Source 适配器注册
package sources

import (
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/amqp_consumer"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/coap_server"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/http_server"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/kafka_consumer"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/modbus_tcp_master"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/mqtt"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/opcua_client"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/redis_stream"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/redis_subscribe"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/sse_server"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/tcp_server"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/udp_server"
	"github.com/paladin/iot-protocol-proxy/internal/adapters/sources/websocket_server"
	"github.com/paladin/iot-protocol-proxy/internal/core/registry"
)

// SourceFactory 数据源适配器工厂函数类型别名
type SourceFactory = registry.SourceFactory

// RegisterBuiltinSources 注册所有内置 Source 适配器
func RegisterBuiltinSources(reg *registry.Registry) {
	// MQTT
	reg.RegisterSourceFactory("MQTT_CLIENT", mqtt.NewSource)

	// HTTP Server
	reg.RegisterSourceFactory("HTTP_SERVER", http_server.NewSource)

	// TCP/UDP Server
	reg.RegisterSourceFactory("TCP_SERVER", tcp_server.NewSource)
	reg.RegisterSourceFactory("UDP_SERVER", udp_server.NewSource)

	// WebSocket Server
	reg.RegisterSourceFactory("WEBSOCKET_SERVER", websocket_server.NewSource)

	// CoAP Server
	reg.RegisterSourceFactory("COAP_SERVER", coap_server.NewSource)

	// SSE Server
	reg.RegisterSourceFactory("SSE_SERVER", sse_server.NewSource)

	// Redis
	reg.RegisterSourceFactory("REDIS_SUBSCRIBE", redis_subscribe.NewSource)
	reg.RegisterSourceFactory("REDIS_STREAM", redis_stream.NewSource)

	// AMQP
	reg.RegisterSourceFactory("AMQP_CONSUMER", amqp_consumer.NewSource)

	// Kafka
	reg.RegisterSourceFactory("KAFKA_CONSUMER", kafka_consumer.NewSource)

	// ModBus
	reg.RegisterSourceFactory("MODBUS_TCP_MASTER", modbus_tcp_master.NewSource)

	// OPC UA
	reg.RegisterSourceFactory("OPCUA_CLIENT", opcua_client.NewSource)

	// TODO: 添加以下适配器（需要额外依赖或完整实现）
	// registry.RegisterSourceFactory("MODBUS_RTU_MASTER", modbus_rtu_master.NewSource)  // 需要 serial 库
	// registry.RegisterSourceFactory("ALIYUN_IOT", aliyun_iot.NewSource)
	// registry.RegisterSourceFactory("TENCENT_IOT", tencent_iot.NewSource)
}
