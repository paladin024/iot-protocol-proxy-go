# IoT Proxy 配置文件说明

本目录包含 IoT Protocol Proxy 的主配置文件。

## 配置文件

- `iot-proxy.yaml` - 主配置文件，包含全局配置、适配器列表和路由规则

## 配置结构

```yaml
version: "1.0"                    # 配置版本

server:                           # 服务器配置
  host: "0.0.0.0"
  port: 8080

logging:                          # 日志配置
  level: "INFO"
  format: "json"

sources:                          # 数据源配置
  - id: unique-id
    type: ADAPTER_TYPE
    enabled: true
    connection: {...}
    config: {...}

sinks:                            # 输出配置
  - id: unique-id
    type: ADAPTER_TYPE
    enabled: true
    connection: {...}
    config: {...}

routes:                           # 路由规则
  - id: unique-id
    from: source-id
    to:
      - sink-id
    enabled: true
```

## 适配器配置示例

每个适配器的详细配置示例可以在 `internal/adapters/{sources,sinks}/*/config/` 目录下找到。

## 启动程序

```bash
# 使用默认配置
./iot-proxy

# 指定配置文件
./iot-proxy -config ./cmd/iot-proxy/config/iot-proxy.yaml
```
