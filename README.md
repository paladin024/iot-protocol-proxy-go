# IoT Protocol Proxy

**轻量级、配置驱动的 IoT 协议代理中间件**

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?style=flat&logo=go)](https://golang.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Build Status](https://img.shields.io/badge/build-passing-brightgreen.svg)]()

---

## 目录

- [项目概述](#项目概述)
- [核心特性](#核心特性)
- [系统设计](#系统设计)
  - [架构4+1视图](#架构41视图)
  - [UML核心图](#uml核心图)
- [快速开始](#快速开始)
- [配置指南](#配置指南)
- [API参考](#api参考)
- [开发指南](#开发指南)
- [运维指南](#运维指南)
- [常见场景](#常见场景)
- [FAQ](#faq)

---

## 项目概述

IoT Protocol Proxy 是一个**轻量级、配置驱动的通用中间件**，用于 IoT 协议转换、消息加解密和数据转发。它作为 IoT 设备和云平台之间的通用适配器，解决了协议碎片化和供应商锁定问题。

### 设计理念

- **零依赖架构** - 无需数据库、消息队列等外部组件即可独立运行
- **配置驱动** - 所有功能通过 YAML 配置文件驱动，无需修改代码
- **插件化架构** - 支持内置适配器和外部 .so 插件扩展
- **高性能** - 基于 Go 协程和通道的异步非阻塞架构
- **高可用** - 异常重试、自动重连、断路器保护机制

### 技术栈

| 类别 | 技术 | 说明 |
|------|------|------|
| 语言 | Go 1.21+ | 高性能、强类型、原生并发支持 |
| 配置 | YAML | 人类可读的配置格式 |
| 日志 | zap | 结构化高性能日志 |
| 监控 | Prometheus | 指标采集和告警 |
| HTTP | gorilla/mux | 高性能路由器 |
| 协议 | 20+ 协议库 | MQTT、HTTP、Kafka、ModBus、OPC UA 等 |

---

## 核心特性

### 🔌 多协议支持

支持 20+ 协议适配器，覆盖主流 IoT 协议：

**Source 适配器（12+）**：MQTT、HTTP、TCP、UDP、WebSocket、CoAP、SSE、Redis、AMQP、Kafka、ModBus TCP、OPC UA Client

**Sink 适配器（11+）**：MQTT、HTTP、TCP、UDP、WebSocket、CoAP、SSE、Redis、AMQP、Kafka、ModBus TCP

### 🔄 灵活的数据转换

- 字段映射（JSONPath 表达式）
- 类型转换（支持缩放因子）
- 数据过滤（条件表达式）
- 数据聚合（时间窗口）
- 格式转换（JSON、Binary、String）

### 🔐 消息加解密

- 对称加密（AES-128/192/256）
- 非对称加密（RSA）
- 国密算法（SM2/SM3/SM4）
- 消息签名验证

### 📊 监控告警

- Prometheus 指标采集
- 健康检查接口
- 适配器状态监控
- 消息流转统计

---

## 系统设计

### 架构4+1视图

#### 1. 逻辑视图（Logical View）

逻辑视图展示系统的核心组件和它们的职责。

```mermaid
graph TB
    subgraph "Source Adapter Layer"
        MQTT[MQTT Client]
        HTTP[HTTP Server]
        TCP[TCP Server]
        Kafka[Kafka Consumer]
        ModBus[ModBus Master]
        OPCUA[OPC UA Client]
    end

    subgraph "Router & Transform Layer"
        Router[消息路由器]
        Transform[数据转换引擎]
        TopicMatcher[主题匹配器]
        TransformChain[转换链]
    end

    subgraph "Sink Adapter Layer"
        MQTT_PUB[MQTT Publisher]
        HTTP_Client[HTTP Client]
        Kafka_Prod[Kafka Producer]
        Cloud[云平台]
    end

    subgraph "Core Components"
        Registry[适配器注册表]
        Config[配置加载器]
        Monitor[监控系统]
        Plugin[插件加载器]
    end

    MQTT --> Router
    HTTP --> Router
    TCP --> Router
    Kafka --> Router
    ModBus --> Router
    OPCUA --> Router

    Router --> TopicMatcher
    Router --> TransformChain
    TransformChain --> Transform

    Transform --> MQTT_PUB
    Transform --> HTTP_Client
    Transform --> Kafka_Prod
    Transform --> Cloud

    Registry --> Router
    Config --> Router
    Monitor --> Router
    Plugin --> Registry

    style Source fill:#e1f5ff
    style Router fill:#fff4e6
    style Sink fill:#e8f5e9
    style Core fill:#f3e5f5
```

**核心组件说明**：

| 组件 | 职责 | 接口 |
|------|------|------|
| **Source Adapter** | 从外部系统拉取数据 | `SourceAdapter.Start()`, `Receive() <-chan ParsedMessage` |
| **Sink Adapter** | 向外部系统推送数据 | `SinkAdapter.Send(ctx, TransformedMessage)` |
| **Router** | 基于规则路由消息 | `Route(ctx, ParsedMessage)`, `FindTargets(msg)` |
| **Transformer** | 应用数据转换 | `Apply(ctx, TransformedMessage) -> TransformedMessage` |
| **Registry** | 管理适配器生命周期 | `RegisterSourceFactory()`, `CreateSource()` |

#### 2. 实现视图（Implementation View）

实现视图展示代码组织和模块依赖关系。

```mermaid
graph LR
    subgraph 应用层
        App["app<br/>应用启动器"]
        Server["server<br/>API服务"]
    end

    subgraph 适配器层
        Sources["sources<br/>源适配器(12+)"]
        Sinks["sinks<br/>目标适配器(11+)"]
        Register["register.go<br/>适配器注册"]
    end

    subgraph 核心层
        SDK["sdk<br/>接口定义"]
        Registry["registry<br/>注册表"]
        Router["router<br/>路由器"]
        Transformer["transformer<br/>转换引擎"]
    end

    subgraph 基础设施层
        Config["config<br/>配置管理"]
        Logger["logger<br/>日志系统"]
        Monitor["monitor<br/>监控指标"]
        Errors["errors<br/>错误处理"]
        Plugin["plugin<br/>插件系统"]
    end

    App --> Config
    App --> Registry
    App --> Router
    App --> Monitor
    Server --> Router

    Sources --> SDK
    Sinks --> SDK
    Register --> Registry

    Router --> Registry
    Router --> Transformer
    Router --> SDK

    Transformer --> SDK

    Registry --> SDK
    Registry --> Logger

    SDK --> Logger
    Config --> Errors
    Monitor --> SDK
    Plugin --> SDK

    style App fill:#e3f2fd
    style Sources fill:#fff3e0
    style Sinks fill:#fff3e0
    style SDK fill:#f1f8e9
    style Router fill:#fce4ec
```

**目录结构**：

```
internal/
├── adapters/              # 适配器实现
│   ├── sources/          # 源适配器（12种）
│   │   ├── mqtt/         # MQTT 客户端
│   │   ├── http_server/  # HTTP 服务端
│   │   ├── tcp_server/   # TCP 服务端
│   │   ├── kafka_consumer/
│   │   └── ...
│   ├── sinks/            # 目标适配器（11种）
│   │   ├── mqtt/         # MQTT 发布者
│   │   ├── http_client/  # HTTP 客户端
│   │   └── ...
│   └── register.go       # 适配器注册
├── sdk/                  # 核心接口定义
│   ├── source_adapter.go
│   ├── sink_adapter.go
│   ├── base_adapter.go
│   └── logger.go
├── core/
│   └── registry/         # 适配器注册表
├── router/               # 消息路由
├── transformer/          # 数据转换
├── config/               # 配置管理
├── model/                # 数据模型
├── logger/               # 日志系统
├── monitor/              # 监控指标
├── errors/               # 错误处理
├── plugin/               # 插件系统
└── app/                  # 应用启动器
```

#### 3. 进程视图（Process View）

进程视图展示运行时的进程、线程和通信机制。

**消息流转时序图**：

```mermaid
sequenceDiagram
    participant Device as IoT设备
    participant Source as Source Adapter
    participant Router as Router
    participant Transform as Transformer
    participant Sink as Sink Adapter
    participant Cloud as 云平台

    Device->>Source: 1. 发布原始数据
    activate Source
    Source->>Source: 2. 解析协议
    Source->>Router: 3. 发送ParsedMessage
    deactivate Source

    activate Router
    Router->>Router: 4. 匹配路由规则
    Router->>Router: 5. 主题过滤
    Router->>Transform: 6. 应用转换链
    deactivate Router

    activate Transform
    Transform->>Transform: 7. 字段映射
    Transform->>Transform: 8. 类型转换
    Transform->>Transform: 9. 数据过滤
    Transform->>Sink: 10. 发送TransformedMessage
    deactivate Transform

    activate Sink
    Sink->>Cloud: 11. 推送数据
    Cloud-->>Sink: 12. 确认接收
    deactivate Sink
```

**Goroutine 并发模型**：

```mermaid
graph TD
    Main[主协程] --> Start[启动所有适配器]

    Start --> SG1[Source协程1]
    Start --> SG2[Source协程2]
    Start --> SG3[Source协程N]

    SG1 --> Msg1[消息通道1]
    SG2 --> Msg2[消息通道2]
    SG3 --> Msg3[消息通道N]

    Msg1 --> RouterPool[路由工作池<br/>100 workers]
    Msg2 --> RouterPool
    Msg3 --> RouterPool

    RouterPool --> Transform[转换协程]
    Transform --> Sink1[Sink协程1]
    Transform --> Sink2[Sink协程2]

    Sink1 --> Monitor[监控协程]
    Sink2 --> Monitor

    Main --> API[API服务协程]
    Main --> Metrics[指标采集协程]

    style Main fill:#ffecb3
    style RouterPool fill:#b2dfdb
    style Monitor fill:#c8e6c9
```

**适配器状态转换图**：

```mermaid
stateDiagram-v2
    [*] --> Created: New()
    Created --> Starting: Start()
    Starting --> Started: 初始化成功
    Starting --> Failed: 初始化失败
    Started --> Stopping: Stop()
    Started --> Error: 运行错误
    Stopping --> Stopped: 清理完成
    Stopped --> [*]
    Failed --> [*]
    Error --> Stopping: Stop()
    Error --> Starting: 重试

    note right of Started
        Running state
        - 接收/发送数据
        - 心跳检测
        - 自动重连
    end note

    note right of Error
        Error state
        - 记录错误
        - 触发告警
        - 尝试恢复
    end note
```

#### 4. 部署视图（Deployment View）

部署视图展示物理部署架构。

```mermaid
graph TB
    subgraph "IoT设备层"
        Device1[传感器设备]
        Device2[PLC控制器]
        Device3[网关设备]
    end

    subgraph "IoT Protocol Proxy"
        Proxy1[代理实例1<br/>192.168.1.10]
        Proxy2[代理实例2<br/>192.168.1.11]
    end

    subgraph "消息中间件"
        MQTTBroker[MQTT Broker<br/>1883]
        KafkaCluster[Kafka Cluster<br/>9092]
    end

    subgraph "云平台层"
        Aliyun[阿里云IoT]
        Tencent[腾讯云IoT]
        Custom[自定义平台]
    end

    subgraph "监控系统"
        Prometheus[Prometheus<br/>9090]
        Grafana[Grafana<br/>3000]
    end

    Device1 --> Proxy1
    Device2 --> Proxy1
    Device3 --> Proxy2

    Proxy1 --> MQTTBroker
    Proxy1 --> KafkaCluster
    Proxy2 --> MQTTBroker

    Proxy1 --> Aliyun
    Proxy1 --> Tencent
    Proxy2 --> Custom

    Proxy1 --> Prometheus
    Proxy2 --> Prometheus
    Prometheus --> Grafana

    style Proxy1 fill:#4fc3f7
    style Proxy2 fill:#4fc3f7
    style Aliyun fill:#ff9800
    style Tencent fill:#00a5ff
```

**Docker部署架构**：

```mermaid
graph LR
    subgraph "Docker Host"
        subgraph "Container 1"
            Proxy1[iot-proxy<br/>8080:8080]
            Config1[config/<br/>/app/config]
        end

        subgraph "Container 2"
            Proxy2[iot-proxy<br/>8081:8080]
            Config2[config/<br/>/app/config]
        end

        subgraph "Container N"
            ProxyN[iot-proxy<br/>808N:8080]
            ConfigN[config/<br/>/app/config]
        end
    end

    subgraph "External"
        MQTT[MQTT Broker]
        DB[(Database)]
    end

    Proxy1 --> MQTT
    Proxy2 --> MQTT
    ProxyN --> MQTT

    Proxy1 --> DB
    Proxy2 --> DB

    style Proxy1 fill:#81d4fa
    style Proxy2 fill:#81d4fa
    style ProxyN fill:#81d4fa
```

#### 5. 用例视图（Use Case View）

用例视图展示用户角色和系统功能。

```mermaid
graph LR
    subgraph "用户角色"
        Admin[系统管理员]
        Developer[开发者]
        Operator[运维人员]
    end

    subgraph "核心用例"
        UC1[配置适配器]
        UC2[管理路由]
        UC3[监控状态]
        UC4[开发插件]
        UC5[故障排查]
    end

    Admin --> UC1
    Admin --> UC2
    Admin --> UC3

    Developer --> UC1
    Developer --> UC2
    Developer --> UC4

    Operator --> UC3
    Operator --> UC5

    subgraph "API接口"
        API1[REST API]
        API2[Metrics API]
        API3[Health API]
    end

    UC1 --> API1
    UC2 --> API1
    UC3 --> API2
    UC3 --> API3
```

**核心用例说明**：

| 用例 | 描述 | 主要用户 |
|------|------|----------|
| 配置适配器 | 添加/删除/启用/禁用Source和Sink适配器 | 管理员、开发者 |
| 管理路由 | 创建/更新/删除消息路由规则 | 管理员、开发者 |
| 监控状态 | 查看适配器状态、消息统计、健康检查 | 运维人员 |
| 开发插件 | 开发自定义适配器或转换器 | 开发者 |
| 故障排查 | 查看日志、错误信息、性能指标 | 运维人员 |

---

### UML核心图

#### 1. 用例图（Use Case Diagram）

```mermaid
graph TB
    subgraph "系统边界 - IoT Protocol Proxy"
        UC1[协议转换]
        UC2[数据转发]
        UC3[消息加解密]
        UC4[数据转换]
        UC5[插件扩展]
        UC6[监控告警]
        UC7[配置管理]
    end

    Admin((管理员))
    Dev((开发者))
    System((外部系统))

    Admin --> UC1
    Admin --> UC2
    Admin --> UC3
    Admin --> UC4
    Admin --> UC6
    Admin --> UC7

    Dev --> UC4
    Dev --> UC5
    Dev --> UC7

    System --> UC1
    System --> UC2
    System --> UC3
```

#### 2. 类图（Class Diagram）

```mermaid
classDiagram
    class SourceAdapter {
        <<interface>>
        +Start(ctx) error
        +Stop(ctx) error
        +GetID() string
        +GetType() string
        +Receive() chan ParsedMessage
        +IsEnabled() bool
    }

    class BaseSourceAdapter {
        -id string
        -adapterType string
        -enabled bool
        -msgChan chan ParsedMessage
        +Send(msg ParsedMessage)
        +SetEnabled(bool)
    }

    class SinkAdapter {
        <<interface>>
        +Start(ctx) error
        +Stop(ctx) error
        +Send(ctx, msg) error
    }

    class BaseSinkAdapter {
        -id string
        -adapterType string
        -enabled bool
        -stats SinkStats
        +SetEnabled(bool)
    }

    class Router {
        -routes map
        -registry Registry
        -transformer Transformer
        +Route(ctx, msg) error
        +FindTargets(msg) list
    }

    class Transformer {
        -transformers map
        +Register(name, fn)
        +Apply(ctx, msg) TransformedMessage
    }

    class Registry {
        -sources map
        -sinks map
        +RegisterSourceFactory(type, fn)
        +RegisterSinkFactory(type, fn)
        +CreateSource(cfg) SourceAdapter
        +CreateSink(cfg) SinkAdapter
    }

    class ParsedMessage {
        +SourceID string
        +Protocol ProtocolType
        +Topic string
        +Payload interface
        +DataType DataType
        +Timestamp time.Time
        +Metadata map
    }

    class TransformedMessage {
        +Targets list
        +Transforms list
    }

    SourceAdapter <|.. BaseSourceAdapter
    SinkAdapter <|.. BaseSinkAdapter
    Router --> Registry
    Router --> Transformer
    Registry --> SourceAdapter
    Registry --> SinkAdapter
    Transformer --> TransformedMessage
    TransformedMessage *-- ParsedMessage
```

#### 3. 序列图（Sequence Diagram）

**配置加载流程**：

```mermaid
sequenceDiagram
    participant User as 用户
    participant Main as main()
    participant Loader as ConfigLoader
    participant File as 文件系统
    participant Validator as Validator
    participant App as App

    User->>Main: 启动程序
    Main->>Loader: NewLoader()
    Main->>Loader: Load(path)
    Loader->>File: 读取YAML文件
    File-->>Loader: 返回文件内容
    Loader->>Loader: 解析YAML
    Loader->>Validator: Validate(cfg)
    Validator->>Validator: 检查必填字段
    Validator->>Validator: 验证配置值
    Validator-->>Loader: 验证结果
    Loader-->>Main: Config对象
    Main->>App: NewApp(cfg)
    App->>App: initComponents()
    App-->>Main: App实例
    Main->>App: Run()
```

**消息处理流程**：

```mermaid
sequenceDiagram
    participant Source as Source Adapter
    participant Router as Router
    participant Matcher as TopicMatcher
    participant Transform as Transformer
    participant Sink as Sink Adapter
    participant Monitor as Monitor

    Source->>Router: ParsedMessage
    activate Router
    Router->>Router: 查找匹配路由
    Router->>Matcher: Match(topic)
    Matcher-->>Router: 匹配结果
    Router->>Router: 确定目标Sink列表
    Router->>Transform: 应用转换链
    activate Transform
    Transform->>Transform: MAPPING
    Transform->>Transform: CONVERT
    Transform->>Transform: FILTER
    Transform-->>Router: TransformedMessage
    deactivate Transform

    par 并发发送到多个Sink
        Router->>Sink: Send(msg)
        activate Sink
        Sink->>Sink: 发送数据
        Sink-->>Router: 成功/失败
        deactivate Sink
        Router->>Monitor: 记录指标
    and
        Router->>Sink2: Send(msg)
        activate Sink2
        Sink2->>Sink2: 发送数据
        Sink2-->>Router: 成功/失败
        deactivate Sink2
        Router->>Monitor: 记录指标
    end
    deactivate Router
```

#### 4. 状态图（State Diagram）

**适配器生命周期**：

```mermaid
stateDiagram-v2
    [*] --> Created: 构造函数
    Created --> Initialized: Init()
    Initialized --> Starting: Start()
    Starting --> Running: 启动成功
    Starting --> Failed: 启动失败
    Running --> Running: 正常运行
    Running --> Stopping: Stop()
    Running --> Error: 运行错误
    Running --> Reconnecting: 连接断开
    Error --> Reconnecting: 自动重试
    Reconnecting --> Running: 重连成功
    Reconnecting --> Failed: 重连失败
    Stopping --> Stopped: 清理完成
    Stopped --> [*]
    Failed --> [*]

    note right of Running
        正常运行状态
        - 处理消息
        - 心跳检测
        - 统计更新
    end note

    note right of Error
        错误状态
        - 记录错误日志
        - 触发告警
        - 等待重试
    end note
```

#### 5. 活动图（Activity Diagram）

**系统启动流程**：

```mermaid
graph TD
    Start([启动]) --> LoadConfig[加载配置文件]
    LoadConfig --> ValidateConfig{配置验证}
    ValidateConfig -->|失败| ExitError([退出并报错])
    ValidateConfig -->|成功| InitRegistry[初始化注册表]
    InitRegistry --> RegisterAdapters[注册内置适配器]
    RegisterAdapters --> CreateAdapters[创建适配器实例]
    CreateAdapters --> StartAdapters[启动所有适配器]
    StartAdapters --> StartRouter[启动路由器]
    StartRouter --> StartAPI[启动API服务]
    StartAPI --> StartMetrics[启动指标采集]
    StartMetrics --> Running([运行中])

    Running --> HandleSignal[等待信号]
    HandleSignal --> ReloadConfig{配置重载?}
    ReloadConfig -->|是| LoadConfig
    ReloadConfig -->|否| Shutdown{停止信号?}
    Shutdown -->|是| StopAdapters[停止所有适配器]
    StopAdapters --> StopRouter[停止路由器]
    StopRouter --> StopAPI[停止API服务]
    StopAPI --> Exit([正常退出])

    style Start fill:#c8e6c9
    style Running fill:#fff9c4
    style Exit fill:#c8e6c9
    style ExitError fill:#ffcdd2
```

#### 6. 组件图（Component Diagram）

```mermaid
graph TB
    subgraph 应用层
        APP["Application<br/>应用启动器"]
    end

    subgraph 业务层
        ROUTER["Router<br/>路由器"]
        TRANSFORM["Transformer<br/>转换器"]
        REGISTRY["Registry<br/>注册表"]
    end

    subgraph 适配器层
        SA["SourceAdapter<br/>源适配器接口"]
        SINKA["SinkAdapter<br/>目标适配器接口"]
        MQTT_SA[MQTTSource]
        HTTP_SA[HTTPSource]
        MQTT_SINK[MQTTSink]
        HTTP_SINK[HTTPSink]
    end

    subgraph 基础设施层
        CONFIG["Config<br/>配置管理"]
        LOG["Logger<br/>日志系统"]
        MONITOR["Monitor<br/>监控系统"]
        ERROR["Errors<br/>错误处理"]
    end

    APP --> ROUTER
    APP --> REGISTRY

    ROUTER --> REGISTRY
    ROUTER --> TRANSFORM

    SA -.-> MQTT_SA
    SA -.-> HTTP_SA
    SINKA -.-> MQTT_SINK
    SINKA -.-> HTTP_SINK

    REGISTRY --> SA
    REGISTRY --> SINKA

    ROUTER --> CONFIG
    TRANSFORM --> CONFIG
    REGISTRY --> LOG
    APP --> MONITOR
    ROUTER --> ERROR

    style APP fill:#e3f2fd
    style ROUTER fill:#fff3e0
    style REGISTRY fill:#f1f8e9
    style SA fill:#e1f5fe
    style SINKA fill:#e1f5fe
```

#### 7. 部署图（Deployment Diagram）

```mermaid
graph TB
    subgraph "云平台"
        CloudServer[云服务器<br/>4C8G]
    end

    subgraph "IoT Proxy 实例"
        Instance1[Instance 1<br/>主进程]
        Instance2[Instance 2<br/>主进程]
    end

    subgraph "Instance 1 组件"
        Source1[Source Adapters<br/>5个协程]
        Router1[Router<br/>10个worker]
        Sink1[Sink Adapters<br/>3个协程]
        API1[API Server<br/>8080端口]
    end

    subgraph "Instance 2 组件"
        Source2[Source Adapters<br/>3个协程]
        Router2[Router<br/>10个worker]
        Sink2[Sink Adapters<br/>2个协程]
        API2[API Server<br/>8081端口]
    end

    subgraph "外部依赖"
        MQTT[MQTT Broker<br/>1883]
        Redis[(Redis<br/>6379)]
        Prometheus[Prometheus<br/>9090]
    end

    CloudServer --> Instance1
    CloudServer --> Instance2

    Instance1 --> Source1
    Instance1 --> Router1
    Instance1 --> Sink1
    Instance1 --> API1

    Instance2 --> Source2
    Instance2 --> Router2
    Instance2 --> Sink2
    Instance2 --> API2

    Source1 --> MQTT
    Sink1 --> MQTT
    Source2 --> MQTT
    Sink2 --> MQTT

    Router1 --> Redis
    Router2 --> Redis

    API1 --> Prometheus
    API2 --> Prometheus

    style CloudServer fill:#bbdefb
    style Instance1 fill:#c8e6c9
    style Instance2 fill:#c8e6c9
    style MQTT fill:#ffcc80
    style Redis fill:#ffcc80
```

---

## 快速开始

### 安装

#### 方式一：从源码构建

```bash
# 1. 克隆仓库
git clone https://github.com/paladin/iot-protocol-proxy-go.git
cd iot-protocol-proxy-go

# 2. 下载依赖
go mod download

# 3. 构建
make build

# 二进制文件位于 bin/iot-proxy
```

#### 方式二：使用 Docker

```bash
# 1. 构建镜像
docker build -t iot-protocol-proxy:latest .

# 2. 运行容器
docker run -d \
  -p 8080:8080 \
  -v $(pwd)/config:/app/config \
  iot-protocol-proxy:latest
```

#### 方式三：下载预编译二进制

从 [Releases](https://github.com/paladin/iot-protocol-proxy-go/releases) 页面下载适合您平台的二进制文件。

### 基础配置

创建配置文件 `config/iot-proxy.yaml`：

```yaml
version: "1.0.0"

# API服务器配置
server:
  host: "0.0.0.0"
  port: 8080

# 数据源配置（Source适配器）
sources:
  # MQTT订阅者
  - id: "mqtt-source-1"
    name: "MQTT 订阅 - 传感器数据"
    type: "MQTT_CLIENT"
    enabled: true
    config:
      broker: "tcp://broker.emqx.io:1883"
      client_id: "iot-proxy-sub"
      topics:
        - "sensor/+/temperature"
        - "sensor/+/humidity"
      qos: 1
      keep_alive: 60

  # HTTP服务端
  - id: "http-source-1"
    name: "HTTP 接收服务"
    type: "HTTP_SERVER"
    enabled: true
    config:
      address: ":8081"

# 数据目标配置（Sink适配器）
sinks:
  # MQTT发布者
  - id: "mqtt-sink-1"
    name: "MQTT 发布 - 云平台"
    type: "MQTT_PUBLISHER"
    enabled: true
    config:
      broker: "tcp://broker.emqx.io:1883"
      client_id: "iot-proxy-pub"
      qos: 1

  # HTTP客户端
  - id: "http-sink-1"
    name: "HTTP 推送 - 业务系统"
    type: "HTTP_CLIENT"
    enabled: true
    config:
      url: "http://localhost:9000/api/data"
      method: "POST"
      headers:
        Content-Type: "application/json"

# 路由配置
routes:
  - id: "route-1"
    name: "传感器数据转发"
    enabled: true
    from: "mqtt-source-1"
    to:
      - "mqtt-sink-1"
      - "http-sink-1"
    topic_filter: "sensor/+/temperature"
    transform:
      - type: "MAPPING"
        config:
          mappings:
            - source: "$.payload.temperature"
              target: "temp"
            - source: "$.metadata.device_id"
              target: "device"

# 监控配置
monitoring:
  metrics:
    enabled: true
    path: "/metrics"
    port: 9090
```

### 运行

```bash
# 使用配置文件运行
./bin/iot-proxy -config ./config/iot-proxy.yaml

# 开发模式运行（带热重载）
make run-dev

# 后台运行
nohup ./bin/iot-proxy -config ./config/iot-proxy.yaml > /var/log/iot-proxy.log 2>&1 &
```

### 验证

```bash
# 1. 检查健康状态
curl http://localhost:8080/health

# 预期输出：
# {"status":"healthy","components":{"api":{"status":"healthy"},"..."}}

# 2. 查看系统状态
curl http://localhost:8080/api/status

# 3. 查看所有适配器
curl http://localhost:8080/api/adapters/sources
curl http://localhost:8080/api/adapters/sinks

# 4. 查看所有路由
curl http://localhost:8080/api/routes

# 5. 查看Prometheus指标
curl http://localhost:9090/metrics
```

---

## 配置指南

### 配置文件结构

配置文件采用 YAML 格式，主要包含以下部分：

```yaml
version: "1.0.0"           # 配置版本

server:                     # API服务器配置
  host: string
  port: int

sources: [...]              # 数据源配置（Source适配器）
sinks: [...]               # 数据目标配置（Sink适配器）
routes: [...]              # 路由规则配置
monitoring:                # 监控配置
```

### Source适配器配置

#### MQTT Client（MQTT订阅者）

```yaml
sources:
  - id: "mqtt-source-1"               # 唯一标识
    name: "MQTT 订阅"                 # 名称
    type: "MQTT_CLIENT"               # 适配器类型
    enabled: true                     # 是否启用

    config:                           # 适配器特定配置
      broker: "tcp://localhost:1883"  # MQTT代理地址
      client_id: "iot-proxy"          # 客户端ID
      username: ""                    # 用户名（可选）
      password: ""                    # 密码（可选）
      topics:                         # 订阅主题列表
        - "sensor/+/data"
        - "device/+/status"
      qos: 1                          # QoS等级（0/1/2）
      keep_alive: 60                  # 心跳间隔（秒）
      clean_session: true             # 清除会话
      auto_reconnect: true            # 自动重连
      max_reconnect: 10               # 最大重连次数
```

#### HTTP Server（HTTP服务端）

```yaml
sources:
  - id: "http-source-1"
    type: "HTTP_SERVER"
    enabled: true
    config:
      address: ":8081"                # 监听地址
      path: "/api/data"               # 接收路径
      method: "POST"                  # HTTP方法
      read_timeout: 30                # 读超时（秒）
      write_timeout: 30               # 写超时（秒）
```

#### TCP Server（TCP服务端）

```yaml
sources:
  - id: "tcp-source-1"
    type: "TCP_SERVER"
    enabled: true
    config:
      address: ":9000"                # 监听地址
      max_connections: 100            # 最大连接数
      read_timeout: 30                # 读超时（秒）
      delimiter: "\n"                 # 消息分隔符
```

#### Kafka Consumer（Kafka消费者）

```yaml
sources:
  - id: "kafka-source-1"
    type: "KAFKA_CONSUMER"
    enabled: true
    config:
      brokers:                        # Kafka集群地址
        - "localhost:9092"
      topic: "sensor-data"            # 消费主题
      group_id: "iot-proxy"          # 消费组ID
      client_id: "iot-proxy"         # 客户端ID
      from_beginning: false          # 从最早的消息开始
```

#### ModBus TCP Master（ModBus主站）

```yaml
sources:
  - id: "modbus-source-1"
    type: "MODBUS_TCP_MASTER"
    enabled: true
    config:
      address: "192.168.1.100:502"   # ModBus从站地址
      slave_id: 1                    # 从站ID
      poll_interval: 5               # 轮询间隔（秒）
      registers:                     # 寄存器配置
        - address: 0
          count: 10
          type: "holding"
          name: "temperature"
```

### Sink适配器配置

#### MQTT Publisher（MQTT发布者）

```yaml
sinks:
  - id: "mqtt-sink-1"
    type: "MQTT_PUBLISHER"
    enabled: true
    config:
      broker: "tcp://localhost:1883"
      client_id: "iot-proxy-pub"
      username: ""
      password: ""
      qos: 1
      retain: false                  # 保留消息
      default_topic: "sensor/data"   # 默认主题
```

#### HTTP Client（HTTP客户端）

```yaml
sinks:
  - id: "http-sink-1"
    type: "HTTP_CLIENT"
    enabled: true
    config:
      url: "http://localhost:9000/api/data"
      method: "POST"
      headers:                       # 自定义请求头
        Content-Type: "application/json"
        Authorization: "Bearer xxx"
      timeout: 30                    # 超时时间（秒）
      retry_times: 3                 # 重试次数
      retry_delay: 1                 # 重试延迟（秒）
```

#### Kafka Producer（Kafka生产者）

```yaml
sinks:
  - id: "kafka-sink-1"
    type: "KAFKA_PRODUCER"
    enabled: true
    config:
      brokers:
        - "localhost:9092"
      topic: "processed-data"        # 发送主题
      client_id: "iot-proxy"
      required_acks: 1               # 确认级别（0/1/-1）
      max_retries: 3                 # 最大重试次数
```

### 路由配置

```yaml
routes:
  - id: "route-1"                    # 路由唯一标识
    name: "温度数据转发"             # 路由名称
    enabled: true                    # 是否启用
    from: "mqtt-source-1"           # 数据源ID
    to:                             # 目标Sink列表
      - "mqtt-sink-1"
      - "http-sink-1"

    # 主题过滤（可选）
    topic_filter: "sensor/+/temperature"  # 支持通配符(+和#)

    # 转换链（可选）
    transform:
      # 1. 字段映射
      - type: "MAPPING"
        config:
          mappings:
            - source: "$.payload.temperature"  # JSONPath表达式
              target: "temp"
              delete_original: true
            - source: "$.metadata.device_id"
              target: "device"

      # 2. 类型转换
      - type: "CONVERT"
        config:
          field: "temp"
          target_type: "float"
          scale: 0.1                    # 缩放因子

      # 3. 数据过滤
      - type: "FILTER"
        config:
          condition: "$.temp > -50 && $.temp < 150"

      # 4. 数据聚合
      - type: "AGGREGATE"
        config:
          fields: ["temp", "humidity"]
          window: 1m                    # 时间窗口
          function: "avg"               # 聚合函数（avg/sum/min/max）
```

### 转换配置详解

#### MAPPING（字段映射）

```yaml
transform:
  - type: "MAPPING"
    config:
      mappings:
        - source: "$.payload.temperature"  # 源字段（JSONPath）
          target: "temp"                   # 目标字段
          default: 0                       # 默认值
          delete_original: true           # 删除原始字段

        - source: "$.payload.humidity"
          target: "humidity"

        - source: "$.timestamp"
          target: "ts"
```

#### CONVERT（类型转换）

```yaml
transform:
  - type: "CONVERT"
    config:
      field: "temperature"
      target_type: "float"              # 目标类型（string/int/float/bool）
      scale: 0.1                       # 缩放因子
      offset: 0                        # 偏移量
      default: 0                       # 默认值
```

#### FILTER（数据过滤）

```yaml
transform:
  - type: "FILTER"
    config:
      condition: "$.temperature > 0 && $.humidity >= 0"  # 条件表达式
      operator: "AND"                  # 操作符（AND/OR）
```

#### AGGREGATE（数据聚合）

```yaml
transform:
  - type: "AGGREGATE"
    config:
      fields: ["temperature", "humidity"]
      window: 1m                       # 时间窗口（1m/5m/1h等）
      function: "avg"                  # 聚合函数
      group_by: "$.device_id"          # 分组字段
```

### 监控配置

```yaml
monitoring:
  metrics:
    enabled: true                      # 是否启用
    path: "/metrics"                   # 指标路径
    port: 9090                         # 指标端口

  health:
    enabled: true
    interval: 30                       # 健康检查间隔（秒）
```

---

## API参考

### 健康检查

#### 获取整体健康状态

```bash
GET /health
```

**响应示例**：

```json
{
  "status": "healthy",
  "components": {
    "api": {
      "status": "healthy"
    },
    "adapters": {
      "status": "healthy",
      "sources": 5,
      "sinks": 3
    },
    "router": {
      "status": "healthy",
      "routes": 8
    }
  }
}
```

#### 获取组件健康状态

```bash
GET /health/{component}
```

**可用组件**：`router`, `sources`, `sinks`

### 系统状态

#### 获取系统状态

```bash
GET /api/status
```

**响应示例**：

```json
{
  "version": "1.0.0",
  "running": true,
  "uptime": "2h15m30s"
}
```

#### 获取当前配置

```bash
GET /api/config
```

**响应示例**：返回完整的配置对象

#### 重载配置

```bash
POST /api/config/reload
```

**响应示例**：

```json
{
  "message": "Configuration reload initiated",
  "status": "processing",
  "note": "Configuration reload is asynchronous, check logs for completion status"
}
```

### 适配器管理

#### 列出所有Source适配器

```bash
GET /api/adapters/sources
```

**响应示例**：

```json
{
  "sources": [
    {
      "id": "mqtt-source-1",
      "name": "MQTT 订阅",
      "type": "MQTT_CLIENT",
      "enabled": true,
      "healthy": true,
      "stats": {
        "messages_received": 15234,
        "messages_failed": 23,
        "last_message": "2024-01-16T10:30:00Z"
      }
    }
  ],
  "total": 1
}
```

#### 列出所有Sink适配器

```bash
GET /api/adapters/sinks
```

#### 获取单个Source详情

```bash
GET /api/adapters/sources/{id}
```

#### 获取单个Sink详情

```bash
GET /api/adapters/sinks/{id}
```

#### 启用/禁用适配器

```bash
# 启用Source
POST /api/adapters/sources/{id}/enable

# 禁用Source
POST /api/adapters/sources/{id}/disable

# 启用Sink
POST /api/adapters/sinks/{id}/enable

# 禁用Sink
POST /api/adapters/sinks/{id}/disable
```

### 路由管理

#### 列出所有路由

```bash
GET /api/routes
```

**响应示例**：

```json
{
  "routes": [
    {
      "id": "route-1",
      "name": "传感器数据转发",
      "from": "mqtt-source-1",
      "to": ["mqtt-sink-1", "http-sink-1"],
      "enabled": true,
      "topic_filter": "sensor/+/temperature",
      "transform": [...]
    }
  ],
  "total": 1
}
```

#### 获取单个路由

```bash
GET /api/routes/{id}
```

#### 创建路由

```bash
POST /api/routes
Content-Type: application/json

{
  "id": "route-2",
  "name": "新路由",
  "from": "mqtt-source-1",
  "to": ["http-sink-1"],
  "enabled": true,
  "topic_filter": "sensor/+/humidity",
  "transform": [...]
}
```

#### 更新路由

```bash
PUT /api/routes/{id}
Content-Type: application/json

{
  "name": "更新的路由名称",
  "enabled": false
}
```

#### 删除路由

```bash
DELETE /api/routes/{id}
```

### 监控指标

#### Prometheus指标

```bash
GET /metrics
```

**可用指标**：

```prometheus
# 消息处理
iotproxy_messages_received_total{source_type, protocol}
iotproxy_messages_sent_total{sink_type, protocol}
iotproxy_messages_failed_total{stage, error_type}
iotproxy_message_processing_duration_seconds{operation_type, status}

# 适配器状态
iotproxy_adapter_connections_current{adapter_id, adapter_type}
iotproxy_adapter_up{adapter_id, adapter_type}

# 路由统计
iotproxy_router_messages_total{route_id}
iotproxy_router_messages_dropped_total{route_id}
```

---

## 开发指南

### 环境搭建

#### 必需工具

```bash
# 1. 安装 Go 1.21+
# https://golang.org/dl/

# 2. 安装 Make
# macOS: xcode-select --install
# Linux: apt-get install build-essential

# 3. 安装开发工具
make install-tools
```

#### 开发环境配置

```bash
# 1. 克隆仓库
git clone https://github.com/paladin/iot-protocol-proxy-go.git
cd iot-protocol-proxy-go

# 2. 下载依赖
go mod download

# 3. 验证环境
make vet
make lint
```

### 开发工作流

```bash
# 1. 创建功能分支
git checkout -b feature/my-feature

# 2. 开发并测试
make fmt
make test
make build

# 3. 提交代码
git add .
git commit -m "feat: add my feature"

# 4. 推送并创建PR
git push origin feature/my-feature
```

### 添加新的Source适配器

#### 步骤1：创建适配器目录

```bash
mkdir -p internal/adapters/sources/myprotocol
cd internal/adapters/sources/myprotocol
```

#### 步骤2：实现适配器

创建 `myprotocol.go`：

```go
package myprotocol

import (
    "context"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/model"
    "github.com/paladin/iot-protocol-proxy/internal/sdk"
)

// Source 适配器结构体
type Source struct {
    *sdk.BaseSourceAdapter
    // 添加自定义字段
    client     MyClient
    config     MyConfig
    ctx        context.Context
    cancel     context.CancelFunc
}

// NewSource 创建适配器实例（工厂函数）
func NewSource(cfg config.SourceConfig, logger sdk.Logger) (sdk.SourceAdapter, error) {
    // 1. 创建基础适配器
    base := sdk.NewBaseSourceAdapter(cfg.ID, cfg.Type, logger)

    // 2. 解析配置
    var config MyConfig
    if err := parseConfig(cfg.Config, &config); err != nil {
        return nil, err
    }

    // 3. 创建自定义客户端
    client := NewMyClient(config)

    // 4. 创建适配器实例
    ctx, cancel := context.WithCancel(context.Background())

    s := &Source{
        BaseSourceAdapter: base,
        client:           client,
        config:           config,
        ctx:              ctx,
        cancel:           cancel,
    }

    return s, nil
}

// Start 启动适配器
func (s *Source) Start(ctx context.Context) error {
    s.logger.Info("Starting MyProtocol source",
        zap.String("id", s.GetID()))

    // 初始化客户端
    if err := s.client.Connect(); err != nil {
        return err
    }

    // 启动数据接收协程
    go s.receiveData()

    // 标记为已启动
    return s.BaseSourceAdapter.Start(ctx)
}

// Stop 停止适配器
func (s *Source) Stop(ctx context.Context) error {
    s.logger.Info("Stopping MyProtocol source",
        zap.String("id", s.GetID()))

    // 取消上下文
    s.cancel()

    // 关闭客户端
    if err := s.client.Disconnect(); err != nil {
        s.logger.Error("Failed to disconnect client",
            zap.Error(err))
    }

    return s.BaseSourceAdapter.Stop(ctx)
}

// receiveData 接收数据并转发到路由
func (s *Source) receiveData() {
    for {
        select {
        case <-s.ctx.Done():
            return
        default:
            // 从协议接收原始数据
            data, err := s.client.Receive()
            if err != nil {
                s.logger.Error("Failed to receive data",
                    zap.Error(err))
                continue
            }

            // 解析为 ParsedMessage
            msg := &model.ParsedMessage{
                SourceID:  s.GetID(),
                Protocol:  s.GetType(),
                Topic:     data.Topic,
                Payload:   data.Content,
                DataType:  model.DataTypeJSON,
                Timestamp: time.Now(),
                Metadata:  data.Metadata,
            }

            // 发送到消息通道（路由器会接收）
            s.Send(msg)
        }
    }
}
```

#### 步骤3：注册适配器

编辑 `internal/adapters/sources/register.go`：

```go
package sources

import (
    "github.com/paladin/iot-protocol-proxy/internal/core/registry"
    "github.com/paladin/iot-protocol-proxy/internal/adapters/sources/myprotocol"
)

func RegisterBuiltinSources(reg *registry.Registry) {
    // ... 现有注册 ...

    // 注册新适配器
    reg.RegisterSourceFactory("MY_PROTOCOL", myprotocol.NewSource)
}
```

#### 步骤4：添加配置示例

创建 `internal/adapters/sources/myprotocol/config/basic.yaml`：

```yaml
# MyProtocol 适配器配置示例

sources:
  - id: "myprotocol-source-1"
    type: "MY_PROTOCOL"
    enabled: true
    config:
      address: "192.168.1.100:9000"
      timeout: 30
      retry_times: 3
```

#### 步骤5：编写测试

创建 `internal/adapters/sources/myprotocol/myprotocol_test.go`：

```go
package myprotocol

import (
    "testing"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/logger"
)

func TestNewSource(t *testing.T) {
    // 初始化日志
    logger.FromConfig("", "INFO", "json", 100, 10, 30, true)

    // 创建配置
    cfg := config.SourceConfig{
        ID:   "test-source",
        Type: "MY_PROTOCOL",
        Config: map[string]interface{}{
            "address": "localhost:9000",
        },
    }

    // 创建适配器
    logger := logger.GetLogger()
    source, err := NewSource(cfg, logger)

    if err != nil {
        t.Fatalf("Failed to create source: %v", err)
    }

    if source.GetID() != "test-source" {
        t.Errorf("Expected ID 'test-source', got '%s'", source.GetID())
    }
}

func TestSourceStartStop(t *testing.T) {
    // 测试启动和停止
    // ...
}
```

#### 步骤6：运行测试

```bash
# 测试新适配器
go test -v ./internal/adapters/sources/myprotocol/...

# 测试所有适配器
go test -v ./internal/adapters/sources/...
```

### 添加新的Sink适配器

添加 Sink 适配器的步骤与 Source 类似，主要区别在于：

1. 实现 `SinkAdapter` 接口
2. 实现 `Send(ctx, message)` 方法
3. 在 `internal/adapters/sinks/register.go` 中注册

```go
package myprotocol

import (
    "context"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/model"
    "github.com/paladin/iot-protocol-proxy/internal/sdk"
)

type Sink struct {
    *sdk.BaseSinkAdapter
    client MyClient
    config MyConfig
}

func NewSink(cfg config.SinkConfig, logger sdk.Logger) (sdk.SinkAdapter, error) {
    base := sdk.NewBaseSinkAdapter(cfg.ID, cfg.Type, logger)

    // 解析配置和初始化客户端
    // ...

    return &Sink{
        BaseSinkAdapter: base,
        client:          client,
        config:          config,
    }, nil
}

func (s *Sink) Send(ctx context.Context, msg *model.TransformedMessage) error {
    // 发送消息到目标系统
    data := prepareData(msg)

    if err := s.client.Send(data); err != nil {
        s.RecordFailure()
        return err
    }

    s.RecordSuccess()
    return nil
}
```

### 添加自定义转换器

#### 步骤1：实现转换函数

```go
package transformer

import (
    "context"
    "encoding/json"

    "github.com/paladin/iot-protocol-proxy/internal/model"
)

// MyTransform 自定义转换函数
func MyTransform(ctx context.Context, msg *model.TransformedMessage, config map[string]interface{}) (*model.TransformedMessage, error) {
    // 1. 获取配置
    prefix, _ := config["prefix"].(string)

    // 2. 转换数据
    if payload, ok := msg.Payload.(map[string]interface{}); ok {
        for key, value := range payload {
            newKey := prefix + key
            payload[newKey] = value
            delete(payload, key)
        }
    }

    // 3. 返回转换后的消息
    return msg, nil
}
```

#### 步骤2：注册转换器

```go
// 在 internal/transformer/transformer.go 中
func (e *Engine) RegisterBuiltinTransformers() {
    // ... 现有注册 ...

    e.Register("MY_TRANSFORM", MyTransform)
}
```

#### 步骤3：使用自定义转换器

```yaml
routes:
  - id: "route-1"
    transform:
      - type: "MY_TRANSFORM"
        config:
          prefix: "processed_"
```

### 代码规范

#### 命名规范

- **包名**：小写单词，无下划线（如 `mqtt`、`http_client`）
- **接口名**：大写驼峰，以动词开头（如 `SourceAdapter`、`SinkAdapter`）
- **函数名**：大写驼峰（导出）或小写驼峰（私有）
- **常量**：大写驼峰（如 `DataTypeJSON`）

#### 错误处理

```go
// 使用自定义错误包
import "github.com/paladin/iot-protocol-proxy/internal/errors"

// 创建新错误
return errors.NewError(errors.ErrConnection, "failed to connect")

// 包装错误
return errors.Wrap(err, errors.ErrTimeout, "connection timeout")
```

#### 日志规范

```go
// 使用结构化日志
s.logger.Info("Adapter started",
    zap.String("id", s.GetID()),
    zap.String("type", s.GetType()),
    zap.Int("connections", len(s.clients)))

// 错误日志
s.logger.Error("Failed to send message",
    zap.String("sink_id", s.GetID()),
    zap.Error(err),
    zap.Any("message", msg))
```

### 测试指南

#### 单元测试

```bash
# 运行所有测试
make test

# 运行特定包的测试
go test -v ./internal/adapters/sources/mqtt/...

# 运行带覆盖率的测试
make test-coverage

# 查看覆盖率报告
go tool cover -html=coverage.out
```

#### 集成测试

```bash
# 启动测试依赖（Docker Compose）
docker-compose -f docker-compose.test.yml up -d

# 运行集成测试
go test -v -tags=integration ./tests/integration/...

# 清理
docker-compose -f docker-compose.test.yml down
```

### 调试技巧

#### 使用 Delve 调试器

```bash
# 安装 Delve
go install github.com/go-delve/delve/cmd/dlv@latest

# 调试运行
dlv debug cmd/iot-proxy/main.go -- -config ./config/iot-proxy.yaml
```

#### 启用调试日志

```yaml
# 在配置文件中设置
logger:
  level: "debug"          # debug/info/warn/error
  format: "console"       # console/json
```

---

## 运维指南

### 部署建议

#### 单机部署

```bash
# 1. 创建专用用户
useradd -r -s /bin/false iot-proxy

# 2. 创建目录
mkdir -p /opt/iot-proxy/{bin,config,logs}
chown -R iot-proxy:iot-proxy /opt/iot-proxy

# 3. 复制文件
cp bin/iot-proxy /opt/iot-proxy/bin/
cp config/iot-proxy.yaml /opt/iot-proxy/config/

# 4. 创建 systemd 服务
cat > /etc/systemd/system/iot-proxy.service << 'EOF'
[Unit]
Description=IoT Protocol Proxy
After=network.target

[Service]
Type=simple
User=iot-proxy
WorkingDirectory=/opt/iot-proxy
ExecStart=/opt/iot-proxy/bin/iot-proxy -config /opt/iot-proxy/config/iot-proxy.yaml
Restart=always
RestartSec=10

StandardOutput=append:/opt/iot-proxy/logs/iot-proxy.log
StandardError=append:/opt/iot-proxy/logs/iot-proxy-error.log

[Install]
WantedBy=multi-user.target
EOF

# 5. 启动服务
systemctl daemon-reload
systemctl enable iot-proxy
systemctl start iot-proxy
```

#### Docker部署

```bash
# 1. 使用 Docker Compose
cat > docker-compose.yml << 'EOF'
version: '3.8'

services:
  iot-proxy:
    image: iot-protocol-proxy:latest
    container_name: iot-proxy
    ports:
      - "8080:8080"
      - "9090:9090"
    volumes:
      - ./config:/app/config
      - ./logs:/app/logs
    restart: unless-stopped
    environment:
      - LOG_LEVEL=info
EOF

# 2. 启动
docker-compose up -d

# 3. 查看日志
docker-compose logs -f
```

#### Kubernetes部署

```yaml
# deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: iot-proxy
spec:
  replicas: 3
  selector:
    matchLabels:
      app: iot-proxy
  template:
    metadata:
      labels:
        app: iot-proxy
    spec:
      containers:
      - name: iot-proxy
        image: iot-protocol-proxy:latest
        ports:
        - containerPort: 8080
          name: api
        - containerPort: 9090
          name: metrics
        volumeMounts:
        - name: config
          mountPath: /app/config
        resources:
          requests:
            memory: "128Mi"
            cpu: "100m"
          limits:
            memory: "512Mi"
            cpu: "500m"
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 30
        readinessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 10
      volumes:
      - name: config
        configMap:
          name: iot-proxy-config
---
apiVersion: v1
kind: Service
metadata:
  name: iot-proxy
spec:
  selector:
    app: iot-proxy
  ports:
  - port: 8080
    targetPort: 8080
    name: api
  - port: 9090
    targetPort: 9090
    name: metrics
  type: LoadBalancer
```

### 监控指标

#### 关键指标

| 指标名称 | 类型 | 说明 |
|---------|------|------|
| `iotproxy_messages_received_total` | Counter | 接收消息总数 |
| `iotproxy_messages_sent_total` | Counter | 发送消息总数 |
| `iotproxy_messages_failed_total` | Counter | 失败消息总数 |
| `iotproxy_message_processing_duration_seconds` | Histogram | 消息处理耗时 |
| `iotproxy_adapter_connections_current` | Gauge | 当前连接数 |
| `iotproxy_adapter_up` | Gauge | 适配器状态（0/1） |
| `iotproxy_router_messages_total` | Counter | 路由消息总数 |
| `iotproxy_router_messages_dropped_total` | Counter | 丢弃消息总数 |

#### Prometheus告警示例

```yaml
# prometheus-alerts.yaml
groups:
  - name: iot-proxy
    rules:
      - alert: HighMessageFailureRate
        expr: |
          rate(iotproxy_messages_failed_total[5m]) /
          rate(iotproxy_messages_received_total[5m]) > 0.1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High message failure rate"
          description: "Message failure rate is {{ $value | humanizePercentage }}"

      - alert: AdapterDown
        expr: iotproxy_adapter_up == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Adapter is down"
          description: "Adapter {{ $labels.adapter_id }} is down"

      - alert: RouterBacklog
        expr: |
          rate(iotproxy_router_messages_total[5m]) -
          rate(iotproxy_messages_sent_total[5m]) > 100
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Router message backlog"
```

### 日志分析

#### 日志格式

```json
{
  "level": "info",
  "ts": "2024-01-16T10:30:00.123Z",
  "caller": "mqtt/source.go:123",
  "msg": "Message received",
  "source_id": "mqtt-source-1",
  "topic": "sensor/123/temperature",
  "payload_size": 256
}
```

#### 日志查询

```bash
# 使用 jq 查询错误日志
cat /var/log/iot-proxy/proxy.log | jq 'select(.level == "error")'

# 查询特定适配器的日志
cat /var/log/iot-proxy/proxy.log | jq 'select(.source_id == "mqtt-source-1")'

# 统计错误类型
cat /var/log/iot-proxy/proxy.log | jq -r '.error_type' | sort | uniq -c
```

### 故障排查

#### 常见问题

**1. 适配器无法连接**

```bash
# 检查网络连通性
ping broker.emqx.io
telnet broker.emqx.io 1883

# 检查适配器状态
curl http://localhost:8080/api/adapters/sources/mqtt-source-1

# 查看错误日志
tail -f /var/log/iot-proxy/proxy.log | jq 'select(.level == "error")'
```

**2. 消息丢失**

```bash
# 检查路由配置
curl http://localhost:8080/api/routes

# 检查转换配置
# 验证转换条件是否过于严格

# 查看路由统计
curl http://localhost:8080/api/routes | jq '.routes[].stats'
```

**3. 性能问题**

```bash
# 查看CPU和内存使用
top -p $(pgrep iot-proxy)

# 查看协程数量
curl http://localhost:8080/api/status | jq '.goroutines'

# 查看消息处理耗时
curl http://localhost:9090/metrics | grep iotproxy_message_processing_duration_seconds
```

#### 性能优化

```yaml
# 1. 调整工作池大小
# 在 internal/router/router.go 中
workerPool: make(chan struct{}, 200)  # 增加到200

# 2. 启用消息批处理
sinks:
  - id: "kafka-sink-1"
    config:
      batch_size: 100               # 批量大小
      batch_timeout: 1s             # 批量超时

# 3. 优化日志级别
logger:
  level: "warn"                    # 生产环境使用warn或error
```

---

## 常见场景

### 场景1：MQTT → HTTP（数据转发）

**需求**：从 MQTT Broker 订阅传感器数据，转发到 HTTP API

```yaml
sources:
  - id: "mqtt-sensor"
    type: "MQTT_CLIENT"
    config:
      broker: "tcp://broker.emqx.io:1883"
      topics:
        - "sensor/+/data"

sinks:
  - id: "http-api"
    type: "HTTP_CLIENT"
    config:
      url: "http://api.example.com/sensor-data"
      method: "POST"

routes:
  - id: "mqtt-to-http"
    from: "mqtt-sensor"
    to: ["http-api"]
```

### 场景2：ModBus → Kafka（工业数据采集）

**需求**：从 ModBus TCP 设备采集数据，发送到 Kafka

```yaml
sources:
  - id: "modbus-master"
    type: "MODBUS_TCP_MASTER"
    config:
      address: "192.168.1.100:502"
      slave_id: 1
      poll_interval: 5
      registers:
        - address: 0
          count: 10
          name: "temperature"

sinks:
  - id: "kafka-producer"
    type: "KAFKA_PRODUCER"
    config:
      brokers: ["localhost:9092"]
      topic: "modbus-data"

routes:
  - id: "modbus-to-kafka"
    from: "modbus-master"
    to: ["kafka-producer"]
```

### 场景3：数据转换和过滤

**需求**：对传感器数据进行转换和过滤

```yaml
routes:
  - id: "transform-route"
    from: "mqtt-sensor"
    to: ["http-api"]
    transform:
      # 提取并重命名字段
      - type: "MAPPING"
        config:
          mappings:
            - source: "$.payload.temperature"
              target: "temp"
            - source: "$.payload.humidity"
              target: "hum"

      # 类型转换（乘以缩放因子）
      - type: "CONVERT"
        config:
          field: "temp"
          target_type: "float"
          scale: 0.01

      # 过滤异常值
      - type: "FILTER"
        config:
          condition: "$.temp > -50 && $.temp < 150"
```

### 场景4：多目标转发

**需求**：同时转发到多个目标（MQTT + HTTP + Kafka）

```yaml
routes:
  - id: "multi-target"
    from: "mqtt-sensor"
    to:
      - "mqtt-cloud"
      - "http-api"
      - "kafka-producer"
```

### 场景5：插件扩展

**需求**：开发自定义协议适配器

```go
// 1. 实现插件接口
package main

import "github.com/paladin/iot-protocol-proxy/internal/plugin"

type MyPlugin struct{}

func (p *MyPlugin) GetMeta() plugin.PluginMeta {
    return plugin.PluginMeta{
        Name:    "my-protocol",
        Version: "1.0.0",
        Type:    plugin.PluginTypeSource,
    }
}

func (p *MyPlugin) Init(logger plugin.Logger) error {
    return nil
}

func (p *MyPlugin) Start(ctx context.Context) error {
    return nil
}

func (p *MyPlugin) Stop(ctx context.Context) error {
    return nil
}

// 2. 导出插件函数
func NewPlugin() plugin.Plugin {
    return &MyPlugin{}
}
```

```bash
# 3. 编译为 .so 文件
go build -buildmode=plugin -o my-plugin.so

# 4. 配置插件
plugins:
  enabled: true
  paths:
    - "./plugins"
```

---

## FAQ

### 1. 如何更换监听端口？

修改配置文件中的 `server.port`：

```yaml
server:
  host: "0.0.0.0"
  port: 9000    # 修改为其他端口
```

### 2. 如何启用HTTPS？

```yaml
server:
  host: "0.0.0.0"
  port: 8443
  tls:
    enabled: true
    cert_file: "/path/to/cert.pem"
    key_file: "/path/to/key.pem"
```

### 3. 如何实现数据持久化？

```yaml
sinks:
  - id: "file-sink"
    type: "FILE_WRITER"
    config:
      path: "/var/log/iot-proxy/data"
      rotation: daily
      retention: 30d
```

### 4. 如何实现消息去重？

```yaml
routes:
  - id: "dedup-route"
    transform:
      - type: "DEDUP"
        config:
          field: "$.message_id"
          window: 5m
```

### 5. 如何实现消息聚合？

```yaml
routes:
  - id: "aggregate-route"
    transform:
      - type: "AGGREGATE"
        config:
          fields: ["temperature", "humidity"]
          window: 1m
          function: "avg"
          group_by: "$.device_id"
```

### 6. 如何配置多个MQTT Broker？

```yaml
sources:
  - id: "mqtt-broker1"
    type: "MQTT_CLIENT"
    config:
      broker: "tcp://broker1.example.com:1883"

  - id: "mqtt-broker2"
    type: "MQTT_CLIENT"
    config:
      broker: "tcp://broker2.example.com:1883"
```

### 7. 如何查看连接数？

```bash
# 查看所有适配器状态
curl http://localhost:8080/api/adapters/sources | jq '.sources[] | {id, connections: .stats.connections}'

# 查看Prometheus指标
curl http://localhost:9090/metrics | grep iotproxy_adapter_connections_current
```

### 8. 如何实现故障转移？

```yaml
sinks:
  - id: "http-primary"
    type: "HTTP_CLIENT"
    config:
      url: "http://primary.example.com/api"

  - id: "http-backup"
    type: "HTTP_CLIENT"
    config:
      url: "http://backup.example.com/api"

routes:
  - id: "failover-route"
    from: "mqtt-source"
    to: ["http-primary", "http-backup"]
```

### 9. 如何限制消息速率？

```yaml
routes:
  - id: "rate-limit-route"
    transform:
      - type: "RATE_LIMIT"
        config:
          rate: 1000           # 每秒1000条消息
          burst: 100           # 突发100条
```

### 10. 如何配置TLS/MQTT？

```yaml
sources:
  - id: "mqtts-source"
    type: "MQTT_CLIENT"
    config:
      broker: "ssl://broker.example.com:8883"
      tls_enabled: true
      ca_file: "/path/to/ca.crt"
      cert_file: "/path/to/client.crt"
      key_file: "/path/to/client.key"
      skip_cert_verify: false
```

---

## 许可证

MIT License - 详见 [LICENSE](LICENSE) 文件

