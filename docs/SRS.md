# IoT协议代理中间件系统需求文档

**文档版本：** V1.0
**日期：** 2026-01-15
**状态：** 正式发布 - Go语言实现的IoT协议代理中间件，零依赖设计，高并发架构

---

## 文档变更记录

| 版本 | 日期 | 修订内容 | 作者 |
|------|------|----------|------|
| **V1.0** | **2026-01-15** | **正式发布：Go语言实现的IoT协议代理中间件；零依赖设计；支持Source/Sink双向架构；插件化扩展能力；20+协议支持** | 系统架构师 |

---

## 目录

1. [1. 引言](#1-引言)
2. [2. 系统定位与设计理念](#2-系统定位与设计理念)
3. [3. 系统架构设计](#3-系统架构设计)
4. [4. 功能需求详解](#4-功能需求详解)
5. [5. 配置持久化设计](#5-配置持久化设计)
6. [6. 插件化扩展设计](#6-插件化扩展设计)
7. [7. 协议适配器设计](#7-协议适配器设计)
8. [8. 云平台适配器设计](#8-云平台适配器设计)
9. [9. 安全设计](#9-安全设计)
10. [10. 非功能需求](#10-非功能需求)
11. [11. 部署架构](#11-部署架构)
12. [12. 配置管理API](#12-配置管理api)

---

## 1. 引言

### 1.1 项目背景

当前IoT领域面临严重的协议碎片化和平台锁定问题：

- **协议异构：** 设备使用ModBus、OPC UA、MQTT、HTTP等多种协议
- **平台锁定：** 各大云厂商（阿里云、腾讯云、AWS、Azure）使用不同的设备接入协议和数据格式
- **迁移困难：** 从一个IoT平台迁移到另一个需要重新开发设备端代码
- **数据孤岛：** 不同系统的设备和数据难以互通

### 1.2 解决方案

IoT协议代理中间件是一个**轻量级、配置驱动的通用中间件**，专注于：

1. **协议转换：** 将设备从一种协议转换为另一种协议
2. **消息加解密：** 支持多种加密算法和协议
3. **数据转发：** 将处理后的数据转发到目标平台
4. **平台适配：** 适配主流IoT云平台的设备接入协议

### 1.3 核心价值

| 价值点 | 描述 |
|--------|------|
| **通用性** | 不绑定特定平台，可适配任意IoT云平台 |
| **零依赖** | **单一服务，完全独立运行，无需数据库、消息队列等外部依赖** |
| **配置化** | 所有功能通过YAML配置文件驱动，无需修改代码 |
| **可扩展** | 插件化架构，支持自定义协议和云平台适配器 |
| **高性能** | **基于Go协程(goroutine)的轻量级并发架构** |
| **高可用** | **异常重试、断线重连、磁盘保护等容错机制** |

### 1.4 架构设计说明

**核心设计特性：**

1. **Go语言实现**
   - 原生协程并发模型
   - 单一二进制文件部署
   - 高效的资源利用和快速启动

2. **并发模型**
   - 使用goroutine实现轻量级并发
   - 使用channel进行协程间通信
   - 原生支持高并发场景

3. **零依赖设计**
   - 纯YAML配置文件方案
   - 服务可完全独立运行，无需任何外部组件

4. **增强异常处理和容错机制**
   - 网络通信失败时的自动重试（指数退避）
   - 连接断开时的自动重连
   - 磁盘空间不足时的应急方案（日志轮转、消息丢弃策略）
   - 资源溢出保护（通过channel背压机制）

5. **SSE双向支持**
   - Source: 接收外部SSE流
   - Sink: 向前端推送SSE（实时数据展示）

---

## 2. 系统定位与设计理念

### 2.1 系统定位

```
┌─────────────────────────────────────────────────────────────┐
│                    IoT协议代理中间件                          │
│                  (IoT Protocol Proxy)                        │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   [输入协议] ──→ [协议解析] ──→ [数据转换] ──→ [加解密] ──→ [输出协议] │
│        ↓            ↓             ↓            ↓              │
│   MQTT/HTTP/   消息解析器      字段映射      加密引擎        MQTT/HTTP/  │
│   ModBus/                    格式转换      签名验证        Alibaba/    │
│   OPC UA/                    类型转换      解密处理        AWS/        │
│   TCP/                       数据校验                     Azure/      │
│   UDP                                                     腾讯云       │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 设计理念

#### 2.2.1 单一职责
**只做协议转换、数据转发、消息加解密，不涉及：**
- ❌ 设备管理（由目标平台负责）
- ❌ 规则引擎（由目标平台或外部系统负责）
- ❌ 数据存储（可选择性记录日志）
- ❌ Web控制台（通过配置文件管理）

#### 2.2.2 配置驱动
```yaml
# 所有行为通过配置定义，无需修改代码
routes:
  - from: mqtt://broker.emqx.io/sensor/+
    to: aliyun://iot.aliyun.com/product/device
    transform:
      - extract: $.payload.temperature
      - rename: temp
      - scale: 0.1
    encrypt: aes256
```

#### 2.2.3 插件化架构
```go
// 协议适配器插件
type ProtocolAdapter interface {
    Parse(data []byte) (*Message, error)
    Encode(message *Message) ([]byte, error)
}

// 云平台适配器插件
type CloudAdapter interface {
    Connect(config Config) error
    Publish(message *Message) error
}
```

---

## 3. 系统架构设计

### 3.1 整体架构

```
┌────────────────────────────────────────────────────────────────┐
│                        IoT协议代理中间件                          │
├────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐        │
│  │ 输入协议层    │  │ 处理引擎层    │  │ 输出协议层    │        │
│  │              │  │              │  │              │        │
│  │ • MQTT       │  │ • 数据转换器  │  │ • MQTT       │        │
│  │ • HTTP       │  │ • 加密引擎   │  │ • HTTP       │        │
│  │ • ModBus TCP │  │ • 映射引擎   │  │ • 阿里云IoT   │        │
│  │ • OPC UA     │  │ • 验证引擎   │  │ • AWS IoT    │        │
│  │ • WebSocket  │  │              │  │ • Azure IoT  │        │
│  │ • TCP/UDP    │  │              │  │ • 腾讯云IoT  │        │
│  └──────────────┘  └──────────────┘  └──────────────┘        │
│         │                   │                   │             │
│         └───────────────────┼───────────────────┘             │
│                             │                                 │
│                    ┌────────▼────────┐                       │
│                    │   路由配置层     │                       │
│                    │   - YAML配置    │                       │
│                    │   - 动态加载    │                       │
│                    └─────────────────┘                       │
│                                                                 │
└────────────────────────────────────────────────────────────────┘
```

### 3.2 核心组件

#### 3.2.1 协议适配器 (Protocol Adapter)
负责将特定协议的消息解析为统一的内部格式。

```go
// ProtocolAdapter 协议适配器接口
type ProtocolAdapter interface {
    // Parse 解析原始数据为统一消息格式
    Parse(rawData []byte, metadata map[string]string) (*ParsedMessage, error)

    // Encode 将统一消息格式编码为目标协议
    Encode(message *ParsedMessage, config *ProtocolConfig) ([]byte, error)

    // HealthCheck 健康检查
    HealthCheck() bool

    // Start 启动适配器
    Start() error

    // Stop 停止适配器
    Stop() error
}
```

#### 3.2.2 数据转换器 (Data Transformer)
负责字段映射、数据类型转换、格式转换。

```go
// DataTransformer 数据转换器接口
type DataTransformer interface {
    // Transform 应用转换规则
    Transform(input *ParsedMessage, rule *TransformRule) (*TransformedMessage, error)

    // Validate 验证转换结果
    Validate(output *TransformedMessage) (*ValidationResult, error)
}
```

#### 3.2.3 加密引擎 (Crypto Engine)
负责消息加解密、签名验证。

```go
// CryptoEngine 加密引擎接口
type CryptoEngine interface {
    // Encrypt 加密消息
    Encrypt(plaintext []byte, config *CryptoConfig) ([]byte, error)

    // Decrypt 解密消息
    Decrypt(ciphertext []byte, config *CryptoConfig) ([]byte, error)

    // Sign 签名消息
    Sign(data []byte, config *SignConfig) ([]byte, error)

    // Verify 验证签名
    Verify(data []byte, signature []byte, config *SignConfig) (bool, error)
}
```

#### 3.2.4 路由管理器 (Route Manager)
负责根据配置将消息路由到目标。

```go
// RouteManager 路由管理器接口
type RouteManager interface {
    // AddRoute 添加路由
    AddRoute(route *RouteConfig) error

    // RemoveRoute 移除路由
    RemoveRoute(routeID string) error

    // Route 路由消息
    Route(message *ParsedMessage) error
}
```

---

## 3.5 异常处理和容错机制

### 3.5.1 设计原则

**容错设计原则：**
1. **优雅降级** - 部分功能失败不影响整体运行
2. **自动恢复** - 网络断线、磁盘满等问题自动恢复
3. **数据安全** - 关键数据不丢失，可追溯
4. **资源保护** - 防止内存溢出、CPU耗尽

### 3.5.2 网络通信异常处理

#### 场景1: 连接失败重试

```go
// RetryManager 重试管理器
type RetryManager struct {
    maxAttempts     int
    initialBackoff  time.Duration
    maxBackoff      time.Duration
    backoffMultiplier float64
    logger          *zap.Logger
}

// ExecuteWithRetry 指数退避重试策略
func (r *RetryManager) ExecuteWithRetry(ctx context.Context, operation func() error) error {
    var lastErr error
    backoff := r.initialBackoff

    for attempt := 0; attempt < r.maxAttempts; attempt++ {
        if err := operation(); err == nil {
            return nil
        } else {
            lastErr = err
            if !isRetryableError(err) {
                return err
            }

            if attempt < r.maxAttempts-1 {
                r.logger.Warn("Connection failed, retrying",
                    zap.Int("attempt", attempt+1),
                    zap.Int("maxAttempts", r.maxAttempts),
                    zap.Duration("backoff", backoff))

                select {
                case <-time.After(backoff):
                case <-ctx.Done():
                    return ctx.Err()
                }

                // 指数退避
                backoff = time.Duration(float64(backoff) * r.backoffMultiplier)
                if backoff > r.maxBackoff {
                    backoff = r.maxBackoff
                }
            }
        }
    }

    return fmt.Errorf("max retry attempts reached: %w", lastErr)
}

func isRetryableError(err error) bool {
    // 检查是否是可重试的网络错误
    if netErr, ok := err.(net.Error); ok {
        return netErr.Timeout() || netErr.Temporary()
    }
    return false
}
```

**重试策略配置：**
```yaml
retryPolicy:
  maxAttempts: 5
  initialBackoffMs: 1000
  maxBackoffMs: 30000
  backoffMultiplier: 2.0
  retryableErrors:
    - connection refused
    - timeout
    - network unreachable
```

#### 场景2: 连接断开自动重连

```go
// ConnectionManager 连接管理器
type ConnectionManager struct {
    reconDelay time.Duration
    logger     *zap.Logger
}

// ManageConnection 管理适配器连接，自动重连
func (cm *ConnectionManager) ManageConnection(ctx context.Context, adapter ProtocolAdapter) {
    for {
        select {
        case <-ctx.Done():
            return
        default:
            if err := adapter.Start(); err != nil {
                cm.logger.Error("Connection failed, will retry",
                    zap.Error(err),
                    zap.Duration("retryAfter", cm.reconDelay))

                select {
                case <-time.After(cm.reconDelay):
                    // 继续下一次尝试
                case <-ctx.Done():
                    return
                }
            } else {
                cm.logger.Info("Connection established")
                return
            }
        }
    }
}
```

#### 场景3: 消息发送失败处理

```go
// MessageSender 消息发送器
type MessageSender struct {
    buffer   chan *ParsedMessage  // 内存缓冲区
    disk     *DiskPersistence     // 磁盘持久化（可选）
    logger   *zap.Logger
}

// SendWithFallback 带降级策略的消息发送
func (ms *MessageSender) SendWithFallback(message *TransformedMessage, sink ProtocolAdapter) error {
    if err := sink.Encode(message); err != nil {
        ms.logger.Error("Send failed, applying fallback strategy", zap.Error(err))

        // 策略1: 写入内存缓冲区
        if len(ms.buffer) < cap(ms.buffer) {
            select {
            case ms.buffer <- message:
                return nil
            default:
            }
        }

        // 策略2: 磁盘持久化（如果启用且磁盘空间充足）
        if ms.disk != nil && ms.disk.IsEnabled() && ms.disk.HasSpace() {
            if err := ms.disk.Persist(message); err == nil {
                return nil
            }
        }

        // 策略3: 丢弃最旧的消息（FIFO）
        select {
        case <-ms.buffer:
            // 丢弃一个旧消息
        default:
        }

        select {
        case ms.buffer <- message:
            ms.logger.Warn("Message buffer full, oldest message dropped")
            return nil
        default:
        }

        return fmt.Errorf("all fallback strategies failed")
    }
    return nil
}
```

### 3.5.3 磁盘异常处理

#### 场景1: 磁盘空间不足

```yaml
diskManagement:
  enabled: true
  logPath: /var/log/iot-proxy/
  maxLogSizeMB: 100
  maxLogFiles: 10

  # 磁盘空间监控
  diskSpaceThreshold:
    warningPercent: 80   # 80%警告
    criticalPercent: 90  # 90%严重

  # 应急策略
  emergencyAction:
    - DELETE_OLD_LOGS      # 删除旧日志
    - REDUCE_LOG_LEVEL     # 降低日志级别
    - DISABLE_PERSISTENCE  # 禁用磁盘持久化
    - NOTIFY_ADMIN         # 通知管理员
```

**实现：**
```go
type DiskMonitor struct {
    warningThreshold  uint64
    criticalThreshold uint64
    logPath           string
    logger            *zap.Logger
    persistenceService *PersistenceService
    alertService      *AlertService
}

func (m *DiskMonitor) Start(ctx context.Context) {
    ticker := time.NewTicker(1 * time.Minute)
    defer ticker.Stop()

    for {
        select {
        case <-ticker.C:
            m.checkDiskSpace()
        case <-ctx.Done():
            return
        }
    }
}

func (m *DiskMonitor) checkDiskSpace() {
    stat := syscall.Statfs_t{}
    err := syscall.Statfs(m.logPath, &stat)
    if err != nil {
        m.logger.Error("Failed to get disk stats", zap.Error(err))
        return
    }

    // 计算已使用百分比
    totalSpace := stat.Blocks * stat.Bsize
    usableSpace := stat.Bavail * stat.Bsize
    usedPercent := (1 - float64(usableSpace)/float64(totalSpace)) * 100

    if usedPercent > float64(m.criticalThreshold) {
        // 严重状态：执行应急措施
        m.executeEmergencyActions()
    } else if usedPercent > float64(m.warningThreshold) {
        // 警告状态：记录日志
        m.logger.Warn("Disk space usage",
            zap.Float64("percent", usedPercent))
    }
}

func (m *DiskMonitor) executeEmergencyActions() {
    // 1. 删除旧日志
    m.deleteOldLogs()

    // 2. 降低日志级别
    atomicLevel := zap.NewAtomicLevel()
    atomicLevel.SetLevel(zap.ErrorLevel)

    // 3. 禁用持久化
    m.persistenceService.SetEnabled(false)

    // 4. 发送告警
    m.alertService.SendCritical("Disk space critically low!")
}
```

#### 场景2: 日志文件轮转

```yaml
logging:
  level: INFO
  pattern: "%d{yyyy-MM-dd HH:mm:ss} [%thread] %-5level %logger{36} - %msg%n"

  file:
    name: /var/log/iot-proxy/proxy.log
    maxSize: 100MB
    maxHistory: 10
    totalSizeCap: 1GB

  # 磁盘保护
  diskProtection:
    enabled: true
    minFreeSpaceMB: 500   # 保留500MB
    emergencyMode: DROP    # DROP(丢弃) / BLOCK(阻塞)
```

### 3.5.4 内存溢出保护

#### 背压机制（Backpressure）

```go
type BackpressureManager struct {
    highWatermark int // 80%内存使用率
    lowWatermark  int // 60%内存使用率
    logger        *zap.Logger
}

func (b *BackpressureManager) AcceptMessage(message *ParsedMessage) error {
    if b.IsUnderHighPressure() {
        // 高负载状态：应用背压
        return b.handleUnderPressure(message)
    } else {
        // 正常状态：直接处理
        return b.processMessage(message)
    }
}

func (b *BackpressureManager) handleUnderPressure(message *ParsedMessage) error {
    // 策略1: 丢弃低优先级消息
    if message.Priority == PriorityLow {
        b.logger.Debug("Dropping low priority message due to backpressure")
        return nil
    }

    // 策略2: 同步处理（阻塞生产者）
    return b.processMessageSync(message)
}

func (b *BackpressureManager) IsUnderHighPressure() bool {
    var m runtime.MemStats
    runtime.ReadMemStats(&m)

    usagePercent := float64(m.Alloc) / float64(m.Sys) * 100
    return usagePercent > float64(b.highWatermark)
}
```

### 3.5.5 异常恢复策略

```go
type RecoveryService struct {
    logger         *zap.Logger
    persistence    *PersistenceService
    adapterManager *AdapterManager
    logLevel      *zap.AtomicLevel
}

func (r *RecoveryService) Recover(ctx context.Context) error {
    // 1. 恢复未发送的消息（从磁盘）
    if err := r.recoverPersistedMessages(ctx); err != nil {
        r.logger.Error("Failed to recover persisted messages", zap.Error(err))
    }

    // 2. 重新建立连接
    if err := r.reconnectAdapters(ctx); err != nil {
        r.logger.Error("Failed to reconnect adapters", zap.Error(err))
    }

    // 3. 恢复正常日志级别
    r.logLevel.SetLevel(zap.InfoLevel)

    // 4. 清理临时文件
    r.cleanupTempFiles()

    return nil
}
```

### 3.5.6 监控和告警

```yaml
monitoring:
  enabled: true

  metrics:
    - name: message.in.count
      type: counter
      help: "Total messages received"

    - name: message.out.count
      type: counter
      help: "Total messages sent"

    - name: message.dropped.count
      type: counter
      help: "Messages dropped due to backpressure"

    - name: connection.status
      type: gauge
      help: "Connection status (1=up, 0=down)"

    - name: retry.attempts
      type: histogram
      help: "Retry attempts distribution"

    - name: disk.usage.percent
      type: gauge
      help: "Disk usage percentage"

    - name: memory.usage.percent
      type: gauge
      help: "Memory usage percentage"

  alerts:
    - name: HighMessageDropRate
      condition: rate(message_dropped_total[5m]) > 100
      severity: warning
      message: "High message drop rate detected"

    - name: ConnectionDown
      condition: connection_status == 0
      for: 1m
      severity: critical
      message: "Connection has been down for more than 1 minute"

    - name: DiskSpaceCritical
      condition: disk_usage_percent > 90
      severity: critical
      message: "Disk space critically low"
```

### 3.6 双插件源架构设计

#### 3.6.1 设计概述

IoT Protocol Proxy采用**双插件源架构**，支持两种插件加载方式：

1. **内置适配器（Builtin Adapters）** - 编译进主程序的Go模块
2. **外部插件（External Plugins）** - 从plugins/目录加载的独立Go插件文件(.so)

**关键特性：**
- 插件可同时从两个来源加载
- 外部插件可覆盖内置适配器（相同plugin ID）
- 配置自动合并（默认配置 + 用户配置）
- 零依赖运行（无需数据库）

#### 3.6.2 架构流程图

```
┌─────────────────────────────────────────────────────────────────┐
│                    PluginRegistry (启动时)                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │              步骤1: 扫描plugins/目录                     │    │
│  │  ┌─────────────────────────────────────────────────┐    │    │
│  │  │  查找所有.so插件文件                               │    │    │
│  │  │  - iot-proxy-adapter-mqtt.so                    │    │    │
│  │  │  - iot-proxy-adapter-http.so                    │    │    │
│  │  │  - iot-proxy-adapter-kafka.so                   │    │    │
│  │  │  - iot-proxy-adapter-*.so                       │    │    │
│  │  └─────────────────────────────────────────────────┘    │    │
│  └─────────────────────────────────────────────────────────┘    │
│                         ↓                                        │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │         步骤2: 扫描plugins/目录                         │    │
│  │  ┌─────────────────────────────────────────────────┐    │    │
│  │  │  查找plugins/*/plugin.yaml                         │    │    │
│  │  │  - custom-adapter/plugin.yaml                     │    │    │
│  │  │  - enterprise-mqtt/plugin.yaml                    │    │    │
│  │  └─────────────────────────────────────────────────┘    │    │
│  └─────────────────────────────────────────────────────────┘    │
│                         ↓                                        │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │         步骤3: 合并插件注册表                           │    │
│  │  ┌─────────────────────────────────────────────────┐    │    │
│  │  │  外部插件覆盖内置插件（相同ID）                    │    │    │
│  │  │  构建adapterType → plugin映射                     │    │    │
│  │  │  加载default-config.yaml                          │    │    │
│  │  └─────────────────────────────────────────────────┘    │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

#### 3.6.3 插件扫描流程

**PluginRegistry启动流程：**

```go
type PluginRegistry struct {
    logger         *zap.Logger
    builtinPlugins []Plugin
    externalPlugins map[string]*Plugin
    typeMappings   map[AdapterType]Plugin
}

func (r *PluginRegistry) Scan() error {
    // 1. 扫描内置适配器（从internal/adapters）
    if err := r.scanBuiltinAdapters(); err != nil {
        return fmt.Errorf("failed to scan builtin adapters: %w", err)
    }

    // 2. 扫描外部插件（从plugins/目录）
    if err := r.scanExternalPlugins(); err != nil {
        return fmt.Errorf("failed to scan external plugins: %w", err)
    }

    // 3. 构建适配器类型映射
    r.buildTypeMappings()

    return nil
}
```

#### 3.6.4 插件配置文件

**内置适配器配置位置：**
```
internal/adapters/{type}/
├── adapter.go
├── plugin.yaml           # 最小元数据
└── default-config.yaml   # 默认配置值
```

**plugin.yaml示例（内置适配器）：**
```yaml
id: mqtt-adapter
name: MQTT Protocol Adapter
version: 3.3.0
description: MQTT协议适配器
type: PROTOCOL_ADAPTER
defaultConfigPath: default-config.yaml
adapters:
  - type: MQTT_CLIENT
    category: SOURCE
    package: github.com/paladin/iot-protocol-proxy/internal/adapters/mqtt
    description: 从MQTT broker订阅并接收消息
  - type: MQTT_PRODUCER
    category: SINK
    package: github.com/paladin/iot-protocol-proxy/internal/adapters/mqtt
    description: 向MQTT broker发布消息
```

**default-config.yaml示例：**
```yaml
# MQTT客户端默认配置
MQTT_CLIENT:
  broker: "tcp://localhost:1883"
  clientId: null
  topics: ["sensor/#"]
  qos: 1
  username: null
  password: null

# MQTT生产者默认配置
MQTT_PRODUCER:
  broker: "tcp://localhost:1883"
  qos: 1
  retained: false
```

#### 3.6.5 配置合并机制

**ConfigMerger实现：**

```go
type ConfigMerger struct {
    registry *PluginRegistry
    logger   *zap.Logger
}

func (m *ConfigMerger) MergeSourceConfig(
    userConfig map[string]interface{},
    adapterType string,
) (map[string]interface{}, error) {
    // 1. 加载插件默认配置
    defaultConfig, err := m.registry.GetDefaultConfigForAdapter(adapterType)
    if err != nil {
        return nil, fmt.Errorf("failed to load default config: %w", err)
    }

    // 2. 递归合并
    return m.mergeConfigs(defaultConfig, userConfig)
}

func (m *ConfigMerger) mergeConfigs(
    defaultConfig map[string]interface{},
    userConfig map[string]interface{},
) map[string]interface{} {
    merged := make(map[string]interface{})

    // 先复制默认配置
    for k, v := range defaultConfig {
        merged[k] = v
    }

    // 用户配置覆盖默认配置
    for key, userValue := range userConfig {
        if defaultValue, exists := merged[key]; exists {
            // 递归合并嵌套对象
            defaultMap, defaultIsMap := defaultValue.(map[string]interface{})
            userMap, userIsMap := userValue.(map[string]interface{})

            if defaultIsMap && userIsMap {
                merged[key] = m.mergeConfigs(defaultMap, userMap)
            } else {
                // 用户值覆盖默认值
                merged[key] = userValue
            }
        } else {
            merged[key] = userValue
        }
    }

    return merged
}
```

**配置合并示例：**

```yaml
# default-config.yaml (插件默认配置)
MQTT_CLIENT:
  broker: "tcp://localhost:1883"
  clientId: null
  topics: ["sensor/#"]
  qos: 1
  username: null
  password: null

# iot-proxy.yaml (用户配置)
sources:
  - id: mqtt-input
    type: MQTT_CLIENT
    connection:
      broker: "tcp://broker.emqx.io:1883"  # 覆盖默认值
      topics:                              # 覆盖默认值
        - "device/+/data"
      qos: 1                                # 使用默认值
```

**合并后最终配置：**
```yaml
MQTT_CLIENT:
  broker: "tcp://broker.emqx.io:1883"     # 用户配置
  clientId: null                           # 默认配置
  topics: ["device/+/data"]                # 用户配置
  qos: 1                                   # 默认配置
  username: null                           # 默认配置
  password: null                           # 默认配置
```

#### 3.6.6 插件覆盖规则

**优先级：外部插件 > 内置适配器**

```
场景1: 只有内置适配器
  → 使用内置适配器

场景2: 只有外部插件
  → 使用外部插件

场景3: 同时存在（相同plugin ID）
  → 外部插件覆盖内置适配器
  → 日志警告提示
```

#### 3.6.7 动态插件加载

**DynamicPluginLoader实现：**

```go
type DynamicPluginLoader struct {
    registry *PluginRegistry
    logger   *zap.Logger
}

func (l *DynamicPluginLoader) LoadAdapter(
    descriptor *PluginDescriptor,
    adapterType string,
) (interface{}, error) {
    // 判断是内置还是外部
    pluginSo := l.registry.GetPluginSO(descriptor.ID)

    if pluginSo != "" {
        // 外部插件: 使用Go plugin包
        plugin, err := plugin.Open(pluginSo)
        if err != nil {
            return nil, fmt.Errorf("failed to load plugin: %w", err)
        }

        // 查找Export函数
        exportFunc, err := plugin.Lookup("Export")
        if err != nil {
            return nil, fmt.Errorf("plugin missing Export function: %w", err)
        }

        // 类型断言
        adapterFunc, ok := exportFunc.(func() interface{})
        if !ok {
            return nil, fmt.Errorf("plugin Export function has wrong signature")
        }

        return adapterFunc(), nil
    } else {
        // 内置适配器: 使用注册表
        return l.registry.GetBuiltinAdapter(adapterType)
    }
}
```

### 3.7 适配器管理器设计

#### 3.7.1 职责

AdapterManager负责管理所有Source和Sink适配器的生命周期：

1. **创建适配器实例** - 根据配置创建适配器
2. **启动/停止适配器** - 管理适配器生命周期
3. **消息路由集成** - 将Source消息路由到Sink
4. **状态监控** - 提供适配器状态查询

#### 3.7.2 启动流程

```go
type AdapterManager struct {
    config         *config.ApplicationConfig
    sourceAdapters map[string]SourceAdapter
    sinkAdapters   map[string]SinkAdapter
    messageRouter  *MessageRouter
    logger         *zap.Logger
    mu             sync.RWMutex
}

func (m *AdapterManager) StartAll(ctx context.Context) error {
    m.mu.Lock()
    defer m.mu.Unlock()

    // 1. 先创建并启动Sink适配器
    for _, sinkConfig := range m.config.Sinks {
        adapter := NewSinkAdapter(sinkConfig)
        if err := adapter.Init(sinkConfig); err != nil {
            return fmt.Errorf("failed to init sink %s: %w", sinkConfig.ID, err)
        }
        if err := adapter.Start(ctx); err != nil {
            return fmt.Errorf("failed to start sink %s: %w", sinkConfig.ID, err)
        }
        m.sinkAdapters[sinkConfig.ID] = adapter
    }

    // 2. 创建消息路由器
    m.messageRouter = NewMessageRouter(m.config, m.sinkAdapters)

    // 3. 创建并启动Source适配器
    for _, sourceConfig := range m.config.Sources {
        adapter := NewSourceAdapter(sourceConfig)
        if err := adapter.Init(sourceConfig); err != nil {
            return fmt.Errorf("failed to init source %s: %w", sourceConfig.ID, err)
        }

        // 添加消息监听器
        adapter.AddMessageListener(m.routeMessage)

        if err := adapter.Start(ctx); err != nil {
            return fmt.Errorf("failed to start source %s: %w", sourceConfig.ID, err)
        }
        m.sourceAdapters[sourceConfig.ID] = adapter
    }
    return nil
}

func (m *AdapterManager) routeMessage(message *ParsedMessage) {
    m.messageRouter.Route(message)
}
```

### 3.8 消息模型定义

#### 3.8.1 ParsedMessage（解析后的消息）

Source适配器输出的统一消息格式：

```go
type ParsedMessage struct {
    // 必填字段
    MessageID  string       `json:"messageId"`  // 消息唯一ID
    SourceType string       `json:"sourceType"` // 适配器类型
    SourceID   string       `json:"sourceId"`   // 适配器ID
    Protocol   ProtocolType `json:"protocol"`   // 协议类型
    Payload    MessageBody  `json:"payload"`    // 消息体

    // 可选字段
    Metadata  map[string]string `json:"metadata,omitempty"`  // 元数据
    Timestamp int64            `json:"timestamp,omitempty"`  // 时间戳
    QoS       QoSLevel         `json:"qos,omitempty"`        // QoS级别
    Topic     string           `json:"topic,omitempty"`      // 主题（MQTT等）
    Tags      map[string]string `json:"tags,omitempty"`      // 标签
}
```

#### 3.8.2 TransformedMessage（转换后的消息）

发送到Sink适配器的消息格式：

```go
type TransformedMessage struct {
    // 必填字段
    OriginalMessageID string `json:"originalMessageId"` // 原始消息ID
    TargetSinkID      string `json:"targetSinkId"`     // 目标Sink ID
    Payload           []byte `json:"payload"`          // 消息体

    // 可选字段
    Headers            map[string]string `json:"headers,omitempty"`            // 头信息
    Topic              string           `json:"topic,omitempty"`              // 主题
    QoS                QoSLevel         `json:"qos,omitempty"`                // QoS级别
    Timestamp          int64            `json:"timestamp,omitempty"`          // 时间戳
    Encrypted          bool             `json:"encrypted,omitempty"`          // 是否加密
    EncryptionAlgorithm string          `json:"encryptionAlgorithm,omitempty"` // 加密算法
}
```

### 3.9 路由配置详细设计

#### 3.9.1 RouteConfig结构

```go
type RouteConfig struct {
    ID     string              `json:"id"`     // 路由ID
    Name   string              `json:"name"`   // 路由名称
    Enabled bool               `json:"enabled"` // 是否启用
    From   string              `json:"from"`   // Source ID
    To     []string            `json:"to"`     // Sink ID列表

    // 过滤器配置
    Filters []FilterConfig `json:"filters,omitempty"`

    // 转换配置
    Transformation *TransformationConfig `json:"transformation,omitempty"`

    // 加密配置引用
    Encryption *EncryptionConfigRef `json:"encryption,omitempty"`
}

type FilterConfig struct {
    Type      string `json:"type"`      // 过滤器类型: topic, metadata, tag
    Condition string `json:"condition"` // 过滤条件
}

type TransformationConfig struct {
    Type     string            `json:"type"`     // 转换类型: NONE, TEMPLATE, MAPPING, CUSTOM
    Template string            `json:"template"` // 模板内容
    Mappings map[string]string `json:"mappings,omitempty"` // 字段映射
}
```

#### 3.9.2 路由过滤示例

**按主题过滤：**
```yaml
routes:
  - id: sensor-route
    from: mqtt-input
    to: [aliyun-output]
    filters:
      - type: topic
        condition: "sensor/+/data"    # 通配符匹配
```

**按元数据过滤：**
```yaml
filters:
  - type: metadata
    condition: "deviceType=sensor"   # 键值对匹配
```

**按标签过滤：**
```yaml
filters:
  - type: tag
    condition: "location=building1"
```

#### 3.9.3 路由转换示例

**模板转换：**
```yaml
transformation:
  type: TEMPLATE
  template: |
    {
      "device": "${sourceId}",
      "data": ${payload},
      "timestamp": ${timestamp},
      "tags": {
        "location": "${tag.location}"
      }
    }
```

**字段映射转换：**
```yaml
transformation:
  type: MAPPING
  mappings:
    temperature: "$.payload.temp"
    humidity: "$.payload.humidity"
    deviceId: "$.metadata.deviceId"
```

### 3.10 背压机制详细设计

#### 3.10.1 设计目标

- 防止内存溢出
- 优雅降级
- 可配置的队列大小
- 优先级支持

#### 3.10.2 BackpressureManager实现

```go
type MessageRouter struct {
    backpressureManager *BackpressureManager
    // ... 其他字段
}

type BackpressureManager struct {
    semaphore chan struct{}
}

func NewBackpressureManager(maxQueueSize int) *BackpressureManager {
    return &BackpressureManager{
        semaphore: make(chan struct{}, maxQueueSize),
    }
}

func (b *BackpressureManager) TryAcquirePermit() bool {
    // 尝试获取许可（非阻塞）
    select {
    case b.semaphore <- struct{}{}:
        return true
    default:
        return false
    }
}

func (b *BackpressureManager) ReleasePermit() {
    // 释放许可
    <-b.semaphore
}

func (b *BackpressureManager) GetCurrentQueueSize() int {
    // 当前队列使用量
    return len(b.semaphore)
}
```

#### 3.10.3 背压触发流程

```
┌─────────────────────────────────────────────────────────┐
│                    消息接收                              │
└────────────────┬────────────────────────────────────────┘
                 ↓
        ┌────────────────┐
        │ tryAcquirePermit│
        └───────┬────────┘
                │
        ┌───────┴───────┐
        │               │
     成功 ✓          失败 ✗
        │               │
        ↓               ↓
   处理消息      记录背压拒绝
        ↓
   releasePermit
```

#### 3.10.4 配置参数

```yaml
routes:
  - id: example-route
    # ... 其他配置
    backpressure:
      enabled: true
      maxQueueSize: 1000       # 最大队列大小
      rejectStrategy: DROP     # 拒绝策略: DROP, BLOCK, WAIT
```

---

## 4. 功能需求详解

### 4.1 核心功能

#### FR-001: 多协议接入

| 协议类型 | 支持模式 | 优先级 | 说明 |
|----------|----------|--------|------|
| MQTT | Client/Server | P0 | 支持3.1.1/5.0，QoS 0/1/2 |
| HTTP/HTTPS | Client/Server | P0 | RESTful API |
| ModBus TCP | Master | P1 | 工业设备采集 |
| ModBus RTU | Master | P2 | 串口设备 |
| OPC UA | Client | P1 | 工业自动化 |
| WebSocket | Server/Client | P1 | 实时双向通信 |
| TCP | Server/Client | P2 | 自定义协议 |
| UDP | Server/Client | P2 | 自定义协议 |

#### FR-002: 数据转换

| 转换类型 | 说明 | 示例 |
|----------|------|------|
| 字段映射 | 重命名字段 | temperature → temp |
| 类型转换 | 数据类型转换 | string "123" → int 123 |
| 数值计算 | 数学运算 | value * 0.1 + offset |
| 格式转换 | 序列化格式 | JSON ↔ Protobuf ↔ XML |
| 聚合计算 | 多值聚合 | avg(temp1, temp2, temp3) |
| 条件过滤 | 条件判断 | if temp > 50 then alert |

#### FR-003: 消息加解密

| 算法/协议 | 用途 | 优先级 |
|-----------|------|--------|
| AES-128/256 | 对称加密 | P0 |
| RSA | 非对称加密 | P0 |
| HMAC-SHA256 | 消息签名 | P0 |
| TLS 1.3 | 传输加密 | P0 |
| SM2/SM3/SM4 | 国密算法 | P1 |

#### FR-004: 云平台适配

| 云平台 | 适配优先级 | 协议支持 |
|--------|------------|----------|
| 阿里云IoT | P0 | MQTT (ALINK)、HTTP |
| 腾讯云IoT | P0 | MQTT、HTTP |
| AWS IoT | P1 | MQTT、HTTP |
| Azure IoT | P1 | MQTT、HTTP |
| 华为云IoT | P2 | MQTT、CoAP |
| 自建平台 | P0 | 可自定义 |

### 4.2 辅助功能

#### FR-101: 配置热加载
- 支持运行时重新加载配置
- 配置变更无需重启服务
- 配置验证失败自动回滚

#### FR-102: 消息队列缓冲
- 可选内存队列缓冲
- 断线重连后消息重发
- 支持消息持久化到磁盘

#### FR-103: 监控与日志
- 消息吞吐量统计
- 延迟监控
- 错误日志记录
- 健康检查接口

---

## 5. 配置管理设计

> **设计说明：** 完全基于YAML配置文件，零依赖数据库。所有配置通过文件系统管理，支持热重载和版本控制。

### 5.1 设计目标

本系统采用零依赖的配置管理方案：

1. **YAML配置文件** - 所有配置通过YAML文件管理，无需数据库
2. **文件热重载** - 监听配置文件变更，自动热重载，无需重启服务
3. **配置分离** - 主配置、插件配置、路由配置分离管理
4. **环境变量支持** - 敏感信息通过环境变量注入，避免明文存储
5. **配置验证** - 启动前验证配置文件格式和内容，快速失败
6. **版本控制友好** - YAML格式便于Git版本控制和Diff比较

### 5.2 配置文件结构

#### 5.2.1 目录结构

```
iot-protocol-proxy/
├── config/
│   ├── iot-proxy.yaml           # 主配置文件
│   ├── plugins.yaml             # 插件元数据配置
│   ├── routes.yaml              # 路由规则配置（可选）
│   └── zap.yaml                 # 日志配置
├── plugins/                     # 插件目录
│   ├── modbus-tcp-adapter.so
│   └── zigbee-adapter.so
└── iot-proxy                   # 主程序二进制
```

#### 5.2.2 主配置文件 (iot-proxy.yaml)

```yaml
# config/iot-proxy.yaml
version: "3.3"

# 服务基础配置
server:
  host: "0.0.0.0"
  port: 8080
  adminPort: 8081

# 重试策略配置（全局）
retryPolicy:
  maxAttempts: 5
  initialBackoffMs: 1000
  maxBackoffMs: 30000
  backoffMultiplier: 2.0
  retryableErrors:
    - "connection refused"
    - "timeout"
    - "network unreachable"
    - "i/o timeout"
    - "connection reset"

# 磁盘管理配置
diskManagement:
  enabled: true
  diskSpaceThreshold:
    warningPercent: 80
    criticalPercent: 90
  emergencyActions:
    - "CLEAR_BUFFER"
    - "SUSPEND_NEW_CONNECTIONS"

# 消息缓冲区配置
messageBuffer:
  maxBufferSize: 10000
  persistenceEnabled: false
  overflowStrategy: "DROP_OLDEST"

# 日志配置
logging:
  level: "INFO"
  file: "logs/iot-proxy.log"
  maxFileSize: "100MB"
  maxHistory: 30

# Source配置（输入端点）
sources:
  - id: mqtt-input-1
    name: "MQTT传感器数据输入"
    type: MQTT_CLIENT
    enabled: true
    config:
      broker: "tcp://broker.emqx.io:1883"
      clientId: "proxy-client-1"
      topics:
        - "sensor/+/data"
      qos: 1
      username: "${MQTT_USERNAME:}"      # 环境变量或默认值
      password: "${MQTT_PASSWORD:}"      # 环境变量或默认值
      keepAlive: 60
      autoReconnect: true

  - id: http-input-1
    name: "HTTP Webhook输入"
    type: HTTP_SERVER
    enabled: true
    config:
      port: 8082
      path: "/webhook"
      method: "POST"

  - id: kafka-input
    name: "Kafka消息队列输入"
    type: KAFKA
    enabled: true
    config:
      bootstrapServers: "localhost:9092"
      topics:
        - "sensor-data"
      groupId: "iot-proxy-group"
      autoCommit: true

# Sink配置（输出端点）
sinks:
  - id: aliyun-output-1
    name: "阿里云IoT平台输出"
    type: ALIYUN_IOT
    enabled: true
    config:
      region: "cn-shanghai"
      productKey: "${ALIYUN_PRODUCT_KEY}"
      deviceName: "proxy_device"
      deviceSecret: "${ALIYUN_DEVICE_SECRET}"
      topic: "/sys/${productKey}/${deviceName}/thing/event/property/post"

  - id: frontend-sse
    name: "前端SSE推送"
    type: SSE_SINK
    enabled: true
    config:
      port: 8080
      streamId: "realtime-data"
      heartbeatInterval: 30000

  - id: kafka-output
    name: "Kafka消息队列输出"
    type: KAFKA
    enabled: true
    config:
      bootstrapServers: "localhost:9092"
      producerTopic: "processed-data"
      compressionType: "lz4"
      acks: "1"

# 数据流配置（路由规则）
routes:
  - id: sensor-to-aliyun
    name: "传感器数据到阿里云"
    enabled: true
    source: "mqtt-input-1"
    sink: "aliyun-output-1"
    transform:
      - type: "extract"
        source: "$.payload"
        target: "data"
      - type: "convert"
        field: "data.temperature"
        targetType: "float"
      - type: "calculate"
        field: "data.temperature"
        expression: "value * 0.1"
      - type: "rename"
        from: "data.temperature"
        to: "params.Temperature"
      - type: "addTimestamp"
        field: "time"
        format: "iso8601"
    filter:
      - type: "expression"
        expression: "data.temperature > -50 && data.temperature < 150"
    encrypt:
      type: "AES_256_CBC"
      keyRef: "AES_KEY"
      ivRef: "AES_IV"
```

#### 5.2.3 插件配置文件 (plugins.yaml)

```yaml
# config/plugins.yaml
version: "1.0"

plugins:
  - id: modbus-tcp-adapter
    name: "ModBus TCP Protocol Adapter"
    version: "1.0.0"
    type: PROTOCOL_ADAPTER
    description: "ModBus TCP protocol adapter plugin"
    author: "Your Name"
    enabled: true
    soFile: "modbus-tcp-adapter.so"
    package: "github.com/paladin/iot-protocol-proxy/internal/adapters/modbus"
    loadOrder: 10
    dependencies: []
    config:
      defaultHost: "localhost"
      defaultPort: 502
      defaultSlaveId: 1

  - id: zigbee-adapter
    name: "Zigbee Protocol Adapter"
    version: "1.0.0"
    type: PROTOCOL_ADAPTER
    description: "Zigbee wireless protocol adapter plugin"
    author: "Your Name"
    enabled: true
    soFile: "zigbee-adapter.so"
    package: "github.com/paladin/iot-protocol-proxy/internal/adapters/zigbee"
    loadOrder: 20
    dependencies: []
    config:
      coordinatorPort: "/dev/ttyUSB0"
      baudRate: 115200
      channelMask: 0x7FFF
```

### 5.3 配置加载器

#### 5.3.1 ConfigLoader核心实现

```go
type ConfigLoader struct {
    logger       *zap.Logger
    currentConfig atomic.Value // stores *ProxyConfig
    configPath   string
}

// LoadConfig 加载主配置文件
func (c *ConfigLoader) LoadConfig(configPath string) (*ProxyConfig, error) {
    data, err := os.ReadFile(configPath)
    if err != nil {
        return nil, fmt.Errorf("failed to read config file: %w", err)
    }

    c.logger.Info("Loading configuration from", zap.String("path", configPath))

    // 1. 读取YAML文件
    yamlContent := string(data)

    // 2. 替换环境变量
    yamlContent = c.replaceEnvironmentVariables(yamlContent)

    // 3. 解析YAML
    var config ProxyConfig
    if err := yaml.Unmarshal([]byte(yamlContent), &config); err != nil {
        return nil, fmt.Errorf("failed to parse YAML: %w", err)
    }

    // 4. 验证配置
    if err := c.validateConfig(&config); err != nil {
        return nil, fmt.Errorf("config validation failed: %w", err)
    }

    c.currentConfig.Store(&config)
    c.logger.Info("Configuration loaded successfully")

    return &config, nil
}

// replaceEnvironmentVariables 替换环境变量占位符
// 示例: ${MQTT_USERNAME:default} -> 环境变量值或"default"
func (c *ConfigLoader) replaceEnvironmentVariables(content string) string {
    re := regexp.MustCompile(`\$\{([^:}]+)(?::([^}]*))?\}`)

    result := re.ReplaceAllStringFunc(content, func(match string) string {
        matches := re.FindStringSubmatch(match)
        if len(matches) < 2 {
            return match
        }

        varName := matches[1]
        defaultValue := ""
        if len(matches) >= 3 {
            defaultValue = matches[2]
        }

        value := os.Getenv(varName)
        if value == "" {
            value = defaultValue
        }

        return value
    })

    return result
}

// validateConfig 验证配置
func (c *ConfigLoader) validateConfig(config *ProxyConfig) error {
    // 验证Source配置
    for _, source := range config.Sources {
        if source.ID == "" {
            return fmt.Errorf("source ID is required")
        }
        if source.Type == "" {
            return fmt.Errorf("source type is required: %s", source.ID)
        }
    }

    // 验证Sink配置
    for _, sink := range config.Sinks {
        if sink.ID == "" {
            return fmt.Errorf("sink ID is required")
        }
        if sink.Type == "" {
            return fmt.Errorf("sink type is required: %s", sink.ID)
        }
    }

    // 验证Route配置
    for _, route := range config.Routes {
        if route.From == "" {
            return fmt.Errorf("route source is required: %s", route.ID)
        }
        if len(route.To) == 0 {
            return fmt.Errorf("route sink is required: %s", route.ID)
        }

        // 验证Source是否存在
        sourceExists := false
        for _, s := range config.Sources {
            if s.ID == route.From {
                sourceExists = true
                break
            }
        }
        if !sourceExists {
            return fmt.Errorf("route source not found: %s", route.From)
        }

        // 验证Sink是否存在
        for _, sinkID := range route.To {
            sinkExists := false
            for _, s := range config.Sinks {
                if s.ID == sinkID {
                    sinkExists = true
                    break
                }
            }
            if !sinkExists {
                return fmt.Errorf("route sink not found: %s", sinkID)
            }
        }
    }

    return nil
}

// GetCurrentConfig 获取当前配置
func (c *ConfigLoader) GetCurrentConfig() *ProxyConfig {
    val := c.currentConfig.Load()
    if val == nil {
        return nil
    }
    return val.(*ProxyConfig)
}
```

### 5.4 配置热重载机制

#### 5.4.1 文件监听器

```go
type ConfigWatcher struct {
    logger       *zap.Logger
    configLoader *ConfigLoader
    routeManager *RouteManager
    watcher      *fsnotify.Watcher
    configPath   string
    cancelFunc   context.CancelFunc
    wg           sync.WaitGroup
}

// Start 启动配置文件监听
func (c *ConfigWatcher) Start(configPath string) error {
    c.logger.Info("Starting config watcher for", zap.String("path", configPath))

    watcher, err := fsnotify.NewWatcher()
    if err != nil {
        return fmt.Errorf("failed to create watcher: %w", err)
    }

    c.watcher = watcher
    c.configPath = configPath

    configDir := filepath.Dir(configPath)
    if err := watcher.Add(configDir); err != nil {
        return fmt.Errorf("failed to watch directory: %w", err)
    }

    ctx, cancel := context.WithCancel(context.Background())
    c.cancelFunc = cancel

    c.wg.Add(1)
    go c.watchLoop(ctx)

    c.logger.Info("Config watcher started")
    return nil
}

// watchLoop 监听循环
func (c *ConfigWatcher) watchLoop(ctx context.Context) {
    defer c.wg.Done()

    // 防抖定时器
    var debounceTimer *time.Timer
    reloadPending := false

    for {
        select {
        case <-ctx.Done():
            return

        case event, ok := <-c.watcher.Events:
            if !ok {
                return
            }

            // 只处理iot-proxy.yaml和plugins.yaml
            fileName := filepath.Base(event.Name)
            if fileName == "iot-proxy.yaml" || fileName == "plugins.yaml" {
                if event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Create == fsnotify.Create {
                    c.logger.Info("Configuration file changed", zap.String("file", fileName))

                    // 防抖：等待1秒再重载，避免多次触发
                    if debounceTimer != nil {
                        debounceTimer.Stop()
                    }

                    reloadPending = true
                    debounceTimer = time.AfterFunc(1*time.Second, func() {
                        if reloadPending {
                            c.reloadConfig()
                            reloadPending = false
                        }
                    })
                }
            }

        case err, ok := <-c.watcher.Errors:
            if !ok {
                return
            }
            c.logger.Error("Watcher error", zap.Error(err))
        }
    }
}

// reloadConfig 重载配置
func (c *ConfigWatcher) reloadConfig() {
    c.logger.Info("Reloading configuration...")

    // 1. 加载新配置
    newConfig, err := c.configLoader.LoadConfig(c.configPath)
    if err != nil {
        c.logger.Error("Failed to reload configuration", zap.Error(err))
        c.logger.Warn("Keeping old configuration due to reload failure")
        return
    }

    // 2. 验证新配置 (已在LoadConfig中完成)

    // 3. 应用新配置
    c.routeManager.UpdateRoutes(newConfig.Routes)

    c.logger.Info("Configuration reloaded successfully")
}

// Stop 停止监听
func (c *ConfigWatcher) Stop() {
    if c.cancelFunc != nil {
        c.cancelFunc()
    }

    c.wg.Wait()

    if c.watcher != nil {
        c.watcher.Close()
    }

    c.logger.Info("Config watcher stopped")
}
```

### 5.5 配置数据模型

```go
// ProxyConfig 代理配置根对象
type ProxyConfig struct {
    Version         string                `yaml:"version" json:"version"`
    Server          *ServerConfig         `yaml:"server" json:"server"`
    RetryPolicy     *RetryPolicy          `yaml:"retryPolicy" json:"retryPolicy"`
    DiskManagement  *DiskManagementConfig `yaml:"diskManagement" json:"diskManagement"`
    MessageBuffer   *MessageBufferConfig  `yaml:"messageBuffer" json:"messageBuffer"`
    Logging         *LoggingConfig        `yaml:"logging" json:"logging"`
    Sources         []SourceConfig        `yaml:"sources" json:"sources"`
    Sinks           []SinkConfig          `yaml:"sinks" json:"sinks"`
    Routes          []RouteConfig         `yaml:"routes" json:"routes"`
}

// SourceConfig Source配置
type SourceConfig struct {
    ID      string                 `yaml:"id" json:"id"`
    Name    string                 `yaml:"name" json:"name"`
    Type    string                 `yaml:"type" json:"type"` // MQTT_CLIENT, HTTP_SERVER, KAFKA, etc.
    Enabled bool                   `yaml:"enabled" json:"enabled"`
    Config  map[string]interface{} `yaml:"config" json:"config"`
}

// SinkConfig Sink配置
type SinkConfig struct {
    ID      string                 `yaml:"id" json:"id"`
    Name    string                 `yaml:"name" json:"name"`
    Type    string                 `yaml:"type" json:"type"` // ALIYUN_IOT, AWS_IOT, KAFKA, SSE_SINK, etc.
    Enabled bool                   `yaml:"enabled" json:"enabled"`
    Config  map[string]interface{} `yaml:"config" json:"config"`
}
```

---

## 6. 插件化扩展设计

> **设计说明：** 插件系统完全独立，基于YAML配置文件和Go插件动态加载，零依赖数据库。插件元数据、依赖关系、状态管理全部通过配置文件实现。

### 6.1 设计目标

本系统采用插件化扩展能力：

1. **动态协议加载** - 新协议适配器作为独立Go插件(.so)运行时加载
2. **插件热插拔** - 支持插件的加载、卸载、更新，无需重启服务
3. **插件隔离** - 插件之间相互隔离，互不影响
4. **插件生命周期管理** - 完整的插件加载、初始化、启动、停止、卸载流程
5. **插件依赖管理** - 支持插件之间的依赖关系管理
6. **零依赖运行** - 插件配置通过YAML文件，无需数据库

### 6.2 插件架构

```
┌─────────────────────────────────────────────────────────┐
│                IoT协议代理中间件 (V1.0)                   │
│              零依赖 | 插件化 | 20+协议                     │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  ┌───────────────────────────────────────────────────┐ │
│  │              核心框架 (Core Framework)             │ │
│  │  - ConfigLoader ⚠️ (YAML配置，零依赖)              │ │
│  │  - RouteManager                                   │ │
│  │  - PluginManager                                  │ │
│  │  - MessageRouter                                  │ │
│  └───────────────────────────────────────────────────┘ │
│                          ↑                              │
│                          │ 加载/卸载                     │
│  ┌───────────────────────┼───────────────────────┐    │
│  │                       │                       │    │
│  │                       │                       │    │
│  ▼                       ▼                       ▼    │
│  ┌──────────┐        ┌──────────┐        ┌──────────┐│
│  │  内置适配器│       │  插件JAR  │        │  插件JAR  ││
│  │  Built-in │       │  Plugin  │        │  Plugin  ││
│  ├──────────┤        ├──────────┤        ├──────────┤│
│  │ • MQTT   │        │ • ModBus │        │ • OPC UA ││
│  │ • HTTP   │        │ • CoAP   │        │ • 自定义  ││
│  │ • Kafka  │        │ • Zigbee │        │          ││
│  │ • SSE    │        │ • BLE    │        │          ││
│  └──────────┘        └──────────┘        └──────────┘│
│   编译时打包           plugins/           plugins/     │
│                       目录加载            目录加载      │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

**V3.3插件目录结构：**
```
iot-protocol-proxy/
├── plugins/                           # 插件目录
│   ├── modbus-tcp-adapter.so          # ModBus TCP插件
│   ├── zigbee-adapter.so              # Zigbee插件
│   ├── opc-ua-adapter.so              # OPC UA插件
│   └── custom-protocol.so             # 自定义协议插件
├── config/
│   └── plugins.yaml                    # 插件元数据配置
└── iot-proxy.yaml                      # 主配置文件
```

### 6.3 插件接口定义

#### 6.3.1 插件基础接口

```go
// Plugin 所有插件必须实现的接口
type Plugin interface {
    // GetMetadata 获取插件元数据
    GetMetadata() *PluginMetadata

    // Initialize 初始化插件
    Initialize(ctx context.Context, pluginCtx *PluginContext) error

    // Start 启动插件
    Start(ctx context.Context) error

    // Stop 停止插件
    Stop(ctx context.Context) error

    // Unload 卸载插件
    Unload(ctx context.Context) error

    // GetStatus 获取插件状态
    GetStatus() PluginStatus

    // HealthCheck 健康检查
    HealthCheck() *HealthCheck
}

// PluginMetadata 插件元数据
type PluginMetadata struct {
    ID           string                     `yaml:"id" json:"id"`                     // 插件ID，如 "modbus-tcp-adapter"
    Name         string                     `yaml:"name" json:"name"`                 // 插件名称
    Version      string                     `yaml:"version" json:"version"`           // 插件版本
    Type         string                     `yaml:"type" json:"type"`                 // 插件类型：PROTOCOL_ADAPTER, CLOUD_ADAPTER, TRANSFORMER
    Description  string                     `yaml:"description" json:"description"`   // 描述
    Author       string                     `yaml:"author" json:"author"`             // 作者
    Dependencies []PluginDependency         `yaml:"dependencies" json:"dependencies"` // 依赖的其他插件
    ConfigSchema map[string]string          `yaml:"configSchema" json:"configSchema"` // 配置schema
}

// PluginContext 插件上下文，提供插件运行时环境
type PluginContext struct {
    Config        map[string]interface{}
    ConfigLoader  *ConfigLoader
    RouteManager  *RouteManager
    Logger        *zap.Logger
    PluginWorkDir string
    PluginDataDir string
}

// PublishEvent 发布事件
func (c *PluginContext) PublishEvent(event *PluginEvent) {
    // 实现事件发布
}

// PluginStatus 插件状态
type PluginStatus string

const (
    PluginStatusLoaded      PluginStatus = "LOADED"      // 已加载
    PluginStatusInitialized PluginStatus = "INITIALIZED" // 已初始化
    PluginStatusStarted     PluginStatus = "STARTED"     // 已启动
    PluginStatusStopped     PluginStatus = "STOPPED"     // 已停止
    PluginStatusUnloaded    PluginStatus = "UNLOADED"    // 已卸载
    PluginStatusError       PluginStatus = "ERROR"       // 错误状态
)

// HealthCheck 健康检查结果
type HealthCheck struct {
    Healthy bool   `json:"healthy"`
    Message string `json:"message"`
}
```

#### 6.3.2 协议适配器插件接口

```go
// ProtocolAdapterPlugin 协议适配器插件接口
type ProtocolAdapterPlugin interface {
    Plugin

    // CreateAdapter 创建协议适配器实例
    CreateAdapter(config map[string]interface{}) (ProtocolAdapter, error)

    // ValidateConfig 验证配置
    ValidateConfig(config map[string]interface{}) *ValidationResult

    // GetSupportedProtocolType 获取支持的协议类型
    GetSupportedProtocolType() string
}

// ProtocolAdapter 协议适配器接口（复用）
type ProtocolAdapter interface {
    // Parse 解析消息
    Parse(rawData []byte, metadata map[string]string) (*ParsedMessage, error)

    // Encode 编码消息
    Encode(message *ParsedMessage, config *ProtocolConfig) ([]byte, error)

    // Init 初始化
    Init(ctx context.Context, config interface{}) error

    // HealthCheck 健康检查
    HealthCheck() bool

    // Destroy 销毁
    Destroy(ctx context.Context) error
}
```

### 6.4 插件管理器

```go
type PluginManager struct {
    plugins      map[string]Plugin
    mu           sync.RWMutex
    configLoader *ConfigLoader
    routeManager *RouteManager
    logger       *zap.Logger
}

// NewPluginManager 创建插件管理器
func NewPluginManager(configLoader *ConfigLoader, routeManager *RouteManager, logger *zap.Logger) *PluginManager {
    return &PluginManager{
        plugins:      make(map[string]Plugin),
        configLoader: configLoader,
        routeManager: routeManager,
        logger:       logger,
    }
}

// LoadPlugin 加载插件
func (m *PluginManager) LoadPlugin(ctx context.Context, descriptor *PluginDescriptor) (Plugin, error) {
    m.logger.Info("Loading plugin",
        zap.String("name", descriptor.Name),
        zap.String("version", descriptor.Version))

    // 1. 验证依赖
    if err := m.validateDependencies(descriptor); err != nil {
        return nil, fmt.Errorf("dependency validation failed: %w", err)
    }

    // 2. 加载.so文件
    pluginSoPath := filepath.Join("plugins", descriptor.SOFile)
    plug, err := plugin.Open(pluginSoPath)
    if err != nil {
        return nil, fmt.Errorf("failed to load plugin: %w", err)
    }

    // 3. 查找导出的插件构造函数
    exportFunc, err := plug.Lookup("NewPlugin")
    if err != nil {
        return nil, fmt.Errorf("plugin missing NewPlugin function: %w", err)
    }

    constructor, ok := exportFunc.(func() Plugin)
    if !ok {
        return nil, fmt.Errorf("plugin NewPlugin function has wrong signature")
    }

    // 4. 创建插件实例
    pluginInstance := constructor()

    // 5. 初始化插件
    pluginCtx := m.createPluginContext(descriptor)
    if err := pluginInstance.Initialize(ctx, pluginCtx); err != nil {
        return nil, fmt.Errorf("failed to initialize plugin: %w", err)
    }

    // 6. 注册插件
    m.mu.Lock()
    m.plugins[descriptor.ID] = pluginInstance
    m.mu.Unlock()

    m.logger.Info("Plugin loaded successfully", zap.String("id", descriptor.ID))
    return pluginInstance, nil
}

// StartPlugin 启动插件
func (m *PluginManager) StartPlugin(ctx context.Context, pluginID string) error {
    m.mu.RLock()
    plugin, exists := m.plugins[pluginID]
    m.mu.RUnlock()

    if !exists {
        return fmt.Errorf("plugin not found: %s", pluginID)
    }

    m.logger.Info("Starting plugin", zap.String("id", pluginID))
    if err := plugin.Start(ctx); err != nil {
        return fmt.Errorf("failed to start plugin: %w", err)
    }
    m.logger.Info("Plugin started", zap.String("id", pluginID))

    return nil
}

// StopPlugin 停止插件
func (m *PluginManager) StopPlugin(ctx context.Context, pluginID string) error {
    m.mu.RLock()
    plugin, exists := m.plugins[pluginID]
    m.mu.RUnlock()

    if !exists {
        return fmt.Errorf("plugin not found: %s", pluginID)
    }

    m.logger.Info("Stopping plugin", zap.String("id", pluginID))
    if err := plugin.Stop(ctx); err != nil {
        return fmt.Errorf("failed to stop plugin: %w", err)
    }
    m.logger.Info("Plugin stopped", zap.String("id", pluginID))

    return nil
}

// UnloadPlugin 卸载插件
func (m *PluginManager) UnloadPlugin(ctx context.Context, pluginID string) error {
    m.mu.Lock()
    plugin, exists := m.plugins[pluginID]
    if !exists {
        m.mu.Unlock()
        return fmt.Errorf("plugin not found: %s", pluginID)
    }
    delete(m.plugins, pluginID)
    m.mu.Unlock()

    m.logger.Info("Unloading plugin", zap.String("id", pluginID))

    // 1. 停止插件
    if plugin.GetStatus() == PluginStatusStarted {
        if err := plugin.Stop(ctx); err != nil {
            m.logger.Error("Failed to stop plugin during unload", zap.Error(err))
        }
    }

    // 2. 卸载插件
    if err := plugin.Unload(ctx); err != nil {
        m.logger.Error("Failed to unload plugin", zap.Error(err))
    }

    m.logger.Info("Plugin unloaded", zap.String("id", pluginID))
    return nil
}

// HotUpdatePlugin 热更新插件
func (m *PluginManager) HotUpdatePlugin(ctx context.Context, pluginID, newSOPath string) error {
    m.logger.Info("Hot updating plugin",
        zap.String("id", pluginID),
        zap.String("newPath", newSOPath))

    // 1. 备份当前插件状态
    m.mu.RLock()
    oldPlugin := m.plugins[pluginID]
    wasRunning := oldPlugin != nil && oldPlugin.GetStatus() == PluginStatusStarted
    m.mu.RUnlock()

    // 2. 停止旧插件
    if wasRunning {
        if err := m.StopPlugin(ctx, pluginID); err != nil {
            m.logger.Error("Failed to stop old plugin", zap.Error(err))
        }
    }

    // 3. 加载新插件
    descriptor := &PluginDescriptor{
        ID:      pluginID,
        SOFile:  filepath.Base(newSOPath),
        Version: "new",
    }

    newPlugin, err := m.LoadPlugin(ctx, descriptor)
    if err != nil {
        // 回滚：重启旧插件
        if oldPlugin != nil {
            m.mu.Lock()
            m.plugins[pluginID] = oldPlugin
            m.mu.Unlock()
            if wasRunning {
                oldPlugin.Start(ctx)
            }
        }
        return fmt.Errorf("failed to load new plugin, rolled back: %w", err)
    }

    // 4. 启动新插件
    if wasRunning {
        if err := m.StartPlugin(ctx, pluginID); err != nil {
            return fmt.Errorf("failed to start new plugin: %w", err)
        }
    }

    m.logger.Info("Plugin hot updated successfully", zap.String("id", pluginID))
    return nil
}

// validateDependencies 验证插件依赖
func (m *PluginManager) validateDependencies(descriptor *PluginDescriptor) error {
    for _, dep := range descriptor.Dependencies {
        m.mu.RLock()
        dependency, exists := m.plugins[dep.PluginID]
        m.mu.RUnlock()

        if !exists {
            return fmt.Errorf("missing dependency: %s", dep.PluginID)
        }

        // 检查版本
        depVersion := dependency.GetMetadata().Version
        if !isVersionCompatible(depVersion, dep.MinVersion) {
            return fmt.Errorf("dependency version mismatch: %s requires %s but found %s",
                dep.PluginID, dep.MinVersion, depVersion)
        }
    }
    return nil
}

// GetAllPlugins 获取所有插件
func (m *PluginManager) GetAllPlugins() []Plugin {
    m.mu.RLock()
    defer m.mu.RUnlock()

    plugins := make([]Plugin, 0, len(m.plugins))
    for _, p := range m.plugins {
        plugins = append(plugins, p)
    }
    return plugins
}

// GetPlugin 获取插件
func (m *PluginManager) GetPlugin(pluginID string) (Plugin, bool) {
    m.mu.RLock()
    defer m.mu.RUnlock()
    p, exists := m.plugins[pluginID]
    return p, exists
}

// GetProtocolAdapterPlugins 获取协议适配器插件
func (m *PluginManager) GetProtocolAdapterPlugins() []ProtocolAdapterPlugin {
    m.mu.RLock()
    defer m.mu.RUnlock()

    var adapters []ProtocolAdapterPlugin
    for _, p := range m.plugins {
        if adapter, ok := p.(ProtocolAdapterPlugin); ok {
            adapters = append(adapters, adapter)
        }
    }
    return adapters
}

// LoadPluginsFromConfig 从plugins.yaml加载所有插件配置
func (m *PluginManager) LoadPluginsFromConfig(ctx context.Context, configPath string) error {
    data, err := os.ReadFile(configPath)
    if err != nil {
        return fmt.Errorf("failed to read plugins config: %w", err)
    }

    var config PluginsConfig
    if err := yaml.Unmarshal(data, &config); err != nil {
        return fmt.Errorf("failed to parse plugins config: %w", err)
    }

    for _, pluginConfig := range config.Plugins {
        if !pluginConfig.Enabled {
            m.logger.Info("Plugin disabled", zap.String("id", pluginConfig.ID))
            continue
        }

        descriptor := &PluginDescriptor{
            ID:           pluginConfig.ID,
            Name:         pluginConfig.Name,
            Version:      pluginConfig.Version,
            SOFile:       pluginConfig.SOFile,
            Dependencies: pluginConfig.Dependencies,
            Config:       pluginConfig.Config,
        }

        plugin, err := m.LoadPlugin(ctx, descriptor)
        if err != nil {
            m.logger.Error("Failed to load plugin", zap.String("id", pluginConfig.ID), zap.Error(err))
            continue
        }

        if err := m.StartPlugin(ctx, pluginConfig.ID); err != nil {
            m.logger.Error("Failed to start plugin", zap.String("id", pluginConfig.ID), zap.Error(err))
        }
    }

    return nil
}

// createPluginContext 创建插件上下文
func (m *PluginManager) createPluginContext(descriptor *PluginDescriptor) *PluginContext {
    return &PluginContext{
        Config:        descriptor.Config,
        ConfigLoader:  m.configLoader,
        RouteManager:  m.routeManager,
        Logger:        m.logger,
        PluginWorkDir: filepath.Join("plugins-work", descriptor.ID),
        PluginDataDir: filepath.Join("plugins-data", descriptor.ID),
    }
}

// isVersionCompatible 检查版本兼容性
func isVersionCompatible(current, required string) bool {
    // 简化版本比较实现
    return current == required || current > required
}
```

### 6.5 插件开发示例

#### 6.5.1 插件结构

```
modbus-tcp-adapter-plugin/
├── go.mod
├── go.sum
├── plugin.yml
└── modbus.go
```

#### 6.5.2 plugin.yml

```yaml
id: modbus-tcp-adapter
name: ModBus TCP Protocol Adapter
version: 1.0.0
type: PROTOCOL_ADAPTER
description: ModBus TCP protocol adapter plugin
author: Your Name
exports:
  - ModbusTCPAdapter
configSchema:
  type: object
  properties:
    host:
      type: string
      description: ModBus TCP host
    port:
      type: integer
      description: ModBus TCP port
      default: 502
    slaveId:
      type: integer
      description: ModBus slave ID
      default: 1
    registers:
      type: array
      description: Register configurations
      items:
        type: object
        properties:
          address:
            type: integer
          count:
            type: integer
          name:
            type: string
```

#### 6.5.3 插件实现示例

```go
package modbus

import (
    "context"
    "fmt"

    "iot-proxy/pkg/model"
    "iot-proxy/pkg/plugin"

    "go.uber.org/zap"
)

// ModbusTCPAdapterPlugin ModBus TCP协议适配器插件
type ModbusTCPAdapterPlugin struct {
    metadata *plugin.PluginMetadata
    logger   *zap.Logger
}

// Export 插件导出函数（必须）
func Export() plugin.ProtocolAdapterPlugin {
    return &ModbusTCPAdapterPlugin{
        metadata: &plugin.PluginMetadata{
            ID:          "modbus-tcp-adapter",
            Name:        "ModBus TCP Protocol Adapter",
            Version:     "1.0.0",
            Type:        "PROTOCOL_ADAPTER",
            Description: "ModBus TCP protocol adapter plugin",
            Author:      "Your Name",
        },
    }
}

// Init 初始化插件
func (p *ModbusTCPAdapterPlugin) Init(config map[string]interface{}) error {
    p.logger = zap.L()
    p.logger.Info("ModBus TCP Adapter Plugin initialized")
    return nil
}

// Start 启动插件
func (p *ModbusTCPAdapterPlugin) Start() error {
    p.logger.Info("ModBus TCP Adapter Plugin started")
    return nil
}

// Stop 停止插件
func (p *ModbusTCPAdapterPlugin) Stop() error {
    p.logger.Info("ModBus TCP Adapter Plugin stopped")
    return nil
}

// GetMetadata 获取插件元数据
func (p *ModbusTCPAdapterPlugin) GetMetadata() *plugin.PluginMetadata {
    return p.metadata
}

// CreateAdapter 创建协议适配器实例
func (p *ModbusTCPAdapterPlugin) CreateAdapter(config map[string]interface{}) (plugin.ProtocolAdapter, error) {
    return &ModbusTCPAdapter{
        config: config,
        logger: p.logger,
    }, nil
}

// ValidateConfig 验证配置
func (p *ModbusTCPAdapterPlugin) ValidateConfig(config map[string]interface{}) error {
    if _, ok := config["host"]; !ok {
        return fmt.Errorf("host is required")
    }
    if _, ok := config["port"]; !ok {
        return fmt.Errorf("port is required")
    }
    return nil
}

// GetSupportedProtocolType 获取支持的协议类型
func (p *ModbusTCPAdapterPlugin) GetSupportedProtocolType() string {
    return "MODBUS_TCP"
}

// HealthCheck 健康检查
func (p *ModbusTCPAdapterPlugin) HealthCheck() bool {
    return true
}

// ModbusTCPAdapter ModBus TCP适配器实现
type ModbusTCPAdapter struct {
    config map[string]interface{}
    logger *zap.Logger
    master *ModbusMaster
}

// Init 初始化适配器
func (a *ModbusTCPAdapter) Init(ctx context.Context, config map[string]interface{}) error {
    // 初始化ModBus连接
    host := config["host"].(string)
    port := int(config["port"].(int))

    a.master = NewModbusMaster(host, port)
    return a.master.Connect()
}

// Parse 解析ModBus数据
func (a *ModbusTCPAdapter) Parse(data []byte, metadata map[string]string) (*model.ParsedMessage, error) {
    // 解析ModBus数据
    return nil, fmt.Errorf("not implemented")
}

// Encode 编码为ModBus格式
func (a *ModbusTCPAdapter) Encode(message *model.ParsedMessage, config interface{}) ([]byte, error) {
    // 编码为ModBus格式
    return nil, fmt.Errorf("not implemented")
}

// HealthCheck 健康检查
func (a *ModbusTCPAdapter) HealthCheck() bool {
    return a.master != nil && a.master.IsConnected()
}

// Destroy 销毁适配器
func (a *ModbusTCPAdapter) Destroy() error {
    if a.master != nil {
        return a.master.Disconnect()
    }
    return nil
}

// Connect 连接到ModBus设备
func (a *ModbusTCPAdapter) Connect() error {
    return a.master.Connect()
}

// Disconnect 断开连接
func (a *ModbusTCPAdapter) Disconnect() error {
    return a.master.Disconnect()
}
```

### 6.6 插件API

```go
package api

import (
    "net/http"

    "iot-proxy/internal/plugin"

    "github.com/gin-gonic/gin"
)

// PluginController 插件管理API
type PluginController struct {
    pluginManager *plugin.Manager
}

// NewPluginController 创建插件控制器
func NewPluginController(manager *plugin.Manager) *PluginController {
    return &PluginController{
        pluginManager: manager,
    }
}

// RegisterRoutes 注册路由
func (c *PluginController) RegisterRoutes(router *gin.Engine) {
    api := router.Group("/api/plugins")
    {
        api.GET("", c.listPlugins)
        api.GET("/:id", c.getPlugin)
        api.POST("/:id/start", c.startPlugin)
        api.POST("/:id/stop", c.stopPlugin)
        api.GET("/:id/status", c.getPluginStatus)
        api.DELETE("/:id", c.unloadPlugin)
    }
}

// listPlugins 获取所有插件列表
// @Summary 获取所有插件
// @Tags plugins
// @Accept json
// @Produce json
// @Success 200 {array} plugin.PluginMetadata
// @Router /api/plugins [get]
func (c *PluginController) listPlugins(ctx *gin.Context) {
    plugins := c.pluginManager.GetAllPlugins()
    ctx.JSON(http.StatusOK, plugins)
}

// getPlugin 获取指定插件信息
// @Summary 获取插件信息
// @Tags plugins
// @Param id path string true "插件ID"
// @Produce json
// @Success 200 {object} plugin.PluginMetadata
// @Router /api/plugins/{id} [get]
func (c *PluginController) getPlugin(ctx *gin.Context) {
    id := ctx.Param("id")
    plugin, err := c.pluginManager.GetPlugin(id)
    if err != nil {
        ctx.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
        return
    }
    ctx.JSON(http.StatusOK, plugin.GetMetadata())
}

// startPlugin 启动指定插件
// @Summary 启动插件
// @Tags plugins
// @Param id path string true "插件ID"
// @Produce json
// @Success 200
// @Router /api/plugins/{id}/start [post]
func (c *PluginController) startPlugin(ctx *gin.Context) {
    id := ctx.Param("id")
    if err := c.pluginManager.StartPlugin(id); err != nil {
        ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }
    ctx.Status(http.StatusOK)
}

// stopPlugin 停止指定插件
// @Summary 停止插件
// @Tags plugins
// @Param id path string true "插件ID"
// @Produce json
// @Success 200
// @Router /api/plugins/{id}/stop [post]
func (c *PluginController) stopPlugin(ctx *gin.Context) {
    id := ctx.Param("id")
    if err := c.pluginManager.StopPlugin(id); err != nil {
        ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }
    ctx.Status(http.StatusOK)
}

// getPluginStatus 获取插件状态
// @Summary 获取插件状态
// @Tags plugins
// @Param id path string true "插件ID"
// @Produce json
// @Success 200 {object} plugin.PluginStatus
// @Router /api/plugins/{id}/status [get]
func (c *PluginController) getPluginStatus(ctx *gin.Context) {
    id := ctx.Param("id")
    status, err := c.pluginManager.GetPluginStatus(id)
    if err != nil {
        ctx.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
        return
    }
    ctx.JSON(http.StatusOK, status)
}

// unloadPlugin 卸载指定插件
// @Summary 卸载插件
// @Tags plugins
// @Param id path string true "插件ID"
// @Produce json
// @Success 200
// @Router /api/plugins/{id} [delete]
func (c *PluginController) unloadPlugin(ctx *gin.Context) {
    id := ctx.Param("id")
    if err := c.pluginManager.UnloadPlugin(id); err != nil {
        ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }
    ctx.Status(http.StatusOK)
}
```

### 6.6 plugins.yaml配置文件

> **V3.3新增：** 插件元数据通过YAML配置文件管理，无需数据库。

```yaml
# config/plugins.yaml
version: "1.0"

plugins:
  - id: modbus-tcp-adapter
    name: ModBus TCP Protocol Adapter
    version: 1.0.0
    type: PROTOCOL_ADAPTER
    description: ModBus TCP protocol adapter plugin
    author: Your Name
    enabled: true
    soFile: modbus-tcp-adapter.so
    package: github.com/paladin/iot-protocol-proxy/plugins/modbus
    loadOrder: 10
    dependencies: []
    config:
      defaultHost: "localhost"
      defaultPort: 502
      defaultSlaveId: 1

  - id: zigbee-adapter
    name: Zigbee Protocol Adapter
    version: 1.0.0
    type: PROTOCOL_ADAPTER
    description: Zigbee wireless protocol adapter plugin
    author: Your Name
    enabled: true
    soFile: zigbee-adapter.so
    package: github.com/paladin/iot-protocol-proxy/plugins/zigbee
    loadOrder: 20
    dependencies: []
    config:
      coordinatorPort: "/dev/ttyUSB0"
      baudRate: 115200
      channelMask: 0x7FFF

  - id: custom-protocol-adapter
    name: Custom Protocol Adapter
    version: 2.0.0
    type: PROTOCOL_ADAPTER
    description: Custom proprietary protocol adapter
    author: Company Name
    enabled: false
    soFile: custom-protocol-adapter.so
    package: github.com/company/iot-protocol-proxy/plugins/custom
    loadOrder: 30
    dependencies:
      - pluginId: modbus-tcp-adapter
        minVersion: 1.0.0
    config:
      customProperty: "value"
```

### 6.7 插件开发完整指南

> **V3.3新增：** 提供从零开始开发自定义协议插件的完整指南。

#### 6.7.1 插件开发步骤

**步骤1：创建插件项目**

```bash
# 创建插件目录
mkdir -p ~/go-plugins/custom-protocol-adapter
cd ~/go-plugins/custom-protocol-adapter

# 初始化Go模块
go mod init github.com/yourname/custom-protocol-adapter

# 创建插件目录结构
mkdir -p plugin
```

**步骤2：配置go.mod**

```go
module github.com/yourname/custom-protocol-adapter

go 1.22

require (
    github.com/paladin/iot-protocol-proxy/pkg/plugin v1.0.0
    go.uber.org/zap v1.26.0
)
```

**步骤3：实现插件主类**

```go
package plugin

import (
    "context"
    "fmt"
    "os"
    "path/filepath"

    "github.com/paladin/iot-protocol-proxy/pkg/plugin"
    "go.uber.org/zap"
)

// CustomProtocolPlugin 自定义协议适配器插件
type CustomProtocolPlugin struct {
    metadata *plugin.PluginMetadata
    logger   *zap.Logger
    config   map[string]interface{}
}

// Export 插件导出函数（必须实现）
func Export() plugin.ProtocolAdapterPlugin {
    return &CustomProtocolPlugin{
        metadata: &plugin.PluginMetadata{
            ID:          "custom-protocol-adapter",
            Name:        "Custom Protocol Adapter",
            Version:     "1.0.0",
            Type:        "PROTOCOL_ADAPTER",
            Description: "Custom protocol adapter plugin",
            Author:      "Your Name",
        },
    }
}

func (p *CustomProtocolPlugin) Init(config map[string]interface{}) error {
    p.config = config
    p.logger = zap.L()

    // 创建插件数据目录
    dataDir := filepath.Join(".", "data", p.metadata.ID)
    if err := os.MkdirAll(dataDir, 0755); err != nil {
        return fmt.Errorf("failed to create plugin data directory: %w", err)
    }

    p.logger.Info("Custom Protocol Plugin initialized",
        zap.String("id", p.metadata.ID),
        zap.String("version", p.metadata.Version))

    return nil
}

func (p *CustomProtocolPlugin) Start(ctx context.Context) error {
    p.logger.Info("Custom Protocol Plugin started")

    // 插件启动逻辑
    // 例如：初始化资源池、启动后台goroutine等

    return nil
}

func (p *CustomProtocolPlugin) Stop(ctx context.Context) error {
    p.logger.Info("Custom Protocol Plugin stopped")

    // 插件停止逻辑
    // 例如：关闭连接、释放资源等

    return nil
}

func (p *CustomProtocolPlugin) GetMetadata() *plugin.PluginMetadata {
    return p.metadata
}

func (p *CustomProtocolPlugin) HealthCheck() map[string]interface{} {
    return map[string]interface{}{
        "status":    "healthy",
        "protocol":  "custom",
        "connected": true,
    }
}
```

**步骤4：实现协议适配器**

```go
package plugin

import (
    "context"
    "fmt"
    "io"
    "sync"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/core/model"
    "github.com/paladin/iot-protocol-proxy/pkg/plugin"
    "go.uber.org/zap"
    "go.bug.st/serial"
)

// CustomProtocolAdapter 自定义协议适配器实现
type CustomProtocolAdapter struct {
    plugin      *CustomProtocolPlugin
    config      *SourceConfig
    serialPort  serial.Port
    logger      *zap.Logger
    mu          sync.RWMutex
    running     bool
    cancelFunc  context.CancelFunc
}

// SourceConfig 自定义协议配置
type SourceConfig struct {
    PortName     string
    BaudRate     int
    DataBits     int
    Parity       serial.Parity
    StopBits     serial.StopBits
    Timeout      time.Duration
}

// NewCustomProtocolAdapter 创建自定义协议适配器实例
func (p *CustomProtocolPlugin) CreateAdapter(config map[string]interface{}) (interface{}, error) {
    cfg := &SourceConfig{
        PortName:    config["portName"].(string),
        BaudRate:    int(config["baudRate"].(float64)),
        DataBits:    8,
        Parity:      serial.NoParity,
        StopBits:    serial.OneStopBit,
        Timeout:     5 * time.Second,
    }

    return &CustomProtocolAdapter{
        plugin: p,
        config: cfg,
        logger: p.logger,
    }, nil
}

// Start 启动适配器
func (a *CustomProtocolAdapter) Start(ctx context.Context) error {
    a.mu.Lock()
    defer a.mu.Unlock()

    if a.running {
        return fmt.Errorf("adapter already started")
    }

    // 打开串口
    port, err := serial.Open(a.config.PortName, &serial.Mode{
        BaudRate: a.config.BaudRate,
        DataBits: a.config.DataBits,
        Parity:   a.config.Parity,
        StopBits: a.config.StopBits,
    })
    if err != nil {
        return fmt.Errorf("failed to open serial port: %w", err)
    }
    a.serialPort = port

    // 创建带取消的context
    ctx, cancel := context.WithCancel(ctx)
    a.cancelFunc = cancel

    // 启动接收goroutine
    go a.receiveLoop(ctx)

    a.running = true
    a.logger.Info("Custom Protocol Adapter started",
        zap.String("port", a.config.PortName))

    return nil
}

// Stop 停止适配器
func (a *CustomProtocolAdapter) Stop(ctx context.Context) error {
    a.mu.Lock()
    defer a.mu.Unlock()

    if !a.running {
        return nil
    }

    // 停止接收goroutine
    if a.cancelFunc != nil {
        a.cancelFunc()
    }

    // 关闭串口
    if a.serialPort != nil {
        if err := a.serialPort.Close(); err != nil {
            a.logger.Error("Failed to close serial port", zap.Error(err))
        }
    }

    a.running = false
    a.logger.Info("Custom Protocol Adapter stopped")

    return nil
}

// receiveLoop 接收循环
func (a *CustomProtocolAdapter) receiveLoop(ctx context.Context) {
    buffer := make([]byte, 4096)

    for {
        select {
        case <-ctx.Done():
            return
        default:
            n, err := a.serialPort.Read(buffer)
            if err != nil {
                if err != io.EOF {
                    a.logger.Error("Serial port read error", zap.Error(err))
                }
                continue
            }

            if n > 0 {
                // 处理接收到的数据
                message := a.parseMessage(buffer[:n])
                if message != nil {
                    // 发送到消息路由
                    a.plugin.logger.Debug("Received message",
                        zap.String("source", "custom-protocol"),
                        zap.Int("bytes", n))
                }
            }
        }
    }
}

// parseMessage 解析消息
func (a *CustomProtocolAdapter) parseMessage(data []byte) *model.ParsedMessage {
    // 实现自定义协议解析逻辑
    // 这里只是示例，需要根据实际协议实现

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeBinary).
        SetBinaryData(data).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("CUSTOM_PROTOCOL").
        SetSourceID("custom-adapter-1").
        SetProtocol(model.ProtocolTypeTCP).
        SetPayload(payload).
        Build()

    return message
}

// Send 发送消息
func (a *CustomProtocolAdapter) Send(ctx context.Context, message *model.TransformedMessage) error {
    a.mu.RLock()
    defer a.mu.RUnlock()

    if !a.running {
        return fmt.Errorf("adapter not started")
    }

    // 将消息转换为自定义协议格式
    data := a.encodeMessage(message)

    // 发送到串口
    _, err := a.serialPort.Write(data)
    if err != nil {
        return fmt.Errorf("failed to send data: %w", err)
    }

    a.logger.Debug("Message sent",
        zap.String("target", message.TargetTopic),
        zap.Int("bytes", len(data)))

    return nil
}

// encodeMessage 编码消息
func (a *CustomProtocolAdapter) encodeMessage(message *model.TransformedMessage) []byte {
    // 实现自定义协议编码逻辑
    // 这里只是示例，需要根据实际协议实现
    return message.Payload.GetData().([]byte)
}

// GetStatus 获取适配器状态
func (a *CustomProtocolAdapter) GetStatus() map[string]interface{} {
    a.mu.RLock()
    defer a.mu.RUnlock()

    return map[string]interface{}{
        "running":    a.running,
        "port":       a.config.PortName,
        "baudRate":   a.config.BaudRate,
        "connected":  a.serialPort != nil,
    }
}
```

**步骤5：构建插件**

```bash
# 编译为Go插件（.so文件）
go build -buildmode=plugin -o custom-protocol-adapter.so ./plugin

# 或者编译为可执行文件（用于内置插件）
go build -o custom-protocol-adapter ./cmd/plugin
```

**步骤6：部署插件**

```bash
# 复制插件文件到插件目录
cp custom-protocol-adapter.so /opt/iot-proxy/plugins/

# 更新插件配置
vim /opt/iot-proxy/config/plugins.yaml
```

在 `config/plugins.yaml` 中添加：

```yaml
plugins:
  - id: custom-protocol-adapter
    name: Custom Protocol Adapter
    version: 1.0.0
    type: PROTOCOL_ADAPTER
    description: Custom protocol adapter plugin
    author: Your Name
    enabled: true
    soFile: /opt/iot-proxy/plugins/custom-protocol-adapter.so
    package: github.com/yourname/custom-protocol-adapter
    loadOrder: 100
    dependencies: []
    config:
      portName: "/dev/ttyUSB0"
      baudRate: 115200
      dataBits: 8
      parity: "none"
      stopBits: 1
```

**步骤7：重启服务**

```bash
# 重启IoT Proxy服务以加载新插件
systemctl restart iot-proxy

# 查看插件加载日志
journalctl -u iot-proxy -f

# 验证插件已加载
curl http://localhost:8080/api/plugins | jq
```

#### 6.7.2 插件开发最佳实践

1. **错误处理**
   - 始终使用 `error` 返回值而非panic
   - 使用 `fmt.Errorf` 包装错误以保留上下文
   - 记录所有错误到日志

2. **并发安全**
   - 使用 `sync.RWMutex` 保护共享状态
   - 使用 `context.Context` 管理生命周期
   - 避免在锁内执行阻塞操作

3. **资源管理**
   - 使用 `defer` 确保资源释放
   - 实现优雅关闭逻辑
   - 正确处理连接断开和重连

4. **日志记录**
   - 使用结构化日志（zap）
   - 记录关键操作和错误
   - 使用适当的日志级别

5. **配置管理**
   - 提供合理的默认值
   - 验证配置参数
   - 支持运行时配置更新

#### 6.7.3 插件测试

**单元测试示例：**

```go
package plugin

import (
    "context"
    "testing"
    "time"

    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestCustomProtocolPlugin_Init(t *testing.T) {
    plugin := &CustomProtocolPlugin{}

    config := map[string]interface{}{
        "portName": "/dev/ttyUSB0",
        "baudRate": 115200,
    }

    err := plugin.Init(config)
    assert.NoError(t, err)
    assert.NotNil(t, plugin.logger)
    assert.Equal(t, "custom-protocol-adapter", plugin.metadata.ID)
}

func TestCustomProtocolPlugin_Start(t *testing.T) {
    plugin := &CustomProtocolPlugin{}
    plugin.Init(map[string]interface{}{})

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    err := plugin.Start(ctx)
    assert.NoError(t, err)

    err = plugin.Stop(ctx)
    assert.NoError(t, err)
}

func TestCustomProtocolAdapter_SerialPort(t *testing.T) {
    // 需要模拟串口或使用真实硬件
    t.Skip("requires serial port hardware")

    plugin := &CustomProtocolPlugin{}
    plugin.Init(map[string]interface{}{})

    adapter, err := plugin.CreateAdapter(map[string]interface{}{
        "portName": "/dev/ttyUSB0",
        "baudRate": float64(115200),
    })
    require.NoError(t, err)

    customAdapter := adapter.(*CustomProtocolAdapter)

    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    err = customAdapter.Start(ctx)
    assert.NoError(t, err)

    time.Sleep(2 * time.Second) // 等待接收数据

    err = customAdapter.Stop(ctx)
    assert.NoError(t, err)
}
```

**集成测试示例：**

```go
package integration

import (
    "context"
    "testing"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/core"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestCustomProtocolPluginIntegration(t *testing.T) {
    // 创建测试配置
    cfg := &config.ApplicationConfig{
        Plugins: []config.PluginConfig{
            {
                ID:      "custom-protocol-adapter",
                Enabled: true,
                SoFile:  "./plugins/custom-protocol-adapter.so",
            },
        },
    }

    // 创建应用实例
    app, err := core.NewApplication(cfg, nil)
    require.NoError(t, err)

    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    // 启动应用
    err = app.Start(ctx)
    assert.NoError(t, err)

    // 验证插件已加载
    plugins := app.GetPluginManager().GetAllPlugins()
    assert.Len(t, plugins, 1)
    assert.Equal(t, "custom-protocol-adapter", plugins[0].ID)

    // 测试插件功能
    plugin := plugins[0]
    health := plugin.HealthCheck()
    assert.Equal(t, "healthy", health["status"])

    // 停止应用
    err = app.Shutdown(ctx)
    assert.NoError(t, err)
}
```

> **说明：** 在V3.3架构中，协议适配器既可以内置实现，也可以作为插件动态加载。本章节描述插件适配器的实现，内置适配器见第7章。
> **V3.3更新：** 明确区分Source（输入）适配器和Sink（输出）适配器，扩展支持20+种IoT行业协议。

### 7.0 Source/Sink双向架构设计

#### 7.0.1 架构概述

在V3.2中，协议适配器被明确划分为两类：

```
┌─────────────────────────────────────────────────────────────────┐
│                    IoT协议代理中间件 (V3.2)                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│   ┌──────────────────┐         ┌──────────────────┐            │
│   │  Source适配器     │         │  Sink适配器       │            │
│   │  (输入端点)       │         │  (输出端点)       │            │
│   └──────────────────┘         └──────────────────┘            │
│            ↓                              ↑                      │
│   ┌──────────────────────────────────────────────────┐         │
│   │           数据处理管道                           │         │
│   │  [接收] → [解析] → [转换] → [加密] → [发送]      │         │
│   └──────────────────────────────────────────────────┘         │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

#### 7.0.2 Source适配器（输入端点）

**职责：** 从外部系统接收数据并转换为统一格式

**接口定义：**
```go
// SourceAdapter 输入端点适配器接口
type SourceAdapter interface {
    // Init 初始化适配器
    Init(ctx context.Context, config *SourceConfig) error

    // Start 启动数据接收
    Start(ctx context.Context) error

    // Stop 停止数据接收
    Stop(ctx context.Context) error

    // Parse 解析接收到的原始数据
    Parse(rawData []byte, metadata map[string]string) (*ParsedMessage, error)

    // HealthCheck 健康检查
    HealthCheck() bool

    // GetStatus 获取适配器状态
    GetStatus() AdapterStatus

    // AddMessageListener 添加消息监听器
    AddMessageListener(listener func(*ParsedMessage))
}
```

**工作模式：**
1. **Server模式** - 适配器监听端口，等待外部连接（如MQTT Broker、HTTP Server、TCP Server）
2. **Client模式** - 适配器主动连接外部系统（如MQTT Client、HTTP Client）

**数据流向：** 外部系统 → Source适配器 → 数据处理管道

#### 7.0.3 Sink适配器（输出端点）

**职责：** 将处理后的数据发送到外部系统

**接口定义：**
```go
// SinkAdapter 输出端点适配器接口
type SinkAdapter interface {
    // Init 初始化适配器
    Init(ctx context.Context, config *SinkConfig) error

    // Send 发送消息到目标系统
    Send(ctx context.Context, message *TransformedMessage) error

    // SendBatch 批量发送（提高性能）
    SendBatch(ctx context.Context, messages []*TransformedMessage) error

    // Disconnect 断开连接
    Disconnect(ctx context.Context) error

    // HealthCheck 健康检查
    HealthCheck() bool

    // GetStatus 获取适配器状态
    GetStatus() AdapterStatus
}
```

**工作模式：**
1. **Server模式** - 外部系统主动连接适配器（较少使用）
2. **Client模式** - 适配器主动连接外部系统（如MQTT Client、HTTP Client、云平台SDK）

**数据流向：** 数据处理管道 → Sink适配器 → 外部系统

#### 7.0.4 双向适配器

某些协议同时支持Source和Sink功能（如MQTT、WebSocket），可以同时实现两个接口：

```go
// BidirectionalMQTTAdapter 同时实现Source和Sink功能
type BidirectionalMQTTAdapter struct {
    *MQTTProtocolAdapter
    // 可以同时接收和发送消息
}

// 确保 BidirectionalMQTTAdapter 实现了 SourceAdapter 和 SinkAdapter 接口
var _ SourceAdapter = (*BidirectionalMQTTAdapter)(nil)
var _ SinkAdapter = (*BidirectionalMQTTAdapter)(nil)
```

### 7.0.5 支持的协议清单（V3.2扩展）

#### 应用层消息协议（10种）

| 协议 | 类型 | Source | Sink | 说明 |
|------|------|--------|------|------|
| **MQTT** | 消息队列 | ✓ | ✓ | 最流行的IoT协议，支持发布/订阅 |
| **HTTP/HTTPS** | RESTful API | ✓ | ✓ | 通用Web服务协议 |
| **WebSocket** | 双向通信 | ✓ | ✓ | 全双工通信，适合实时推送 |
| **CoAP** | 轻量级REST | ✓ | ✓ | 资源受限设备协议 |
| **SSE** | 服务器推送 | ✓ | ✓ | Server-Sent Events，V3.3支持双向（接收/推送） |
| **AMQP** | 消息队列 | ✓ | ✓ | 企业级消息协议（RabbitMQ等） |
| **Kafka** | 消息队列 | ✓ | ✓ | Apache Kafka，高吞吐流处理平台 |
| **RocketMQ** | 消息队列 | ✓ | ✓ | 阿里开源消息队列 |
| **Redis Pub/Sub** | 消息队列 | ✓ | ✓ | Redis发布订阅模式 |
| **ActiveMQ** | 消息队列 | ✓ | ✓ | Apache ActiveMQ |

#### 工业自动化协议（13种）

| 协议 | 类型 | Source | Sink | 说明 |
|------|------|--------|------|------|
| **Modbus TCP** | 工业以太网 | ✓ | ✓ | Modbus TCP/IP变体 |
| **Modbus RTU** | 串行通信 | ✓ | ✓ | Modbus串行版本（需RTU over TCP） |
| **OPC UA** | 统一架构 | ✓ | ✓ | 现代工业通信标准 |
| **OPC-DA** | 经典OPC | ✓ | ✗ | 老旧系统集成（仅读取） |
| **PROFINET** | 西门子以太网 | ✓ | ✓ | 西门子工业以太网 |
| **EtherCAT** | 实时以太网 | ✓ | ✓ | 运动控制协议 |
| **BACnet** | 楼宇自动化 | ✓ | ✓ | 暖通空调、照明控制 |
| **CAN Bus** | 汽车/工业 | ✓ | ✓ | CAN总线（需CAN卡） |
| **CANopen** | CAN高层 | ✓ | ✓ | CAN高层协议 |
| **EtherNet/IP** | CIP以太网 | ✓ | ✓ | Rockwell自动化协议 |
| **DNP3** | 电力系统 | ✓ | ✓ | 电力系统通信 |
| **IEC 60870-5-104** | 电力远动 | ✓ | ✗ | 电力远动通信（主要Source） |
| **IEC 61850** | 变电站 | ✓ | ✓ | 变电站自动化标准 |
| **S7Comm** | 西门子PLC | ✓ | ✓ | 西门子S7 PLC协议 |
| **DF1** | AB PLC | ✓ | ✓ | Allen-Bradley PLC协议 |

#### 无线传感器网络协议（6种）

| 协议 | 类型 | Source | Sink | 说明 |
|------|------|--------|------|------|
| **Zigbee** | 无线网状 | ✓ | ✗ | 低功耗网状网络（需协调器） |
| **Z-Wave** | 家庭自动化 | ✓ | ✗ | 家庭自动化协议（需网关） |
| **LoRaWAN** | LPWAN | ✓ | ✗ | 长距离低功耗广域网（需网关） |
| **Thread** | IP网状 | ✓ | ✓ | 基于IP的网状网络 |
| **NB-IoT** | 蜂窝IoT | ✓ | ✗ | 蜂窝物联网（需运营商网络） |
| **BLE** | 低功耗蓝牙 | ✓ | ✓ | Bluetooth Low Energy |

#### 智能表计协议（2种）

| 协议 | 类型 | Source | Sink | 说明 |
|------|------|--------|------|------|
| **DL/T 645** | 电能表 | ✓ | ✗ | 中国电能表通信规约（需RS485） |
| **CJ/T 188** | 水气热表 | ✓ | ✗ | 中国水/气/热量表协议（需RS485） |

#### 汽车电子协议（2种）

| 协议 | 类型 | Source | Sink | 说明 |
|------|------|--------|------|------|
| **OBD-II** | 车载诊断 | ✓ | ✗ | 车载诊断系统（需OBD适配器） |
| **UDS** | 统一诊断 | ✓ | ✗ | ISO 14229统一诊断服务 |

#### 数据编码格式（5种）

| 格式 | 类型 | 说明 |
|------|------|------|
| **JSON** | 文本 | 通用文本格式 |
| **XML** | 文本 | 标记语言 |
| **Protobuf** | 二进制 | Google Protocol Buffers |
| **CBOR** | 二进制 | 简洁二进制对象表示 |
| **MessagePack** | 二进制 | 高效二进制序列化 |

**总计：38种协议支持**

> **注意：** 标记为✗的Sink表示该协议主要用于数据采集，不支持命令下发。实际实现时可通过反向通道实现双向通信。

### 7.0.6 优先级实现计划

**Phase 1 - 核心协议（V3.2内置）**：
- MQTT, HTTP/HTTPS, WebSocket ✓ (已有)
- Modbus TCP ✓ (已有)
- OPC UA ✓ (已有)

**Phase 2 - 常用协议扩展（V3.2内置）**：
- CoAP, SSE, AMQP
- Modbus RTU, OPC-DA
- Zigbee, BLE

**Phase 3 - 插件实现（V3.2插件）**：
- 其余工业协议（PROFINET, EtherCAT, BACnet等）
- 无线协议（Z-Wave, LoRaWAN等）
- 智能表计协议（DL/T 645, CJ/T 188）
- 汽车协议（OBD-II, UDS）

---

### 7.1 MQTT适配器（双向）

```go
type MQTTProtocolAdapter struct {
    client    mqtt.Client
    config    *MQTTConfig
    logger    *zap.Logger
    messageCh chan *ParsedMessage
}

// NewMQTTProtocolAdapter 创建MQTT协议适配器
func NewMQTTProtocolAdapter(logger *zap.Logger) *MQTTProtocolAdapter {
    return &MQTTProtocolAdapter{
        logger:    logger,
        messageCh: make(chan *ParsedMessage, 100),
    }
}

// Init 初始化MQTT客户端
func (a *MQTTProtocolAdapter) Init(ctx context.Context, config interface{}) error {
    a.config = config.(*MQTTConfig)

    opts := mqtt.NewClientOptions()
    opts.AddBroker(a.config.BrokerURL)
    opts.SetClientID(a.config.ClientID)
    opts.SetUsername(a.config.Username)
    opts.SetPassword(a.config.Password)
    opts.SetAutoReconnect(true)
    opts.SetCleanSession(true)
    opts.SetOnConnectHandler(a.onConnect)
    opts.SetConnectionLostHandler(a.onConnectionLost)

    a.client = mqtt.NewClient(opts)
    if token := a.client.Connect(); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
    }

    return nil
}

// onConnect 连接成功回调
func (a *MQTTProtocolAdapter) onConnect(client mqtt.Client) {
    for _, topic := range a.config.Topics {
        if token := client.Subscribe(topic, byte(a.config.QoS), a.messageHandler); token.Wait() && token.Error() != nil {
            a.logger.Error("Failed to subscribe to topic",
                zap.String("topic", topic),
                zap.Error(token.Error()))
        }
    }
}

// messageHandler 消息处理回调
func (a *MQTTProtocolAdapter) messageHandler(client mqtt.Client, msg mqtt.Message) {
    parsed, err := a.Parse(msg.Payload(), map[string]string{
        "topic": msg.Topic(),
        "qos":   strconv.Itoa(int(msg.QoS())),
    })
    if err != nil {
        a.logger.Error("Failed to parse message", zap.Error(err))
        return
    }

    select {
    case a.messageCh <- parsed:
    default:
        a.logger.Warn("Message channel full, dropping message")
    }
}

// onConnectionLost 连接丢失回调
func (a *MQTTProtocolAdapter) onConnectionLost(client mqtt.Client, err error) {
    a.logger.Error("MQTT connection lost", zap.Error(err))
}

// Parse 解析MQTT消息
func (a *MQTTProtocolAdapter) Parse(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    switch a.config.PayloadFormat {
    case "json":
        return a.parseJson(payload, metadata)
    case "protobuf":
        return a.parseProtobuf(payload, metadata)
    default:
        return &ParsedMessage{
            Payload:   MessageBody{Raw: payload},
            Metadata:  metadata,
            Topic:     metadata["topic"],
        }, nil
    }
}

// Encode 编码为MQTT payload
func (a *MQTTProtocolAdapter) Encode(message *ParsedMessage, config interface{}) ([]byte, error) {
    data, err := json.Marshal(message.Payload)
    if err != nil {
        return nil, fmt.Errorf("failed to encode message: %w", err)
    }
    return data, nil
}

// HealthCheck 健康检查
func (a *MQTTProtocolAdapter) HealthCheck() bool {
    return a.client != nil && a.client.IsConnected()
}

// Destroy 销毁适配器
func (a *MQTTProtocolAdapter) Destroy(ctx context.Context) error {
    if a.client != nil && a.client.IsConnected() {
        a.client.Disconnect(250)
    }
    close(a.messageCh)
    return nil
}

// parseJson 解析JSON格式
func (a *MQTTProtocolAdapter) parseJson(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    var data map[string]interface{}
    if err := json.Unmarshal(payload, &data); err != nil {
        return nil, fmt.Errorf("failed to parse JSON: %w", err)
    }

    return &ParsedMessage{
        Payload:  MessageBody{Data: data},
        Metadata: metadata,
        Topic:    metadata["topic"],
    }, nil
}

// parseProtobuf 解析Protobuf格式
func (a *MQTTProtocolAdapter) parseProtobuf(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    // Protobuf解析实现
    return &ParsedMessage{
        Payload:  MessageBody{Raw: payload},
        Metadata: metadata,
        Topic:    metadata["topic"],
    }, nil
}
```

### 7.2 CoAP适配器（双向）

CoAP (Constrained Application Protocol) 是专为资源受限设备设计的轻量级REST协议。

```go
type CoAPAdapter struct {
    server    *coap.Server
    client    *coap.Client
    config    *CoapConfig
    logger    *zap.Logger
    messageCh chan *ParsedMessage
}

// NewCoAPAdapter 创建CoAP适配器
func NewCoAPAdapter(logger *zap.Logger) *CoAPAdapter {
    return &CoAPAdapter{
        logger:    logger,
        messageCh: make(chan *ParsedMessage, 100),
    }
}

// Init 初始化CoAP适配器
func (a *CoAPAdapter) Init(ctx context.Context, config *SourceConfig) error {
    a.config = config.Config.(*CoapConfig)

    if a.config.Mode == "server" {
        // Server模式：监听CoAP请求
        a.server = &coap.Server{
            Addr: fmt.Sprintf(":%d", a.config.Port),
            Handler: coap.HandlerFunc(func(w coap.ResponseWriter, r *coap.Request) {
                if r.Msg.Code() == coap.Post {
                    payload := r.Msg.Payload()
                    metadata := map[string]string{
                        "path": r.Msg.PathString(),
                    }

                    parsed, err := a.Parse(payload, metadata)
                    if err != nil {
                        a.logger.Error("Failed to parse CoAP message", zap.Error(err))
                        w.SetCode(coap.InternalServerError)
                        return
                    }

                    select {
                    case a.messageCh <- parsed:
                    default:
                        a.logger.Warn("Message channel full, dropping message")
                    }

                    w.SetCode(coap.Changed)
                }
            }),
        }
    } else {
        // Client模式：主动发送
        a.client = &coap.Client{
            Addr: fmt.Sprintf("%s:%d", a.config.Host, a.config.Port),
        }
    }

    return nil
}

// Start 启动CoAP服务
func (a *CoAPAdapter) Start(ctx context.Context) error {
    if a.server != nil {
        go func() {
            if err := a.server.ListenAndServe(); err != nil {
                a.logger.Error("CoAP server error", zap.Error(err))
            }
        }()
    }
    return nil
}

// Stop 停止CoAP服务
func (a *CoAPAdapter) Stop(ctx context.Context) error {
    if a.server != nil {
        return a.server.Shutdown()
    }
    return nil
}

// Parse 解析CoAP消息
func (a *CoAPAdapter) Parse(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    switch a.config.ContentType {
    case "application/json":
        return a.parseJson(payload, metadata)
    case "application/cbor":
        return a.parseCbor(payload, metadata)
    default:
        return &ParsedMessage{
            Payload:  MessageBody{Raw: payload},
            Metadata: metadata,
        }, nil
    }
}

// Send 发送CoAP消息
func (a *CoAPAdapter) Send(ctx context.Context, message *TransformedMessage) error {
    if a.client == nil {
        return fmt.Errorf("client not initialized")
    }

    payload, err := json.Marshal(message.Payload)
    if err != nil {
        return fmt.Errorf("failed to marshal message: %w", err)
    }

    req := coap.Message{
        Code:    coap.Post,
        Type:    coap.Confirmable,
        Payload: payload,
    }

    req.SetOption(coap.ContentFormat, coap.TextPlain)

    resp, err := a.client.Send(req)
    if err != nil {
        return fmt.Errorf("CoAP request failed: %w", err)
    }

    if resp.Code() >= coap.BadRequest {
        return fmt.Errorf("CoAP request failed: %v", resp.Code())
    }

    return nil
}

// HealthCheck 健康检查
func (a *CoAPAdapter) HealthCheck() bool {
    if a.server != nil {
        return true // Server is running
    }
    if a.client != nil {
        return true // Client is initialized
    }
    return false
}

// GetStatus 获取适配器状态
func (a *CoAPAdapter) GetStatus() AdapterStatus {
    return AdapterStatus{
        Running: a.HealthCheck(),
        Mode:    a.config.Mode,
    }
}

// parseJson 解析JSON格式
func (a *CoAPAdapter) parseJson(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    var data map[string]interface{}
    if err := json.Unmarshal(payload, &data); err != nil {
        return nil, fmt.Errorf("failed to parse JSON: %w", err)
    }

    return &ParsedMessage{
        Payload:  MessageBody{Data: data},
        Metadata: metadata,
    }, nil
}

// parseCbor 解析CBOR格式
func (a *CoAPAdapter) parseCbor(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    // CBOR解析实现
    return &ParsedMessage{
        Payload:  MessageBody{Raw: payload},
        Metadata: metadata,
    }, nil
}
```

### 7.3 SSE适配器（Source）

SSE (Server-Sent Events) 是一种服务器向浏览器推送事件流的技术，适用于单向实时数据推送。

```go
type SSESourceAdapter struct {
    httpClient *http.Client
    config     *SSEConfig
    cancelFunc context.CancelFunc
    logger     *zap.Logger
    messageCh  chan *ParsedMessage
    mu         sync.RWMutex
    lastEventID string
}

// NewSSESourceAdapter 创建SSE Source适配器
func NewSSESourceAdapter(logger *zap.Logger) *SSESourceAdapter {
    return &SSESourceAdapter{
        logger:    logger,
        messageCh: make(chan *ParsedMessage, 100),
    }
}

// Init 初始化SSE适配器
func (a *SSESourceAdapter) Init(ctx context.Context, config *SourceConfig) error {
    a.config = config.Config.(*SSEConfig)
    a.httpClient = &http.Client{
        Timeout: 10 * time.Second,
    }
    return nil
}

// Start 启动SSE监听
func (a *SSESourceAdapter) Start(ctx context.Context) error {
    ctx, cancel := context.WithCancel(ctx)
    a.cancelFunc = cancel

    go a.connectAndListen(ctx)
    return nil
}

// connectAndListen 连接并监听SSE流
func (a *SSESourceAdapter) connectAndListen(ctx context.Context) {
    for {
        select {
        case <-ctx.Done():
            return
        default:
        }

        req, err := http.NewRequestWithContext(ctx, "GET", a.config.URL, nil)
        if err != nil {
            a.logger.Error("Failed to create request", zap.Error(err))
            time.Sleep(time.Duration(a.config.ReconnectInterval) * time.Millisecond)
            continue
        }

        req.Header.Set("Accept", "text/event-stream")
        req.Header.Set("Last-Event-ID", a.getLastEventID())

        resp, err := a.httpClient.Do(req)
        if err != nil {
            a.logger.Error("SSE request failed", zap.Error(err))
            time.Sleep(time.Duration(a.config.ReconnectInterval) * time.Millisecond)
            continue
        }

        if resp.StatusCode == http.StatusOK {
            a.parseSSEStream(ctx, resp.Body)
        }

        resp.Body.Close()
    }
}

// parseSSEStream 解析SSE流
func (a *SSESourceAdapter) parseSSEStream(ctx context.Context, body io.ReadCloser) {
    scanner := bufio.NewScanner(body)
    for scanner.Scan() {
        select {
        case <-ctx.Done():
            return
        default:
        }

        line := scanner.Text()
        a.parseSSELine(line)
    }
}

// parseSSELine 解析SSE行
func (a *SSESourceAdapter) parseSSELine(line string) {
    if strings.HasPrefix(line, "data: ") {
        data := strings.TrimPrefix(line, "data: ")

        var jsonMap map[string]interface{}
        if err := json.Unmarshal([]byte(data), &jsonMap); err != nil {
            a.logger.Error("Failed to parse SSE data", zap.Error(err))
            return
        }

        message := &ParsedMessage{
            Payload: MessageBody{Data: jsonMap},
            Metadata: map[string]string{
                "source": "sse",
                "url":    a.config.URL,
            },
            Timestamp: time.Now().Unix(),
        }

        select {
        case a.messageCh <- message:
        default:
            a.logger.Warn("Message channel full, dropping message")
        }
    } else if strings.HasPrefix(line, "id: ") {
        eventID := strings.TrimPrefix(line, "id: ")
        a.setLastEventID(eventID)
    } else if strings.HasPrefix(line, "event: ") {
        eventType := strings.TrimPrefix(line, "event: ")
        a.logger.Debug("SSE event type", zap.String("type", eventType))
    }
}

// Parse 解析SSE消息
func (a *SSESourceAdapter) Parse(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    var data map[string]interface{}
    if err := json.Unmarshal(payload, &data); err != nil {
        return nil, fmt.Errorf("failed to parse JSON: %w", err)
    }

    return &ParsedMessage{
        Payload:  MessageBody{Data: data},
        Metadata: metadata,
    }, nil
}

// Stop 停止SSE监听
func (a *SSESourceAdapter) Stop(ctx context.Context) error {
    if a.cancelFunc != nil {
        a.cancelFunc()
    }
    return nil
}

// HealthCheck 健康检查
func (a *SSESourceAdapter) HealthCheck() bool {
    return a.cancelFunc != nil
}

// GetStatus 获取适配器状态
func (a *SSESourceAdapter) GetStatus() AdapterStatus {
    return AdapterStatus{
        Running:     a.HealthCheck(),
        LastEventID: a.getLastEventID(),
        URL:         a.config.URL,
    }
}

// getLastEventID 获取最后事件ID
func (a *SSESourceAdapter) getLastEventID() string {
    a.mu.RLock()
    defer a.mu.RUnlock()
    return a.lastEventID
}

// setLastEventID 设置最后事件ID
func (a *SSESourceAdapter) setLastEventID(eventID string) {
    a.mu.Lock()
    defer a.mu.Unlock()
    a.lastEventID = eventID
}
```

### 7.3.2 SSE适配器（Sink） - 向前端推送

SSE Sink适配器用于向前端浏览器实时推送数据，适用于实时监控面板、数据大屏等场景。

```go
type SSESinkAdapter struct {
    config      *SSESinkConfig
    server      *http.Server
    connections map[string]*SSEConnection
    mu          sync.RWMutex
    logger      *zap.Logger
}

// SSEConnection SSE连接封装
type SSEConnection struct {
    ClientID    string
    Writer      http.Flusher
    closed      bool
    closeOnce   sync.Once
    closeChan   chan struct{}
}

// NewSSESinkAdapter 创建SSE Sink适配器
func NewSSESinkAdapter(logger *zap.Logger) *SSESinkAdapter {
    return &SSESinkAdapter{
        connections: make(map[string]*SSEConnection),
        logger:      logger,
    }
}

// Init 初始化SSE Sink适配器
func (a *SSESinkAdapter) Init(ctx context.Context, config *SinkConfig) error {
    a.config = config.Config.(*SSESinkConfig)

    mux := http.NewServeMux()
    mux.HandleFunc("/api/sse/"+a.config.StreamID, a.handleSSEConnection)

    a.server = &http.Server{
        Addr:    fmt.Sprintf(":%d", a.config.Port),
        Handler: mux,
    }

    go func() {
        if err := a.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            a.logger.Error("SSE server error", zap.Error(err))
        }
    }()

    return nil
}

// handleSSEConnection 处理SSE连接
func (a *SSESinkAdapter) handleSSEConnection(w http.ResponseWriter, r *http.Request) {
    // 设置SSE响应头
    w.Header().Set("Content-Type", "text/event-stream")
    w.Header().Set("Cache-Control", "no-cache")
    w.Header().Set("Connection", "keep-alive")
    w.Header().Set("Access-Control-Allow-Origin", "*")

    flusher, ok := w.(http.Flusher)
    if !ok {
        http.Error(w, "Streaming not supported", http.StatusInternalServerError)
        return
    }

    clientID := uuid.New().String()
    conn := &SSEConnection{
        ClientID:  clientID,
        Writer:    flusher,
        closeChan: make(chan struct{}),
    }

    a.mu.Lock()
    a.connections[clientID] = conn
    a.mu.Unlock()

    a.logger.Info("New SSE client connected", zap.String("clientId", clientID))

    // 发送初始连接成功消息
    welcomeMsg := fmt.Sprintf("{\"type\":\"connected\",\"clientId\":\"%s\"}", clientID)
    a.sendSSEEvent(conn, welcomeMsg)

    // 保持连接，定期发送心跳
    heartbeatTicker := time.NewTicker(30 * time.Second)
    defer heartbeatTicker.Stop()

    for {
        select {
        case <-conn.closeChan:
            a.cleanupConnection(clientID)
            return
        case <-heartbeatTicker.C:
            a.sendSSEComment(conn, ": heartbeat")
        case <-r.Context().Done():
            a.cleanupConnection(clientID)
            return
        }
    }
}

// Send 发送消息到所有SSE客户端
func (a *SSESinkAdapter) Send(ctx context.Context, message *TransformedMessage) error {
    eventData, err := json.Marshal(message.Payload)
    if err != nil {
        return fmt.Errorf("failed to marshal message: %w", err)
    }

    a.mu.RLock()
    defer a.mu.RUnlock()

    for clientID, conn := range a.connections {
        if err := a.sendSSEEvent(conn, string(eventData)); err != nil {
            a.logger.Error("Failed to send SSE to client",
                zap.String("clientId", clientID),
                zap.Error(err))
            a.cleanupConnection(clientID)
        }
    }

    return nil
}

// SendBatch 批量发送消息
func (a *SSESinkAdapter) SendBatch(ctx context.Context, messages []*TransformedMessage) error {
    batchData := map[string]interface{}{
        "type":  "batch",
        "count": len(messages),
        "data":  messages,
    }

    eventData, err := json.Marshal(batchData)
    if err != nil {
        return fmt.Errorf("failed to marshal batch: %w", err)
    }

    a.mu.RLock()
    defer a.mu.RUnlock()

    for _, conn := range a.connections {
        if err := a.sendSSEEvent(conn, string(eventData)); err != nil {
            a.logger.Error("Failed to send batch SSE", zap.Error(err))
        }
    }

    return nil
}

// Disconnect 断开所有连接
func (a *SSESinkAdapter) Disconnect(ctx context.Context) error {
    a.mu.Lock()
    defer a.mu.Unlock()

    for clientID := range a.connections {
        a.cleanupConnection(clientID)
    }

    if a.server != nil {
        ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
        defer cancel()
        return a.server.Shutdown(ctx)
    }

    return nil
}

// HealthCheck 健康检查
func (a *SSESinkAdapter) HealthCheck() bool {
    return a.server != nil
}

// GetStatus 获取适配器状态
func (a *SSESinkAdapter) GetStatus() AdapterStatus {
    a.mu.RLock()
    defer a.mu.RUnlock()

    clients := make([]string, 0, len(a.connections))
    for clientID := range a.connections {
        clients = append(clients, clientID)
    }

    return AdapterStatus{
        Running:         a.HealthCheck(),
        ConnectedClients: clients,
        ClientCount:      len(a.connections),
    }
}

// sendSSEEvent 发送SSE事件
func (a *SSESinkAdapter) sendSSEEvent(conn *SSEConnection, data string) error {
    if conn.closed {
        return fmt.Errorf("connection closed")
    }

    fmt.Fprintf(conn.Writer, "data: %s\n\n", data)
    conn.Writer.Flush()
    return nil
}

// sendSSEComment 发送SSE注释（keep-alive）
func (a *SSESinkAdapter) sendSSEComment(conn *SSEConnection, comment string) error {
    if conn.closed {
        return fmt.Errorf("connection closed")
    }

    fmt.Fprintf(conn.Writer, "%s\n\n", comment)
    conn.Writer.Flush()
    return nil
}

// cleanupConnection 清理连接
func (a *SSESinkAdapter) cleanupConnection(clientID string) {
    a.mu.Lock()
    defer a.mu.Unlock()

    if conn, exists := a.connections[clientID]; exists {
        conn.closeOnce.Do(func() {
            conn.closed = true
            close(conn.closeChan)
        })
        delete(a.connections, clientID)
        a.logger.Info("SSE client disconnected", zap.String("clientId", clientID))
    }
}
```

**前端使用示例：**

```javascript
// 前端JavaScript - 连接SSE端点
const eventSource = new EventSource('http://localhost:8080/api/sse/realtime-data');

// 监听消息
eventSource.onmessage = function(event) {
    const data = JSON.parse(event.data);
    console.log('Received:', data);

    // 更新UI显示
    updateDashboard(data);
};

// 监听连接事件
eventSource.addEventListener('connected', function(event) {
    const data = JSON.parse(event.data);
    console.log('Connected with ID:', data.clientId);
});

// 错误处理
eventSource.onerror = function(error) {
    console.error('SSE error:', error);

    // 自动重连（EventSource会自动重连）
    // 可以添加额外的错误处理逻辑
};

// 关闭连接
// eventSource.close();
```

**配置示例：**

```yaml
sinks:
  - id: frontend-sse
    name: "前端实时数据推送"
    type: SSE_SINK
    enabled: true
    config:
      port: 8080
      streamId: realtime-data
      backlog: 100
      heartbeatInterval: 30000  # 30秒心跳
      cors:
        enabled: true
        allowedOrigins:
          - http://localhost:3000
          - https://dashboard.example.com
```

### 7.4 Zigbee适配器（Source）

Zigbee是一种低功耗、低速率的无线网状网络协议，需要通过Zigbee协调器或网关接入。

```go
package zigbee

import (
    "context"
    "fmt"
    "time"
)

type ZigbeeSourceAdapter struct {
    coordinator *ZigbeeCoordinator
    config      *ZigbeeConfig
    pollTicker  *time.Ticker
    messageCh   chan *ParsedMessage
}

func (a *ZigbeeSourceAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*ZigbeeConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *ZigbeeConfig")
    }

    // 初始化Zigbee协调器（通常通过USB适配器）
    coordinator, err := NewZigbeeCoordinator(
        a.config.SerialPort,  // 如: /dev/ttyUSB0
        a.config.Channel,     // Zigbee信道: 11-26
        a.config.PanID,       // PAN ID
    )
    if err != nil {
        return fmt.Errorf("failed to initialize Zigbee coordinator: %w", err)
    }
    a.coordinator = coordinator

    // 设置设备状态监听器
    a.coordinator.SetDeviceListener(a.handleDeviceMessage)

    return nil
}

func (a *ZigbeeSourceAdapter) Start(ctx context.Context) error {
    if err := a.coordinator.Start(); err != nil {
        return fmt.Errorf("failed to start coordinator: %w", err)
    }

    // 启动定期轮询（对于不支持主动上报的设备）
    if a.config.PollInterval > 0 {
        a.pollTicker = time.NewTicker(time.Duration(a.config.PollInterval) * time.Millisecond)
        go a.pollDevicesLoop(ctx)
    }

    return nil
}

func (a *ZigbeeSourceAdapter) handleDeviceMessage(message *ZigbeeMessage) {
    // 解析Zigbee消息（ZCL cluster）
    data := map[string]interface{}{
        "deviceId":   message.DeviceAddress,
        "clusterId":  message.ClusterID,
        "command":    message.Command,
    }

    // 根据Cluster ID解析数据
    switch message.ClusterID {
    case 0x0402: // Temperature Measurement
        data["temperature"] = a.parseTemperature(message.Payload)
    case 0x0405: // Relative Humidity
        data["humidity"] = a.parseHumidity(message.Payload)
    case 0x0006: // On/Off
        data["power"] = message.Payload[0] == 0x01
    }

    parsed := &ParsedMessage{
        Payload: MessageBody{Data: data},
        Metadata: map[string]string{
            "protocol":      "zigbee",
            "deviceAddress": message.DeviceAddress,
            "lqi":           fmt.Sprintf("%d", message.LQI),
        },
        Timestamp: time.Now().Unix(),
    }

    select {
    case a.messageCh <- parsed:
    default:
        // Channel full, drop message
    }
}

func (a *ZigbeeSourceAdapter) pollDevicesLoop(ctx context.Context) {
    for {
        select {
        case <-ctx.Done():
            return
        case <-a.pollTicker.C:
            a.pollDevices()
        }
    }
}

func (a *ZigbeeSourceAdapter) pollDevices() {
    // 轮询配置的设备列表
    for _, deviceAddress := range a.config.Devices {
        response, err := a.coordinator.ReadAttribute(
            deviceAddress,
            a.config.Endpoint,
            a.config.ClusterID,
            a.config.AttributeID,
        )
        if err != nil {
            // 记录错误，继续下一个设备
            continue
        }
        a.handleDeviceMessage(response)
    }
}

func (a *ZigbeeSourceAdapter) Parse(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    // Zigbee二进制帧解析
    frame := ParseZigbeeFrame(payload)

    return &ParsedMessage{
        Payload:   MessageBody{Data: a.parseZigbeeFrame(frame)},
        Metadata:  metadata,
        Timestamp: time.Now().Unix(),
    }, nil
}

func (a *ZigbeeSourceAdapter) Stop(ctx context.Context) error {
    if a.pollTicker != nil {
        a.pollTicker.Stop()
    }
    if a.coordinator != nil {
        return a.coordinator.Stop()
    }
    return nil
}

func (a *ZigbeeSourceAdapter) HealthCheck() bool {
    return a.coordinator != nil && a.coordinator.IsRunning()
}

func (a *ZigbeeSourceAdapter) GetStatus() *AdapterStatus {
    connectedDevices := []string{}
    if a.coordinator != nil {
        connectedDevices = a.coordinator.GetConnectedDevices()
    }

    return &AdapterStatus{
        Running:         a.HealthCheck(),
        ConnectedDevices: connectedDevices,
        DeviceCount:     len(connectedDevices),
    }
}
```

### 7.5 BLE适配器（双向）

Bluetooth Low Energy适配器，用于连接BLE设备。

```go
package ble

import (
    "context"
    "fmt"
    "time"

    "github.com/go-ble/ble"
)

type BLEAdapter struct {
    bleManager *BLEManager
    config     *BLEConfig
    messageCh  chan *ParsedMessage
}

func (a *BLEAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*BLEConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *BLEConfig")
    }

    // 初始化BLE管理器（使用TinyB或BlueZ）
    a.bleManager = NewBLEManager()

    if a.config.Mode == ModeCentral {
        // Central模式：主动扫描和连接
        a.bleManager.StartDiscovery()
        a.bleManager.SetDeviceDiscoveryListener(a.handleDeviceDiscovered)
    } else {
        // Peripheral模式：作为BLE外设
        a.bleManager.StartAdvertising(a.config.AdvertisementData)
    }

    return nil
}

func (a *BLEAdapter) Start(ctx context.Context) error {
    if a.config.Mode == ModeCentral {
        // 连接到配置的设备
        for _, deviceAddress := range a.config.TargetDevices {
            device, err := a.bleManager.Connect(deviceAddress)
            if err != nil {
                return fmt.Errorf("failed to connect to device %s: %w", deviceAddress, err)
            }
            device.SetConnectionListener(a.handleDeviceConnected)

            // 订阅特征值通知
            for _, serviceUUID := range a.config.Services {
                for _, characteristicUUID := range a.config.Characteristics {
                    if err := device.SubscribeToCharacteristic(
                        ble.MustParse(characteristicUUID),
                        a.handleCharacteristicNotification,
                    ); err != nil {
                        return fmt.Errorf("failed to subscribe to characteristic: %w", err)
                    }
                }
            }
        }
    }
    return nil
}

func (a *BLEAdapter) handleCharacteristicNotification(notification *BLECharacteristicNotification) {
    data := map[string]interface{}{
        "deviceAddress":       notification.DeviceAddress,
        "serviceUuid":         notification.ServiceUUID,
        "characteristicUuid":  notification.CharacteristicUUID,
        "value":              a.parseCharacteristicValue(notification.Value),
    }

    message := &ParsedMessage{
        Payload: MessageBody{Data: data},
        Metadata: map[string]string{
            "protocol": "ble",
        },
        Timestamp: time.Now().Unix(),
    }

    select {
    case a.messageCh <- message:
    default:
        // Channel full, drop message
    }
}

func (a *BLEAdapter) Send(ctx context.Context, message *TransformedMessage) error {
    deviceAddress := message.Metadata["targetDevice"]
    characteristicUUID := message.Metadata["characteristicUuid"]

    device := a.bleManager.GetConnectedDevice(deviceAddress)
    if device == nil {
        return fmt.Errorf("device not connected: %s", deviceAddress)
    }

    value := a.encodeCharacteristicValue(message.Payload.Data)
    return device.WriteCharacteristic(ble.MustParse(characteristicUUID), value)
}

func (a *BLEAdapter) Stop(ctx context.Context) error {
    if a.bleManager != nil {
        a.bleManager.StopDiscovery()
        a.bleManager.DisconnectAll()
    }
    return nil
}

func (a *BLEAdapter) HealthCheck() bool {
    return a.bleManager != nil && len(a.bleManager.GetConnectedDevices()) > 0
}

func (a *BLEAdapter) GetStatus() *AdapterStatus {
    return &AdapterStatus{
        Running:          a.HealthCheck(),
        ConnectedDevices: a.bleManager.GetConnectedDevices(),
    }
}
```

### 7.6 Kafka适配器（双向）

Apache Kafka是高吞吐量的分布式消息系统，适合大规模流数据处理。

```go
package kafka

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/IBM/sarama"
    "go.uber.org/zap"
)

type KafkaAdapter struct {
    config     *KafkaConfig
    consumer   sarama.ConsumerGroup
    producer   sarama.SyncProducer
    messageCh  chan *ParsedMessage
    logger     *zap.Logger
    cancelFunc context.CancelFunc
}

func (a *KafkaAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*KafkaConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *KafkaConfig")
    }

    // 初始化Consumer配置
    consumerConfig := sarama.NewConfig()
    consumerConfig.Version = sarama.V2_8_0_0
    consumerConfig.Consumer.Return.Errors = true
    consumerConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
    consumerConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin

    // 初始化Producer配置
    producerConfig := sarama.NewConfig()
    producerConfig.Version = sarama.V2_8_0_0
    producerConfig.Producer.RequiredAcks = sarama.WaitForAll
    producerConfig.Producer.Retry.Max = 3
    producerConfig.Producer.Retry.Backoff = 250 * time.Millisecond
    producerConfig.Producer.Compression = sarama.CompressionLZ4
    producerConfig.Producer.Return.Successes = true

    // 创建Consumer
    consumer, err := sarama.NewConsumerGroup(a.config.BootstrapServers, a.config.GroupID, consumerConfig)
    if err != nil {
        return fmt.Errorf("failed to create Kafka consumer: %w", err)
    }
    a.consumer = consumer

    // 创建Producer
    producer, err := sarama.NewSyncProducer(a.config.BootstrapServers, producerConfig)
    if err != nil {
        return fmt.Errorf("failed to create Kafka producer: %w", err)
    }
    a.producer = producer

    return nil
}

func (a *KafkaAdapter) Start(ctx context.Context) error {
    ctx, cancel := context.WithCancel(ctx)
    a.cancelFunc = cancel

    // 启动消费goroutine
    go a.consumeLoop(ctx)

    return nil
}

func (a *KafkaAdapter) consumeLoop(ctx context.Context) {
    handler := &kafkaConsumerHandler{
        messageCh: a.messageCh,
        logger:    a.logger,
    }

    for {
        select {
        case <-ctx.Done():
            return
        default:
        }

        if err := a.consumer.Consume(ctx, a.config.Topics, handler); err != nil {
            a.logger.Error("Kafka consumption error", zap.Error(err))
            time.Sleep(5 * time.Second)
        }
    }
}

type kafkaConsumerHandler struct {
    messageCh chan *ParsedMessage
    logger    *zap.Logger
}

func (h *kafkaConsumerHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *kafkaConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *kafkaConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for message := range claim.Messages() {
        // 解析消息
        var data map[string]interface{}
        if err := json.Unmarshal(message.Value, &data); err != nil {
            h.logger.Error("Failed to parse Kafka message", zap.Error(err))
            continue
        }

        parsed := &ParsedMessage{
            Payload: MessageBody{Data: data},
            Metadata: map[string]string{
                "topic":     message.Topic,
                "partition": fmt.Sprintf("%d", message.Partition),
                "offset":    fmt.Sprintf("%d", message.Offset),
                "key":       string(message.Key),
            },
            Timestamp: message.Timestamp.Unix(),
        }

        select {
        case h.messageCh <- parsed:
            session.MarkMessage(message, "")
        default:
            // Channel full, drop message
        }
    }
    return nil
}

func (a *KafkaAdapter) Send(ctx context.Context, message *TransformedMessage) error {
    topic := a.config.ProducerTopic
    key := message.Metadata["key"]

    // 序列化消息
    value, err := json.Marshal(message.Payload.Data)
    if err != nil {
        return fmt.Errorf("failed to serialize message: %w", err)
    }

    // 发送消息
    msg := &sarama.ProducerMessage{
        Topic: topic,
        Key:   sarama.StringEncoder(key),
        Value: sarama.ByteEncoder(value),
    }

    partition, offset, err := a.producer.SendMessage(msg)
    if err != nil {
        return fmt.Errorf("failed to send Kafka message: %w", err)
    }

    a.logger.Debug("Kafka message sent",
        zap.String("topic", topic),
        zap.Int32("partition", partition),
        zap.Int64("offset", offset),
    )

    return nil
}

func (a *KafkaAdapter) SendBatch(ctx context.Context, messages []*TransformedMessage) error {
    // 批量发送：提高吞吐量
    topic := a.config.ProducerTopic

    for _, message := range messages {
        key := message.Metadata["key"]
        value, err := json.Marshal(message.Payload.Data)
        if err != nil {
            a.logger.Error("Failed to serialize message", zap.Error(err))
            continue
        }

        msg := &sarama.ProducerMessage{
            Topic: topic,
            Key:   sarama.StringEncoder(key),
            Value: sarama.ByteEncoder(value),
        }

        if _, _, err := a.producer.SendMessage(msg); err != nil {
            a.logger.Error("Failed to send message to Kafka", zap.Error(err))
        }
    }

    return nil
}

func (a *KafkaAdapter) Stop(ctx context.Context) error {
    if a.cancelFunc != nil {
        a.cancelFunc()
    }
    if a.consumer != nil {
        return a.consumer.Close()
    }
    if a.producer != nil {
        return a.producer.Close()
    }
    return nil
}

func (a *KafkaAdapter) HealthCheck() bool {
    // 检查连接状态
    if a.consumer != nil {
        // 尝试获取集群元数据
        broker := sarama.NewBroker(a.config.BootstrapServers[0])
        if err := broker.Open(nil); err != nil {
            return false
        }
        defer broker.Close()
        return broker.Connected()
    }
    return false
}

func (a *KafkaAdapter) GetStatus() *AdapterStatus {
    return &AdapterStatus{
        Running:        a.HealthCheck(),
        BootstrapServers: a.config.BootstrapServers,
        Topics:         a.config.Topics,
    }
}
```

### 7.7 RocketMQ适配器（双向）

RocketMQ是阿里开源的分布式消息队列，适合高并发、高可靠的场景。

```go
package rocketmq

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/apache/rocketmq-client-go/v2"
    "github.com/apache/rocketmq-client-go/v2/consumer"
    "github.com/apache/rocketmq-client-go/v2/primitive"
    "github.com/apache/rocketmq-client-go/v2/producer"
    "go.uber.org/zap"
)

type RocketMQAdapter struct {
    config    *RocketMQConfig
    consumer  rocketmq.PushConsumer
    producer  *producer.Producer
    messageCh chan *ParsedMessage
    logger    *zap.Logger
}

func (a *RocketMQAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*RocketMQConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *RocketMQConfig")
    }

    // 初始化Producer
    p, err := rocketmq.NewProducer(
        producer.WithNameServer(a.config.NameSrvAddr),
        producer.WithGroupName(a.config.ProducerGroup),
        producer.WithRetry(3),
        producer.WithCompressMsgBodyOverHowmuch(1024*4),
    )
    if err != nil {
        return fmt.Errorf("failed to create RocketMQ producer: %w", err)
    }
    a.producer = p

    // 初始化Consumer
    c, err := rocketmq.NewPushConsumer(
        consumer.WithNameServer(a.config.NameSrvAddr),
        consumer.WithGroupName(a.config.ConsumerGroup),
        consumer.WithConsumeThreadMin(1),
        consumer.WithConsumeThreadMax(10),
        consumer.WithConsumerModel(redis.PushConsumerMode),
        // 相当于 CONSUME_FROM_LAST_OFFSET
        consumer.WithConsumeFromWhere(consumer.ConsumeFromLastOffset),
    )
    if err != nil {
        return fmt.Errorf("failed to create RocketMQ consumer: %w", err)
    }
    a.consumer = c

    return nil
}

func (a *RocketMQAdapter) Start(ctx context.Context) error {
    // 启动Producer
    if err := a.producer.Start(); err != nil {
        return fmt.Errorf("failed to start producer: %w", err)
    }

    // 注册消息监听器
    selector := consumer.MessageSelector{
        // 支持 Tag 过滤
        Expression: a.config.SubscriptionExpression,
    }

    err := a.consumer.Subscribe(a.config.Topics[0], selector, a.handleMessage)
    if err != nil {
        return fmt.Errorf("failed to subscribe: %w", err)
    }

    // 启动Consumer
    if err := a.consumer.Start(); err != nil {
        return fmt.Errorf("failed to start consumer: %w", err)
    }

    a.logger.Info("RocketMQ adapter started",
        zap.String("nameSrv", a.config.NameSrvAddr),
        zap.Strings("topics", a.config.Topics),
    )

    return nil
}

func (a *RocketMQAdapter) handleMessage(ctx context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
    for _, msg := range msgs {
        // 解析消息
        data, err := a.decodeRocketMQMessage(msg)
        if err != nil {
            a.logger.Error("Failed to decode RocketMQ message", zap.Error(err))
            // 稍后重试
            return consumer.ConsumeRetryLater, err
        }

        parsed := &ParsedMessage{
            Payload: MessageBody{Data: data},
            Metadata: map[string]string{
                "topic":   msg.Topic,
                "tags":    msg.GetTags(),
                "msgId":   msg.MsgId,
                "queueId": fmt.Sprintf("%d", msg.QueueId),
            },
            Timestamp: time.Unix(msg.BornTimestamp/1000, 0).Unix(),
        }

        select {
        case a.messageCh <- parsed:
            // 消费成功
        default:
            // Channel full, retry later
            return consumer.ConsumeRetryLater, fmt.Errorf("message channel full")
        }
    }

    return consumer.ConsumeSuccess, nil
}

func (a *RocketMQAdapter) decodeRocketMQMessage(msg *primitive.MessageExt) (map[string]interface{}, error) {
    // 尝试解析为JSON
    var data map[string]interface{}
    if err := json.Unmarshal(msg.Body, &data); err == nil {
        return data, nil
    }

    // 如果不是JSON，返回原始数据
    data = map[string]interface{}{
        "rawData": msg.Body,
        "length":  len(msg.Body),
    }
    return data, nil
}

func (a *RocketMQAdapter) Send(ctx context.Context, message *TransformedMessage) error {
    topic := message.Metadata["topic"]
    if topic == "" {
        topic = a.config.ProducerTopic
    }
    tags := message.Metadata["tags"]
    keys := message.Metadata["keys"]

    // 序列化消息
    body, err := json.Marshal(message.Payload.Data)
    if err != nil {
        return fmt.Errorf("failed to serialize message: %w", err)
    }

    // 构建RocketMQ消息
    msg := &primitive.Message{
        Topic: topic,
        Body:  body,
    }
    if tags != "" {
        msg.WithTags(tags)
    }
    if keys != "" {
        msg.WithKeys(keys)
    }

    // 发送消息（同步等待结果）
    result, err := a.producer.SendSync(ctx, msg)
    if err != nil {
        return fmt.Errorf("failed to send message: %w", err)
    }

    a.logger.Debug("RocketMQ message sent",
        zap.String("msgId", result.MsgID),
        zap.String("status", result.Status.String()),
    )

    return nil
}

func (a *RocketMQAdapter) SendBatch(ctx context.Context, messages []*TransformedMessage) error {
    // 批量发送（RocketMQ客户端内部有批量优化）
    for _, message := range messages {
        if err := a.Send(ctx, message); err != nil {
            a.logger.Error("Failed to send message", zap.Error(err))
        }
    }
    return nil
}

func (a *RocketMQAdapter) Stop(ctx context.Context) error {
    var errs []error

    if a.consumer != nil {
        if err := a.consumer.Shutdown(); err != nil {
            errs = append(errs, fmt.Errorf("consumer shutdown error: %w", err))
        }
    }

    if a.producer != nil {
        if err := a.producer.Shutdown(); err != nil {
            errs = append(errs, fmt.Errorf("producer shutdown error: %w", err))
        }
    }

    if len(errs) > 0 {
        return fmt.Errorf("shutdown errors: %v", errs)
    }
    return nil
}

func (a *RocketMQAdapter) HealthCheck() bool {
    // 检查Producer和Consumer状态
    return a.producer != nil && a.consumer != nil
}

func (a *RocketMQAdapter) GetStatus() *AdapterStatus {
    return &AdapterStatus{
        Running:       a.HealthCheck(),
        NameSrvAddr:   a.config.NameSrvAddr,
        ConsumerGroup: a.config.ConsumerGroup,
        ProducerGroup: a.config.ProducerGroup,
    }
}
```

### 7.8 ModBus TCP适配器

```go
package modbus

import (
    "context"
    "fmt"
    "time"

    "github.com/goburrow/modbus"
)

type ModbusTCPProtocolAdapter struct {
    master *modbus.TCPClient
    config *ModbusConfig
}

func (a *ModbusTCPProtocolAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*ModbusConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *ModbusConfig")
    }

    // 创建Modbus TCP主站
    handler := modbus.NewTCPClientHandler(fmt.Sprintf("%s:%d", a.config.Host, a.config.Port))
    handler.Timeout = 10 * time.Second
    handler.SlaveId = byte(a.config.SlaveID)

    a.master = modbus.NewTCPClient(handler)
    return nil
}

func (a *ModbusTCPProtocolAdapter) Parse(data []byte, metadata map[string]string) (*ParsedMessage, error) {
    // 解析ModBus响应帧
    // 实际实现需要使用Modbus库解析响应

    fields := map[string]interface{}{}
    for _, reg := range a.config.Registers {
        value := a.extractRegisterValue(data, reg)
        fields[reg.Name] = value
    }

    return &ParsedMessage{
        Payload:   MessageBody{Data: fields},
        Metadata:  metadata,
        Timestamp: time.Now().Unix(),
    }, nil
}

func (a *ModbusTCPProtocolAdapter) Encode(message *ParsedMessage, config interface{}) ([]byte, error) {
    // 构建ModBus写请求
    address := message.Metadata["address"]
    value := message.Payload.Data["value"]

    // 使用Modbus库构建写请求
    return modbusBuildWriteRequest(address, value)
}

// StartPolling 定时轮询寄存器
func (a *ModbusTCPProtocolAdapter) StartPolling(ctx context.Context) {
    ticker := time.NewTicker(time.Duration(a.config.PollInterval) * time.Millisecond)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            for _, reg := range a.config.Registers {
                data, err := a.master.ReadHoldingRegisters(
                    byte(a.config.SlaveID),
                    reg.Address,
                    reg.Count,
                )
                if err != nil {
                    continue
                }

                parsed, _ := a.Parse(data, map[string]string{"register": reg.Name})
                // Process the parsed message
                _ = parsed
            }
        }
    }
}

func (a *ModbusTCPProtocolAdapter) extractRegisterValue(data []byte, reg *RegisterConfig) interface{} {
    // 根据寄存器类型提取值
    // 实际实现需要根据Modbus协议解析
    return nil
}
```

### 7.3 HTTP适配器

```go
package http

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "time"
)

type HTTPProtocolAdapter struct {
    client *http.Client
    config *HTTPConfig
}

func (a *HTTPProtocolAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*HTTPConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *HTTPConfig")
    }

    a.client = &http.Client{
        Timeout: 10 * time.Second,
        Transport: &http.Transport{
            MaxIdleConns:        100,
            MaxIdleConnsPerHost: 10,
            IdleConnTimeout:     90 * time.Second,
        },
    }

    return nil
}

func (a *HTTPProtocolAdapter) Parse(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    contentType := metadata["content-type"]
    if contentType == "" {
        contentType = "application/json"
    }

    if contains(contentType, "json") {
        return a.parseJSON(payload, metadata)
    } else if contains(contentType, "protobuf") {
        return a.parseProtobuf(payload, metadata)
    }

    return &ParsedMessage{
        Payload: MessageBody{RawPayload: payload},
        Metadata: metadata,
    }, nil
}

func (a *HTTPProtocolAdapter) Encode(message *ParsedMessage, config interface{}) ([]byte, error) {
    httpConfig := config.(*HTTPConfig)

    body, err := json.Marshal(message.Payload.Data)
    if err != nil {
        return nil, fmt.Errorf("failed to marshal JSON: %w", err)
    }

    req, err := http.NewRequestWithContext(context.Background(),
        "POST",
        httpConfig.URL,
        bytes.NewReader(body),
    )
    if err != nil {
        return nil, fmt.Errorf("failed to create request: %w", err)
    }

    req.Header.Set("Content-Type", httpConfig.ContentType)
    if httpConfig.APIKey != "" {
        req.Header.Set("Authorization", "Bearer "+httpConfig.APIKey)
    }

    resp, err := a.client.Do(req)
    if err != nil {
        return nil, fmt.Errorf("HTTP request failed: %w", err)
    }
    defer resp.Body.Close()

    return io.ReadAll(resp.Body)
}

func (a *HTTPProtocolAdapter) parseJSON(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    var data map[string]interface{}
    if err := json.Unmarshal(payload, &data); err != nil {
        return nil, fmt.Errorf("failed to parse JSON: %w", err)
    }

    return &ParsedMessage{
        Payload:   MessageBody{Data: data},
        Metadata:  metadata,
        Timestamp: time.Now().Unix(),
    }, nil
}

func (a *HTTPProtocolAdapter) parseProtobuf(payload []byte, metadata map[string]string) (*ParsedMessage, error) {
    // Protobuf解析实现
    return &ParsedMessage{
        Payload: MessageBody{RawPayload: payload},
        Metadata: metadata,
    }, nil
}

func contains(s, substr string) bool {
    return len(s) >= len(substr) && (s == substr || len(s) > len(substr) && (
        s[:len(substr)] == substr ||
        s[len(s)-len(substr):] == substr ||
        containsMiddle(s, substr)))
}

func containsMiddle(s, substr string) bool {
    for i := 0; i <= len(s)-len(substr); i++ {
        if s[i:i+len(substr)] == substr {
            return true
        }
    }
    return false
}
```

### 7.4 适配器详细配置说明

#### 7.4.1 MQTT适配器配置

**适配器类型：**
- `MQTT_CLIENT` - MQTT客户端（Source）
- `MQTT_PRODUCER` - MQTT生产者（Sink）

**MQTT_CLIENT配置示例：**

```yaml
sources:
  - id: mqtt-input-1
    name: "MQTT传感器数据输入"
    type: MQTT_CLIENT
    enabled: true
    connection:
      # Broker地址
      broker: "tcp://broker.emqx.io:1883"

      # 客户端ID（可选，默认自动生成）
      clientId: "iot-proxy-client-1"

      # 订阅主题列表
      topics:
        - "sensor/+/data"
        - "device/+/status"

      # QoS级别（0, 1, 2）
      qos: 1

      # 用户名和密码
      username: "${MQTT_USERNAME:}"
      password: "${MQTT_PASSWORD:}"

      # 连接配置
      connectionTimeout: 30      # 连接超时（秒）
      keepAliveInterval: 60     # 心跳间隔（秒）
      automaticReconnect: true  # 自动重连
      cleanStart: true          # 清除会话

      # SSL/TLS配置
      ssl:
        enabled: false
        protocol: "TLSv1.3"
        keyStore: null
        keyStorePassword: null
        trustStore: null
        trustStorePassword: null

      # 遗嘱消息
      lastWill:
        enabled: true
        topic: "device/lastwill"
        message: "offline"
        qos: 1
        retained: false
```

**MQTT_PRODUCER配置示例：**

```yaml
sinks:
  - id: mqtt-output-1
    name: "MQTT消息发布"
    type: MQTT_PRODUCER
    enabled: true
    connection:
      # Broker地址
      broker: "tcp://broker.emqx.io:1883"

      # 客户端ID
      clientId: "iot-proxy-producer-1"

      # QoS级别
      qos: 1

      # 保留消息标志
      retained: false

      # 用户名和密码
      username: "${MQTT_USERNAME:}"
      password: "${MQTT_PASSWORD:}"

      # 连接配置
      connectionTimeout: 30
      keepAliveInterval: 60
      automaticReconnect: true

      # SSL/TLS配置
      ssl:
        enabled: false
        protocol: "TLSv1.3"
```

#### 7.4.2 HTTP适配器配置

**适配器类型：**
- `HTTP_SERVER` - HTTP服务器（Source）
- `HTTP_CLIENT` - HTTP客户端（Sink）

**HTTP_SERVER配置示例：**

```yaml
sources:
  - id: http-webhook
    name: "HTTP Webhook接收"
    type: HTTP_SERVER
    enabled: true
    connection:
      # 监听端口
      port: 8082

      # 绑定地址
      host: "0.0.0.0"

      # 接收路径
      path: "/webhook"

      # 支持的方法
      method: "POST"

      # 线程池大小
      threadPoolSize: 10

      # 最大请求大小（字节）
      maxRequestSize: 1048576

      # 超时配置
      readTimeout: 30000      # 读超时（毫秒）
      writeTimeout: 30000     # 写超时（毫秒）

      # CORS配置
      cors:
        enabled: true
        allowedOrigins: ["*"]
        allowedMethods: ["POST", "PUT", "GET"]
        allowedHeaders: ["*"]
        maxAge: 3600
```

**HTTP_CLIENT配置示例：**

```yaml
sinks:
  - id: http-output
    name: "HTTP POST输出"
    type: HTTP_CLIENT
    enabled: true
    connection:
      # 目标URL
      url: "https://api.example.com/iot/data"

      # HTTP方法
      method: "POST"

      # Content-Type
      contentType: "application/json"

      # 连接池配置
      maxConnections: 20
      maxPerRoute: 10

      # 超时配置
      connectTimeout: 10000    # 连接超时（毫秒）
      socketTimeout: 30000     # Socket超时（毫秒）

      # 请求头
      headers:
        Authorization: "Bearer ${API_TOKEN}"
        User-Agent: "IoT-Proxy/3.3.0"

      # SSL/TLS配置
      ssl:
        enabled: true
        verifyHostname: true
        trustAll: false

      # 重试配置
      retry:
        maxAttempts: 3
        initialBackoffMs: 1000
        maxBackoffMs: 10000
        retryableStatusCodes: [502, 503, 504]
```

#### 7.4.3 Kafka适配器配置

**适配器类型：**
- `KAFKA_CONSUMER` - Kafka消费者（Source）
- `KAFKA_PRODUCER` - Kafka生产者（Sink）

**KAFKA_CONSUMER配置示例：**

```yaml
sources:
  - id: kafka-input
    name: "Kafka消息队列输入"
    type: KAFKA_CONSUMER
    enabled: true
    connection:
      # Bootstrap服务器
      bootstrapServers: "localhost:9092"

      # 订阅主题
      topics:
        - "sensor-data"
        - "device-events"

      # 消费者组
      groupId: "iot-proxy-group"

      # 自动提交
      autoCommit: true
      autoCommitIntervalMs: 5000

      # 从哪个位置开始消费
      autoOffsetReset: "latest"  # earliest, latest

      # 最大拉取记录数
      maxPollRecords: 100

      # 会话超时
      sessionTimeoutMs: 30000

      # 心跳间隔
      heartbeatIntervalMs: 10000

      # Key反序列化器
      keyDeserializer: "org.apache.kafka.common.serialization.StringDeserializer"

      # Value反序列化器
      valueDeserializer: "org.apache.kafka.common.serialization.StringDeserializer"
```

**KAFKA_PRODUCER配置示例：**

```yaml
sinks:
  - id: kafka-output
    name: "Kafka消息队列输出"
    type: KAFKA_PRODUCER
    enabled: true
    connection:
      # Bootstrap服务器
      bootstrapServers: "localhost:9092"

      # 目标主题
      topic: "processed-data"

      # 确认模式
      acks: "1"  # 0, 1, all

      # 压缩类型
      compressionType: "lz4"  # none, gzip, snappy, lz4, zstd

      # 批量发送配置
      batchSize: 16384
      lingerMs: 10

      # 缓冲区大小
      bufferMemory: 33554432

      # 重试配置
      retries: 3
      retryBackoffMs: 100

      # Key序列化器
      keySerializer: "org.apache.kafka.common.serialization.StringSerializer"

      # Value序列化器
      valueSerializer: "org.apache.kafka.common.serialization.StringSerializer"
```

#### 7.4.4 WebSocket适配器配置

**适配器类型：**
- `WEBSOCKET_SERVER` - WebSocket服务器（Source/Sink）
- `WEBSOCKET_CLIENT` - WebSocket客户端（Source/Sink）

**WEBSOCKET_SERVER配置示例：**

```yaml
sources:
  - id: websocket-server
    name: "WebSocket服务器"
    type: WEBSOCKET_SERVER
    enabled: true
    connection:
      # 监听端口
      port: 8083

      # 绑定地址
      host: "0.0.0.0"

      # WebSocket路径
      path: "/ws"

      # 最大连接数
      maxConnections: 1000

      # 消息大小限制
      maxMessageSize: 65536

      # 心跳间隔（毫秒）
      heartbeatInterval: 30000

      # 空闲超时（毫秒）
      idleTimeout: 300000

      # SSL/TLS配置
      ssl:
        enabled: false
        keyStore: "keystore.jks"
        keyStorePassword: "changeit"
```

**WEBSOCKET_CLIENT配置示例：**

```yaml
sources:
  - id: websocket-client
    name: "WebSocket客户端"
    type: WEBSOCKET_CLIENT
    enabled: true
    connection:
      # 服务器URI
      uri: "ws://localhost:8083/ws"

      # 连接超时（毫秒）
      connectionTimeout: 10000

      # 最大帧大小
      maxFrameSize: 65536

      # 自动重连
      autoReconnect: true
      reconnectInterval: 5000

      # 消息队列大小
      messageQueueSize: 1000
```

#### 7.4.5 SSE适配器配置

**适配器类型：**
- `SSE_SOURCE` - SSE推送源（Source）- 接收SSE推送
- `SSE_SINK` - SSE推送服务（Sink）- 向前端推送SSE

**SSE_SOURCE配置示例：**

```yaml
sources:
  - id: sse-source
    name: "SSE数据源"
    type: SSE_SOURCE
    enabled: true
    connection:
      # SSE服务URL
      url: "https://api.example.com/sse/events"

      # 重连配置
      autoReconnect: true
      reconnectInterval: 5000

      # 超时配置
      readTimeout: 60000
      connectionTimeout: 10000

      # 请求头
      headers:
        Authorization: "Bearer ${API_TOKEN}"
        Accept: "text/event-stream"

      # 最后事件ID位置（用于断点续传）
      lastEventIdStorage: "/var/lib/iot-proxy/sse-state.dat"
```

**SSE_SINK配置示例：**

```yaml
sinks:
  - id: frontend-sse
    name: "前端SSE推送"
    type: SSE_SINK
    enabled: true
    connection:
      # 监听端口
      port: 8080

      # SSE路径
      path: "/api/sse/realtime"

      # 流ID
      streamId: "realtime-data"

      # 心跳间隔（毫秒）
      heartbeatInterval: 30000

      # 重连时间（毫秒）
      retryTime: 3000

      # 最大连接数
      maxConnections: 100

      # 事件名称
      eventName: "message"
```

#### 7.4.6 CoAP适配器配置

**适配器类型：**
- `COAP_SERVER` - CoAP服务器（Source）
- `COAP_CLIENT` - CoAP客户端（Sink）

**COAP_SERVER配置示例：**

```yaml
sources:
  - id: coap-server
    name: "CoAP服务器"
    type: COAP_SERVER
    enabled: true
    connection:
      # 监听端口
      port: 5683

      # 绑定地址
      host: "0.0.0.0"

      # 资源路径
      resources:
        - "/sensors"
        - "/devices"

      # 最大阻塞传输时间
      maxBlockSize: 512

      # DTLS安全配置
      dtls:
        enabled: false
        pskStore: "/path/to/psk"
```

**COAP_CLIENT配置示例：**

```yaml
sinks:
  - id: coap-client
    name: "CoAP客户端"
    type: COAP_CLIENT
    enabled: true
    connection:
      # CoAP服务器URI
      uri: "coap://192.168.1.100:5683/sensors"

      # 请求方法（GET, POST, PUT, DELETE）
      method: "POST"

      # 消息类型（CON, NON, ACK, RST）
      messageType: "CON"

      # 超时配置
      timeout: 5000

      # 重试次数
      retries: 3

      # 确认超时
      ackTimeout: 2000

      # DTLS配置
      dtls:
        enabled: false
        pskIdentity: "client1"
        pskKey: "secret"
```

#### 7.4.7 AMQP适配器配置

**适配器类型：**
- `AMQP_CONSUMER` - AMQP消费者（Source）
- `AMQP_PRODUCER` - AMQP生产者（Sink）

**AMQP_CONSUMER配置示例：**

```yaml
sources:
  - id: amqp-input
    name: "AMQP消息队列输入"
    type: AMQP_CONSUMER
    enabled: true
    connection:
      # 连接URI
      uri: "amqp://localhost:5672"

      # 虚拟主机
      virtualHost: "/"

      # 用户名和密码
      username: "guest"
      password: "guest"

      # 队列名称
      queue: "iot-data-queue"

      # 交换器
      exchange: "iot-exchange"
      exchangeType: "topic"

      # 路由键
      routingKey: "sensor.#"

      # 预取数量
      prefetchCount: 10

      # 自动确认
      autoAck: false
```

**AMQP_PRODUCER配置示例：**

```yaml
sinks:
  - id: amqp-output
    name: "AMQP消息队列输出"
    type: AMQP_PRODUCER
    enabled: true
    connection:
      # 连接URI
      uri: "amqp://localhost:5672"

      # 虚拟主机
      virtualHost: "/"

      # 用户名和密码
      username: "guest"
      password: "guest"

      # 交换器
      exchange: "iot-exchange"
      exchangeType: "topic"

      # 路由键
      routingKey: "sensor.data"

      # 消息持久化
      deliveryMode: 2  # 1=非持久化, 2=持久化

      # 发布确认
      publisherConfirms: true
```

#### 7.4.8 Redis适配器配置

**适配器类型：**
- `REDIS_SUBSCRIBER` - Redis订阅者（Source）
- `REDIS_PUBLISHER` - Redis发布者（Sink）

**REDIS_SUBSCRIBER配置示例：**

```yaml
sources:
  - id: redis-input
    name: "Redis发布订阅输入"
    type: REDIS_SUBSCRIBER
    enabled: true
    connection:
      # Redis服务器
      host: "localhost"
      port: 6379

      # 密码
      password: "${REDIS_PASSWORD:}"

      # 数据库
      database: 0

      # 订阅的频道
      channels:
        - "sensor:*"
        - "device:*"

      # 模式订阅（pattern）
      patterns:
        - "sensor:*"
        - "device:alert:*"

      # 连接池配置
      maxConnections: 10
      maxIdle: 5
      minIdle: 1
```

**REDIS_PUBLISHER配置示例：**

```yaml
sinks:
  - id: redis-output
    name: "Redis发布订阅输出"
    type: REDIS_PUBLISHER
    enabled: true
    connection:
      # Redis服务器
      host: "localhost"
      port: 6379

      # 密码
      password: "${REDIS_PASSWORD:}"

      # 数据库
      database: 0

      # 发布频道
      channel: "processed-data"

      # 连接池配置
      maxConnections: 10
      maxIdle: 5
      minIdle: 1
```

#### 7.4.9 Modbus TCP适配器配置

**适配器类型：**
- `MODBUS_TCP_MASTER` - Modbus TCP主站（Source/Sink）

**MODBUS_TCP_MASTER配置示例：**

```yaml
sources:
  - id: modbus-tcp
    name: "Modbus TCP数据采集"
    type: MODBUS_TCP_MASTER
    enabled: true
    connection:
      # Modbus从站地址
      host: "192.168.1.100"
      port: 502

      # 从站ID
      slaveId: 1

      # 寄存器配置
      registers:
        - name: "temperature"
          function: "READ_INPUT_REGISTERS"  # 或 READ_HOLDING_REGISTERS
          address: 0
          count: 1
          dataType: "FLOAT"  # INT16, UINT16, INT32, UINT32, FLOAT

        - name: "humidity"
          function: "READ_INPUT_REGISTERS"
          address: 2
          count: 1
          dataType: "FLOAT"

        - name: "status"
          function: "READ_COILS"
          address: 0
          count: 8

      # 轮询间隔（毫秒）
      pollInterval: 1000

      # 超时配置
      timeout: 5000

      # 重连配置
      autoReconnect: true
      reconnectInterval: 5000

      # 数据处理
      dataProcessing:
        endian: "BIG"  # BIG, LITTLE
        wordOrder: "BIG"  # BIG, LITTLE
        scaleFactor: 0.1
        offset: 0
```

#### 7.4.10 OPC UA适配器配置

**适配器类型：**
- `OPCUA_CLIENT` - OPC UA客户端（Source）

**OPCUA_CLIENT配置示例：**

```yaml
sources:
  - id: opcua-client
    name: "OPC UA数据采集"
    type: OPCUA_CLIENT
    enabled: true
    connection:
      # OPC UA服务器端点
      endpointUrl: "opc.tcp://192.168.1.100:4840"

      # 安全策略
      securityPolicy: "None"  # None, Basic128Rsa15, Basic256, Basic256Sha256

      # 安全模式
      securityMode: "None"  # None, Sign, SignAndEncrypt

      # 用户名和密码（可选）
      username: "${OPC_USERNAME:}"
      password: "${OPC_PASSWORD:}"

      # 要订阅的节点
      nodes:
        - nodeId: "ns=2;s=Temperature"
          name: "temperature"
          samplingInterval: 1000

        - nodeId: "ns=2;s=Humidity"
          name: "humidity"
          samplingInterval: 1000

        - nodeId: "ns=2;s=DeviceStatus"
          name: "status"
          samplingInterval: 5000

      # 订阅配置
      subscription:
        publishingInterval: 1000
        lifetimeCount: 100
        maxKeepAliveCount: 10
        maxNotificationsPerPublish: 100

      # 超时配置
        requestTimeout: 5000

      # 证书配置（用于加密）
      certificate:
        enabled: false
        clientCertificate: "/path/to/client.crt"
        clientPrivateKey: "/path/to/client.key"
        trustStore: "/path/to/truststore.jks"
        trustStorePassword: "changeit"
```

#### 7.4.11 RocketMQ适配器配置

**适配器类型：**
- `ROCKETMQ_CONSUMER` - RocketMQ消费者（Source）
- `ROCKETMQ_PRODUCER` - RocketMQ生产者（Sink）

**ROCKETMQ_CONSUMER配置示例：**

```yaml
sources:
  - id: rocketmq-input
    name: "RocketMQ消息队列输入"
    type: ROCKETMQ_CONSUMER
    enabled: true
    connection:
      # Name Server地址
      nameServerAddr: "localhost:9876"

      # 消费者组
      consumerGroup: "iot-proxy-consumer-group"

      # 订阅主题
      topic: "sensor-data"

      # 订阅表达式
      subscription: "*"

      # 消费模式
      consumeMode: "CONCURRENTLY"  # CONCURRENTLY, ORDERLY

      # 消息模型
      messageModel: "CLUSTERING"  # CLUSTERING, BROADCASTING

      # 消费线程数
      consumeThreadMin: 1
      consumeThreadMax: 10

      # 最大重试次数
      maxReconsumeTimes: 3

      # 消息拉取批量大小
      pullBatchSize: 32

      # 消息拉取间隔
      pullInterval: 0
```

**ROCKETMQ_PRODUCER配置示例：**

```yaml
sinks:
  - id: rocketmq-output
    name: "RocketMQ消息队列输出"
    type: ROCKETMQ_PRODUCER
    enabled: true
    connection:
      # Name Server地址
      nameServerAddr: "localhost:9876"

      # 生产者组
      producerGroup: "iot-proxy-producer-group"

      # 目标主题
      topic: "processed-data"

      # 发送超时
      sendMsgTimeout: 3000

      # 失败重试
      retryTimesWhenSendFailed: 2

      # 消息压缩
      compressMsgBodyOverHowmuch: 4096

      # 最大消息大小
      maxMessageSize: 4194304

      # 消息轨迹
      traceTopic: "RMQ_SYS_TRACE_TOPIC"
```

#### 7.4.12 ActiveMQ适配器配置

**适配器类型：**
- `ACTIVEMQ_CONSUMER` - ActiveMQ消费者（Source）
- `ACTIVEMQ_PRODUCER` - ActiveMQ生产者（Sink）

**ACTIVEMQ_CONSUMER配置示例：**

```yaml
sources:
  - id: activemq-input
    name: "ActiveMQ消息队列输入"
    type: ACTIVEMQ_CONSUMER
    enabled: true
    connection:
      # Broker URL
      brokerUrl: "tcp://localhost:61616"

      # 用户名和密码
      username: "${ACTIVEMQ_USERNAME:}"
      password: "${ACTIVEMQ_PASSWORD:}"

      # 目标队列或主题
      destinationName: "sensor.data"
      destinationType: "QUEUE"  # QUEUE, TOPIC

      # 确认模式
      acknowledgeMode: "AUTO_ACKNOWLEDGE"

      # 客户端ID
      clientId: "iot-proxy-consumer"

      # 持久订阅
      durableSubscription: false

      # 预取数量
      prefetchCount: 10

      # 连接池配置
      maxConnections: 10
      idleTimeout: 30000
```

**ACTIVEMQ_PRODUCER配置示例：**

```yaml
sinks:
  - id: activemq-output
    name: "ActiveMQ消息队列输出"
    type: ACTIVEMQ_PRODUCER
    enabled: true
    connection:
      # Broker URL
      brokerUrl: "tcp://localhost:61616"

      # 用户名和密码
      username: "${ACTIVEMQ_USERNAME:}"
      password: "${ACTIVEMQ_PASSWORD:}"

      # 目标队列或主题
      destinationName: "processed.data"
      destinationType: "QUEUE"

      # 消息持久化
      deliveryMode: "PERSISTENT"

      # 优先级（0-9）
      priority: 4

      # 生存时间（毫秒）
      timeToLive: 0

      # 异步发送
      asyncSend: false

      # 连接池配置
      maxConnections: 10
      idleTimeout: 30000
```

---

## 8. 云平台适配器设计

### 8.1 阿里云IoT适配器

```go
package aliyun

import (
    "context"
    "crypto/hmac"
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "strconv"
    "time"

    "github.com/eclipse/paho.mqtt.golang"
    "github.com/google/uuid"
)

type AliyunIoTAdapter struct {
    config     *AliyunIoTConfig
    mqttClient mqtt.Client
}

func (a *AliyunIoTAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*AliyunIoTConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *AliyunIoTConfig")
    }

    // 生成阿里云MQTT连接参数
    timestamp := time.Now().UnixMilli()
    clientID := fmt.Sprintf("%s|securemode=3,signmethod=hmacsha256,timestamp=%d|",
        a.config.DeviceName, timestamp)
    username := fmt.Sprintf("%s&%s", a.config.DeviceName, a.config.ProductKey)
    password := a.generateSignature(timestamp)

    broker := fmt.Sprintf("ssl://%s.iot-as-mqtt.cn-shanghai.aliyuncs.com:1883", a.config.Region)

    opts := mqtt.NewClientOptions()
    opts.AddBroker(broker)
    opts.SetClientID(clientID)
    opts.SetUsername(username)
    opts.SetPassword(password)
    opts.SetAutoReconnect(true)

    a.mqttClient = mqtt.NewClient(opts)
    if token := a.mqttClient.Connect(); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to connect to Aliyun IoT: %w", token.Error())
    }

    // 订阅云端指令
    commandTopic := fmt.Sprintf("/sys/%s/%s/thing/service/property/set",
        a.config.ProductKey, a.config.DeviceName)
    if token := a.mqttClient.Subscribe(commandTopic, 1, a.handleCommand); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to subscribe to command topic: %w", token.Error())
    }

    return nil
}

func (a *AliyunIoTAdapter) Publish(ctx context.Context, message *Message) error {
    // 转换为阿里云Alink格式
    alink := map[string]interface{}{
        "id":      uuid.New().String(),
        "version": "1.0",
        "method":  "thing.event.property.post",
        "params":  message.Data,
    }

    topic := fmt.Sprintf("/sys/%s/%s/thing/event/property/post",
        a.config.ProductKey, a.config.DeviceName)

    payload, err := json.Marshal(alink)
    if err != nil {
        return fmt.Errorf("failed to marshal Alink payload: %w", err)
    }

    token := a.mqttClient.Publish(topic, 1, false, payload)
    if token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to publish message: %w", token.Error())
    }

    return nil
}

func (a *AliyunIoTAdapter) generateSignature(timestamp int64) string {
    // 阿里云IoT签名算法
    content := fmt.Sprintf("clientId%sdeviceName%sproductKey%stimestamp%d",
        a.config.DeviceName, a.config.DeviceName, a.config.ProductKey, timestamp)

    h := hmac.New(sha256.New, []byte(a.config.DeviceSecret))
    h.Write([]byte(content))

    return hex.EncodeToString(h.Sum(nil))
}

func (a *AliyunIoTAdapter) handleCommand(client mqtt.Client, msg mqtt.Message) {
    // 处理云端下发的指令
    // 转换为统一格式并路由到输入端
    _ = msg.Payload()
}
```

### 8.2 AWS IoT适配器

```go
package aws

import (
    "context"
    "crypto/tls"
    "encoding/json"
    "fmt"
    "io/ioutil"

    "github.com/eclipse/paho.mqtt.golang"
)

type AwsIoTAdapter struct {
    config *AWSIotConfig
    client mqtt.Client
}

func (a *AwsIoTAdapter) Init(ctx context.Context, config interface{}) error {
    var ok bool
    a.config, ok = config.(*AWSIotConfig)
    if !ok {
        return fmt.Errorf("invalid config type, expected *AWSIotConfig")
    }

    // 使用AWS IoT证书认证
    cert, err := tls.LoadX509KeyPair(
        a.config.CertificateFile,
        a.config.PrivateKeyFile,
    )
    if err != nil {
        return fmt.Errorf("failed to load certificates: %w", err)
    }

    tlsConfig := &tls.Config{
        Certificates: []tls.Certificate{cert},
        ClientAuth:   tls.NoClientCert,
    }

    broker := fmt.Sprintf("ssl://%s.iot.%s.amazonaws.com:8883",
        a.config.AWSRegion, a.config.AWSRegion)

    opts := mqtt.NewClientOptions()
    opts.AddBroker(broker)
    opts.SetClientID(a.config.ClientID)
    opts.SetTLSConfig(tlsConfig)
    opts.SetAutoReconnect(true)

    a.client = mqtt.NewClient(opts)
    if token := a.client.Connect(); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to connect to AWS IoT: %w", token.Error())
    }

    // 订阅Shadow更新
    shadowTopic := fmt.Sprintf("$aws/things/%s/shadow/update/delta", a.config.ThingName)
    if token := a.client.Subscribe(shadowTopic, 1, a.handleShadowUpdate); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to subscribe to shadow topic: %w", token.Error())
    }

    return nil
}

func (a *AwsIoTAdapter) Publish(ctx context.Context, message *Message) error {
    // 发送到AWS IoT Shadow
    shadow := map[string]interface{}{
        "state": map[string]interface{}{
            "reported": message.Data,
        },
    }

    topic := fmt.Sprintf("$aws/things/%s/shadow/update", a.config.ThingName)

    payload, err := json.Marshal(shadow)
    if err != nil {
        return fmt.Errorf("failed to marshal shadow update: %w", err)
    }

    token := a.client.Publish(topic, 1, false, payload)
    if token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to publish shadow update: %w", token.Error())
    }

    return nil
}

func (a *AwsIoTAdapter) handleShadowUpdate(client mqtt.Client, msg mqtt.Message) {
    // 处理Shadow更新
    var shadow ShadowDocument
    payload, _ := ioutil.ReadAll(msg.Payload())
    if err := json.Unmarshal(payload, &shadow); err == nil {
        // 路由到输入端
        _ = shadow
    }
}

type ShadowDocument struct {
    State struct {
        Desired  map[string]interface{} `json:"desired"`
        Reported map[string]interface{} `json:"reported"`
        Delta    map[string]interface{} `json:"delta"`
    } `json:"state"`
}
```

### 8.3 腾讯云IoT适配器

```go
type TencentIoTAdapter struct {
    config     *TencentIoTConfig
    mqttClient mqtt.Client
    logger     *zap.Logger
}

// NewTencentIoTAdapter 创建腾讯云IoT适配器
func NewTencentIoTAdapter(logger *zap.Logger) *TencentIoTAdapter {
    return &TencentIoTAdapter{
        logger: logger,
    }
}

// Init 初始化腾讯云IoT适配器
func (a *TencentIoTAdapter) Init(ctx context.Context, config interface{}) error {
    a.config = config.(*TencentIoTConfig)

    // 腾讯云IoT使用腾讯云的MQTT broker
    broker := "iotcloud-mqtt.gz.tencentdevices.com:1883"

    opts := mqtt.NewClientOptions()
    opts.AddBroker(broker)
    opts.SetClientID(a.config.ClientID)
    opts.SetUsername(a.config.Username)
    opts.SetPassword(a.config.Password)
    opts.SetAutoReconnect(true)

    a.mqttClient = mqtt.NewClient(opts)
    if token := a.mqttClient.Connect(); token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to connect to Tencent IoT: %w", token.Error())
    }

    // 订阅属性下发
    topic := fmt.Sprintf("$thing/down/property/%s/%s", a.config.ProductID, a.config.DeviceName)
    if token := a.mqttClient.Subscribe(topic, 1, a.handleCommand); token.Wait() && token.Error() != nil {
        a.logger.Error("Failed to subscribe to commands", zap.Error(token.Error()))
    }

    return nil
}

// handleCommand 处理云平台下发的命令
func (a *TencentIoTAdapter) handleCommand(client mqtt.Client, msg mqtt.Message) {
    a.logger.Info("Received command from Tencent IoT",
        zap.String("topic", msg.Topic()),
        zap.String("payload", string(msg.Payload())))
}

// Publish 发布消息到腾讯云IoT
func (a *TencentIoTAdapter) Publish(ctx context.Context, message *Message) error {
    // 腾讯云IoT数据上报格式
    payload := map[string]interface{}{
        "method":      "report",
        "clientToken": uuid.New().String(),
        "timestamp":   time.Now().UnixMilli(),
        "params":      message.Data,
    }

    topic := fmt.Sprintf("$thing/up/property/%s/%s", a.config.ProductID, a.config.DeviceName)

    data, err := json.Marshal(payload)
    if err != nil {
        return fmt.Errorf("failed to marshal payload: %w", err)
    }

    token := a.mqttClient.Publish(topic, 1, false, data)
    if token.Wait() && token.Error() != nil {
        return fmt.Errorf("failed to publish: %w", token.Error())
    }

    return nil
}
```

---

## 9. 安全设计

### 8.1 传输安全

| 层级 | 安全措施 | 实现方式 |
|------|----------|----------|
| 网络层 | TLS/SSL | TLS 1.3 |
| 应用层 | 端到端加密 | AES-256加密payload |
| 认证层 | 设备认证 | Token/证书双向认证 |

### 8.2 数据加密

```go
type MessageEncryptor struct {
    engine *cryptoEngine
}

// NewMessageEncryptor 创建消息加密器
func NewMessageEncryptor() *MessageEncryptor {
    return &MessageEncryptor{
        engine: newCryptoEngine(),
    }
}

// Encrypt 加密消息
func (e *MessageEncryptor) Encrypt(message *Message, config *CryptoConfig) (*EncryptedMessage, error) {
    plaintext, err := serialize(message)
    if err != nil {
        return nil, fmt.Errorf("failed to serialize message: %w", err)
    }

    switch config.Algorithm {
    case "AES_256_CBC":
        iv := generateIV()
        ciphertext, err := e.engine.encrypt(plaintext, config.Key, iv)
        if err != nil {
            return nil, fmt.Errorf("encryption failed: %w", err)
        }
        return &EncryptedMessage{
            Algorithm:  "AES_256_CBC",
            IV:         iv,
            Ciphertext: ciphertext,
        }, nil

    case "RSA_OAEP":
        rsaCipher, err := e.engine.encryptAsymmetric(plaintext, config.PublicKey)
        if err != nil {
            return nil, fmt.Errorf("RSA encryption failed: %w", err)
        }
        return &EncryptedMessage{
            Algorithm:  "RSA_OAEP",
            Ciphertext: rsaCipher,
        }, nil

    default:
        return nil, fmt.Errorf("unsupported algorithm: %s", config.Algorithm)
    }
}

// Decrypt 解密消息
func (e *MessageEncryptor) Decrypt(encrypted *EncryptedMessage, config *CryptoConfig) (*Message, error) {
    plaintext, err := e.engine.decrypt(encrypted.Ciphertext, config.Key, encrypted.IV)
    if err != nil {
        return nil, fmt.Errorf("decryption failed: %w", err)
    }

    return deserialize(plaintext)
}
```

### 8.3 签名验证

```go
type MessageSigner struct{}

// NewMessageSigner 创建消息签名器
func NewMessageSigner() *MessageSigner {
    return &MessageSigner{}
}

// Sign 对消息进行签名
func (s *MessageSigner) Sign(message *Message, config *SignConfig) (*SignedMessage, error) {
    data, err := serialize(message)
    if err != nil {
        return nil, fmt.Errorf("failed to serialize message: %w", err)
    }

    var signature []byte

    switch config.Algorithm {
    case "HMAC_SHA256":
        signature = hmacSha256(data, config.SecretKey)
    case "RSA_SHA256":
        signature, err = rsaSign(data, config.PrivateKey)
        if err != nil {
            return nil, fmt.Errorf("RSA signing failed: %w", err)
        }
    default:
        return nil, fmt.Errorf("unsupported algorithm: %s", config.Algorithm)
    }

    return &SignedMessage{
        Data:      data,
        Signature: signature,
        Algorithm: config.Algorithm,
    }, nil
}

// Verify 验证消息签名
func (s *MessageSigner) Verify(signed *SignedMessage, config *SignConfig) bool {
    var expected []byte
    var err error

    switch config.Algorithm {
    case "HMAC_SHA256":
        expected = hmacSha256(signed.Data, config.SecretKey)
        return hmac.Equal(expected, signed.Signature)

    case "RSA_SHA256":
        return rsaVerify(signed.Data, signed.Signature, config.PublicKey)

    default:
        return false
    }
}

// hmacSha256 计算HMAC-SHA256
func hmacSha256(data, key []byte) []byte {
    h := hmac.NewSHA256()
    h.Write(key)
    h.Write(data)
    return h.Sum(nil)
}

// rsaSign RSA签名
func rsaSign(data, privateKey []byte) ([]byte, error) {
    // RSA签名实现
    return nil, nil
}

// rsaVerify RSA验签
func rsaVerify(data, signature, publicKey []byte) bool {
    // RSA验签实现
    return true
}
```

### 8.4 API认证机制

#### 8.4.1 认证方式

系统支持以下API认证方式：

| 认证方式 | 适用场景 | 安全级别 | 配置项 |
|---------|---------|---------|--------|
| API Key | 开发测试、内部服务 | 中 | `apiKey` |
| JWT Token | 生产环境、微服务调用 | 高 | `jwtSecret` |
| mTLS | 高安全场景 | 最高 | `tlsCert`, `tlsKey` |
| OAuth2 | 企业级集成 | 高 | `oauth2` |

#### 8.4.2 API Key认证

```go
package auth

import (
    "crypto/subtle"
    "encoding/base64"
    "net/http"
    "strings"
)

// APIKeyAuth API Key认证器
type APIKeyAuth struct {
    validKeys map[string]string // key => user
}

// NewAPIKeyAuth 创建API Key认证器
func NewAPIKeyAuth(keys map[string]string) *APIKeyAuth {
    return &APIKeyAuth{
        validKeys: keys,
    }
}

// Authenticate 认证请求
func (a *APIKeyAuth) Authenticate(r *http.Request) (string, bool) {
    // 支持两种方式传递API Key:
    // 1. Authorization header: Bearer <api-key>
    // 2. Query parameter: api_key=<api-key>

    // 从Authorization header获取
    authHeader := r.Header.Get("Authorization")
    if authHeader != "" {
        parts := strings.SplitN(authHeader, " ", 2)
        if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" {
            apiKey := parts[1]
            if user, ok := a.validKeys[apiKey]; ok {
                return user, true
            }
        }
    }

    // 从query参数获取
    apiKey := r.URL.Query().Get("api_key")
    if apiKey != "" {
        if user, ok := a.validKeys[apiKey]; ok {
            return user, true
        }
    }

    return "", false
}

// Middleware HTTP中间件
func (a *APIKeyAuth) Middleware(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        user, ok := a.Authenticate(r)
        if !ok {
            w.Header().Set("WWW-Authenticate", `Bearer realm="API Key"`)
            http.Error(w, "Unauthorized", http.StatusUnauthorized)
            return
        }

        // 将用户信息存入context
        ctx := contextWithUser(r.Context(), user)
        next.ServeHTTP(w, r.WithContext(ctx))
    })
}
```

#### 8.4.3 JWT Token认证

```go
package auth

import (
    "net/http"
    "strings"
    "time"

    "github.com/golang-jwt/jwt/v5"
)

// JWTAuth JWT认证器
type JWTAuth struct {
    secretKey     []byte
    issuer        string
    tokenExpiry   time.Duration
    refreshExpiry time.Duration
}

// Claims JWT声明
type Claims struct {
    UserID   string   `json:"user_id"`
    Username string   `json:"username"`
    Roles    []string `json:"roles"`
    jwt.RegisteredClaims
}

// NewJWTAuth 创建JWT认证器
func NewJWTAuth(secret, issuer string, tokenExpiry, refreshExpiry time.Duration) *JWTAuth {
    return &JWTAuth{
        secretKey:     []byte(secret),
        issuer:        issuer,
        tokenExpiry:   tokenExpiry,
        refreshExpiry: refreshExpiry,
    }
}

// GenerateToken 生成访问令牌
func (j *JWTAuth) GenerateToken(userID, username string, roles []string) (string, error) {
    now := time.Now()
    claims := Claims{
        UserID:   userID,
        Username: username,
        Roles:    roles,
        RegisteredClaims: jwt.RegisteredClaims{
            Issuer:    j.issuer,
            Subject:   userID,
            ExpiresAt: jwt.NewNumericDate(now.Add(j.tokenExpiry)),
            IssuedAt:  jwt.NewNumericDate(now),
            NotBefore: jwt.NewNumericDate(now),
        },
    }

    token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
    return token.SignedString(j.secretKey)
}

// GenerateRefreshToken 生成刷新令牌
func (j *JWTAuth) GenerateRefreshToken(userID string) (string, error) {
    now := time.Now()
    claims := jwt.RegisteredClaims{
        Issuer:    j.issuer,
        Subject:   userID,
        ExpiresAt: jwt.NewNumericDate(now.Add(j.refreshExpiry)),
        IssuedAt:  jwt.NewNumericDate(now),
    }

    token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
    return token.SignedString(j.secretKey)
}

// ValidateToken 验证令牌
func (j *JWTAuth) ValidateToken(tokenString string) (*Claims, error) {
    token, err := jwt.ParseWithClaims(tokenString, &Claims{}, func(token *jwt.Token) (interface{}, error) {
        if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
            return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
        }
        return j.secretKey, nil
    })

    if err != nil {
        return nil, err
    }

    if claims, ok := token.Claims.(*Claims); ok && token.Valid {
        return claims, nil
    }

    return nil, fmt.Errorf("invalid token")
}

// RefreshToken 刷新令牌
func (j *JWTAuth) RefreshToken(refreshToken string) (string, error) {
    token, err := jwt.Parse(refreshToken, func(token *jwt.Token) (interface{}, error) {
        return j.secretKey, nil
    })

    if err != nil {
        return "", err
    }

    if claims, ok := token.Claims.(jwt.MapClaims); ok && token.Valid {
        userID := claims["sub"].(string)
        username := claims["username"].(string)
        roles := claims["roles"].([]string)

        return j.GenerateToken(userID, username, roles)
    }

    return "", fmt.Errorf("invalid refresh token")
}

// Middleware HTTP中间件
func (j *JWTAuth) Middleware(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        authHeader := r.Header.Get("Authorization")
        if authHeader == "" {
            http.Error(w, "Missing authorization header", http.StatusUnauthorized)
            return
        }

        parts := strings.SplitN(authHeader, " ", 2)
        if len(parts) != 2 || strings.ToLower(parts[0]) != "bearer" {
            http.Error(w, "Invalid authorization header format", http.StatusUnauthorized)
            return
        }

        claims, err := j.ValidateToken(parts[1])
        if err != nil {
            http.Error(w, "Invalid token", http.StatusUnauthorized)
            return
        }

        // 将用户信息存入context
        ctx := contextWithUser(r.Context(), claims.UserID)
        ctx = contextWithRoles(ctx, claims.Roles)
        next.ServeHTTP(w, r.WithContext(ctx))
    })
}
```

#### 8.4.4 基于角色的访问控制（RBAC）

```go
package auth

import (
    "context"
    "net/http"
)

// Role 角色
type Role string

const (
    RoleAdmin     Role = "admin"
    RoleOperator  Role = "operator"
    RoleViewer    Role = "viewer"
    RoleAPIClient Role = "api_client"
)

// Permission 权限
type Permission string

const (
    PermReadConfig    Permission = "config:read"
    PermWriteConfig   Permission = "config:write"
    PermManageAdapters Permission = "adapters:manage"
    PermViewMetrics   Permission = "metrics:view"
    PermViewLogs      Permission = "logs:view"
)

// RolePermissions 角色权限映射
var RolePermissions = map[Role][]Permission{
    RoleAdmin: {
        PermReadConfig,
        PermWriteConfig,
        PermManageAdapters,
        PermViewMetrics,
        PermViewLogs,
    },
    RoleOperator: {
        PermReadConfig,
        PermManageAdapters,
        PermViewMetrics,
        PermViewLogs,
    },
    RoleViewer: {
        PermViewMetrics,
    },
    RoleAPIClient: {
        PermReadConfig,
        PermViewMetrics,
    },
}

// HasPermission 检查是否有权限
func HasPermission(ctx context.Context, perm Permission) bool {
    roles, ok := RolesFromContext(ctx)
    if !ok {
        return false
    }

    for _, role := range roles {
        if perms, exists := RolePermissions[Role(role)]; exists {
            for _, p := range perms {
                if p == perm {
                    return true
                }
            }
        }
    }
    return false
}

// RequirePermission 权限检查中间件
func RequirePermission(perm Permission) func(http.Handler) http.Handler {
    return func(next http.Handler) http.Handler {
        return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
            if !HasPermission(r.Context(), perm) {
                http.Error(w, "Forbidden", http.StatusForbidden)
                return
            }
            next.ServeHTTP(w, r)
        })
    }
}

// Context helpers
func contextWithUser(ctx context.Context, user string) context.Context {
    return context.WithValue(ctx, "user", user)
}

func contextWithRoles(ctx context.Context, roles []string) context.Context {
    return context.WithValue(ctx, "roles", roles)
}

func RolesFromContext(ctx context.Context) ([]string, bool) {
    roles, ok := ctx.Value("roles").([]string)
    return roles, ok
}
```

#### 8.4.5 配置示例

```yaml
# config/auth.yaml
auth:
  # 启用的认证方式
  enabled:
    - apiKey
    - jwt
    - mtls

  # API Key配置
  apiKey:
    # 从环境变量读取
    keys:
      dev-key-12345: "developer"
      prod-key-67890: "service-account"
    # 也可以从文件读取
    keysFile: "/etc/iot-proxy/api-keys.yaml"

  # JWT配置
  jwt:
    secret: "${JWT_SECRET:change-this-secret-in-production}"
    issuer: "iot-protocol-proxy"
    tokenExpiry: 1h
    refreshExpiry: 168h  # 7天

  # mTLS配置
  mtls:
    enabled: true
    caCert: "/etc/iot-proxy/ca.crt"
    clientCA: "/etc/iot-proxy/client-ca.crt"
    minVersion: "TLS1.2"

  # OAuth2配置
  oauth2:
    enabled: false
    provider: "oidc"
    issuer: "https://auth.example.com"
    clientID: "${OAUTH2_CLIENT_ID}"
    clientSecret: "${OAUTH2_CLIENT_SECRET}"
    scopes:
      - "openid"
      - "profile"
      - "email"

  # RBAC配置
  rbac:
    enabled: true
    defaultRole: "viewer"
    roleMappings:
      admin@company.com: "admin"
      service-account: "api_client"
```

#### 8.4.6 认证流程图

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Auth
    participant Config

    Client->>API: HTTP Request + Credentials
    API->>Auth: Authenticate(credentials)
    Auth->>Config: Load validation rules
    Config-->>Auth: Return rules
    Auth-->>API: Return user + roles
    API->>API: Check permissions
    API-->>Client: Response / 403 Forbidden
```

### 8.5 审计日志

#### 8.5.1 审计事件类型

系统需要记录以下审计事件：

| 事件类型 | 事件子类型 | 描述 | 日志级别 |
|---------|-----------|------|----------|
| 认证事件 | login | 用户登录成功 | INFO |
| 认证事件 | logout | 用户登出 | INFO |
| 认证事件 | login_failed | 登录失败 | WARN |
| 认证事件 | token_expired | 令牌过期 | WARN |
| 配置变更 | config_modified | 配置文件修改 | INFO |
| 配置变更 | config_reloaded | 配置重新加载 | INFO |
| 适配器操作 | adapter_started | 适配器启动 | INFO |
| 适配器操作 | adapter_stopped | 适配器停止 | INFO |
| 适配器操作 | adapter_error | 适配器错误 | ERROR |
| 路由操作 | route_added | 路由规则添加 | INFO |
| 路由操作 | route_removed | 路由规则删除 | INFO |
| 数据操作 | message_routed | 消息路由 | DEBUG |
| 数据操作 | message_dropped | 消息丢弃 | WARN |
| 数据操作 | message_failed | 消息处理失败 | ERROR |
| 管理操作 | user_created | 用户创建 | INFO |
| 管理操作 | user_deleted | 用户删除 | INFO |
| 管理操作 | permission_changed | 权限变更 | WARN |
| 系统事件 | shutdown | 系统关闭 | INFO |
| 系统事件 | startup | 系统启动 | INFO |

#### 8.5.2 审计日志结构

```go
package audit

import (
    "context"
    "time"

    "go.uber.org/zap"
)

// EventType 事件类型
type EventType string

const (
    EventAuthLogin       EventType = "auth.login"
    EventAuthLogout      EventType = "auth.logout"
    EventAuthFailed      EventType = "auth.failed"
    EventConfigModified  EventType = "config.modified"
    EventConfigReloaded  EventType = "config.reloaded"
    EventAdapterStarted  EventType = "adapter.started"
    EventAdapterStopped  EventType = "adapter.stopped"
    EventAdapterError    EventType = "adapter.error"
    EventRouteAdded      EventType = "route.added"
    EventRouteRemoved    EventType = "route.removed"
    EventMessageRouted   EventType = "message.routed"
    EventMessageDropped  EventType = "message.dropped"
    EventMessageFailed   EventType = "message.failed"
    EventSystemStartup   EventType = "system.startup"
    EventSystemShutdown  EventType = "system.shutdown"
)

// AuditEvent 审计事件
type AuditEvent struct {
    // 基础信息
    Timestamp   time.Time              `json:"timestamp"`
    EventType   EventType              `json:"event_type"`
    EventID     string                 `json:"event_id"`
    Severity    string                 `json:"severity"`

    // 用户信息
    UserID      string                 `json:"user_id,omitempty"`
    Username    string                 `json:"username,omitempty"`
    IPAddress   string                 `json:"ip_address,omitempty"`
    UserAgent   string                 `json:"user_agent,omitempty"`

    // 资源信息
    ResourceType string                `json:"resource_type,omitempty"`  // adapter, route, config, etc.
    ResourceID   string                 `json:"resource_id,omitempty"`
    ResourceName string                 `json:"resource_name,omitempty"`

    // 操作信息
    Action      string                 `json:"action"`
    Status      string                 `json:"status"`      // success, failure, partial
    Result      string                 `json:"result,omitempty"`

    // 详细信息
    Details     map[string]interface{} `json:"details,omitempty"`

    // 上下文信息
    RequestID   string                 `json:"request_id,omitempty"`
    TraceID     string                 `json:"trace_id,omitempty"`
    SpanID      string                 `json:"span_id,omitempty"`
}

// Auditor 审计日志记录器
type Auditor struct {
    logger       *zap.Logger
    asyncWriter  *AsyncAuditWriter
    enabled      bool
    minLevel     zapcore.Level
}

// NewAuditor 创建审计日志记录器
func NewAuditor(cfg *AuditConfig) (*Auditor, error) {
    logger, err := zap.NewProduction()
    if err != nil {
        return nil, err
    }

    asyncWriter := NewAsyncAuditWriter(
        cfg.OutputPath,
        cfg.MaxSize,
        cfg.MaxBackups,
        cfg.MaxAge,
        cfg.Compress,
    )

    return &Auditor{
        logger:      logger,
        asyncWriter: asyncWriter,
        enabled:     cfg.Enabled,
        minLevel:    cfg.MinLevel,
    }, nil
}

// Log 记录审计事件
func (a *Auditor) Log(ctx context.Context, event *AuditEvent) error {
    if !a.enabled {
        return nil
    }

    // 生成事件ID
    if event.EventID == "" {
        event.EventID = generateEventID()
    }

    // 设置时间戳
    if event.Timestamp.IsZero() {
        event.Timestamp = time.Now()
    }

    // 从context获取请求信息
    if event.RequestID == "" {
        if reqID := requestIDFromContext(ctx); reqID != "" {
            event.RequestID = reqID
        }
    }

    // 从context获取用户信息
    if event.UserID == "" {
        if userID := userIDFromContext(ctx); userID != "" {
            event.UserID = userID
        }
    }

    // 构建日志字段
    fields := []zap.Field{
        zap.String("event_id", event.EventID),
        zap.String("event_type", string(event.EventType)),
        zap.String("severity", event.Severity),
        zap.String("status", event.Status),
        zap.String("action", event.Action),
        zap.Time("timestamp", event.Timestamp),
    }

    if event.UserID != "" {
        fields = append(fields, zap.String("user_id", event.UserID))
    }
    if event.Username != "" {
        fields = append(fields, zap.String("username", event.Username))
    }
    if event.IPAddress != "" {
        fields = append(fields, zap.String("ip_address", event.IPAddress))
    }
    if event.ResourceType != "" {
        fields = append(fields, zap.String("resource_type", event.ResourceType))
    }
    if event.ResourceID != "" {
        fields = append(fields, zap.String("resource_id", event.ResourceID))
    }
    if event.Result != "" {
        fields = append(fields, zap.String("result", event.Result))
    }
    if event.RequestID != "" {
        fields = append(fields, zap.String("request_id", event.RequestID))
    }

    // 添加详细信息
    for k, v := range event.Details {
        fields = append(fields, zap.Any(k, v))
    }

    // 根据事件类型选择日志级别
    var logger *zap.Logger
    switch event.Severity {
    case "ERROR":
        logger = a.logger.Error
    case "WARN":
        logger = a.logger.Warn
    default:
        logger = a.logger.Info
    }

    // 记录日志
    logger(string(event.EventType), fields...)

    // 异步写入审计文件
    return a.asyncWriter.Write(event)
}

// AuditConfig 审计配置
type AuditConfig struct {
    Enabled    bool   `yaml:"enabled"`
    OutputPath string `yaml:"outputPath"`
    MaxSize    int    `yaml:"maxSize"`      // MB
    MaxBackups int    `yaml:"maxBackups"`
    MaxAge     int    `yaml:"maxAge"`       // days
    Compress   bool   `yaml:"compress"`
    MinLevel   string `yaml:"minLevel"`
}

// AsyncAuditWriter 异步审计日志写入器
type AsyncAuditWriter struct {
    eventChan chan *AuditEvent
    done      chan struct{}
}

// NewAsyncAuditWriter 创建异步写入器
func NewAsyncAuditWriter(path string, maxSize, maxBackups, maxAge int, compress bool) *AsyncAuditWriter {
    w := &AsyncAuditWriter{
        eventChan: make(chan *AuditEvent, 1000),
        done:      make(chan struct{}),
    }
    go w.writeLoop(path, maxSize, maxBackups, maxAge, compress)
    return w
}

// Write 写入事件
func (w *AsyncAuditWriter) Write(event *AuditEvent) error {
    select {
    case w.eventChan <- event:
        return nil
    default:
        return fmt.Errorf("audit log channel full")
    }
}

// writeLoop 写入循环
func (w *AsyncAuditWriter) writeLoop(path string, maxSize, maxBackups, maxAge int, compress bool) {
    lumberjackLogger := &lumberjack.Logger{
        Filename:   path,
        MaxSize:    maxSize,
        MaxBackups: maxBackups,
        MaxAge:     maxAge,
        Compress:   compress,
    }

    encoder := json.NewEncoder(lumberjackLogger)

    for {
        select {
        case event := <-w.eventChan:
            _ = encoder.Encode(event)
        case <-w.done:
            lumberjackLogger.Close()
            return
        }
    }
}

// Close 关闭写入器
func (w *AsyncAuditWriter) Close() {
    close(w.done)
}
```

#### 8.5.3 审计日志查询API

```go
package api

import (
    "encoding/json"
    "net/http"
    "time"
)

// AuditQuery 审计日志查询
type AuditQuery struct {
    StartTime     time.Time `json:"start_time"`
    EndTime       time.Time `json:"end_time"`
    EventType     string    `json:"event_type,omitempty"`
    UserID        string    `json:"user_id,omitempty"`
    ResourceType  string    `json:"resource_type,omitempty"`
    ResourceID    string    `json:"resource_id,omitempty"`
    MinSeverity   string    `json:"min_severity,omitempty"`
    Page          int       `json:"page"`
    PageSize      int       `json:"page_size"`
}

// AuditLogHandler 审计日志处理器
func (h *Handler) AuditLogHandler(w http.ResponseWriter, r *http.Request) {
    var query AuditQuery
    if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest)
        return
    }

    // 检查权限
    if !auth.HasPermission(r.Context(), auth.PermViewLogs) {
        http.Error(w, "Forbidden", http.StatusForbidden)
        return
    }

    // 查询审计日志
    events, total, err := h.auditStore.Query(r.Context(), &query)
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }

    // 返回结果
    response := map[string]interface{}{
        "total":  total,
        "page":   query.Page,
        "events": events,
    }

    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(response)
}
```

#### 8.5.4 审计日志存储

审计日志支持多种存储后端：

| 存储类型 | 适用场景 | 优势 | 劣势 |
|---------|---------|------|------|
| 本地文件 | 单机部署 | 简单、快速 | 不易查询、不持久 |
| Elasticsearch | 生产环境 | 强大的搜索能力 | 资源消耗大 |
| Kafka | 大规模场景 | 高吞吐、可扩展 | 复杂度高 |
| Syslog | 集成SIEM | 与现有系统集成 | 格式转换 |

#### 8.5.5 配置示例

```yaml
# config/audit.yaml
audit:
  enabled: true

  # 输出配置
  outputs:
    - type: file
      path: "/var/log/iot-proxy/audit.log"
      maxSize: 100
      maxBackups: 30
      maxAge: 90
      compress: true

    - type: elasticsearch
      enabled: false
      urls:
        - "http://localhost:9200"
      index: "iot-proxy-audit"
      username: "elastic"
      password: "${ES_PASSWORD}"

    - type: kafka
      enabled: false
      brokers:
        - "localhost:9092"
      topic: "audit-log"
      compression: "gzip"

  # 事件过滤
  filters:
    include:
      - "auth.*"
      - "config.*"
      - "adapter.*"
      - "route.*"
    exclude:
      - "message.routed"  # 排除高频消息路由事件

  # 敏感数据脱敏
  masking:
    enabled: true
    fields:
      - "password"
      - "token"
      - "secret"
      - "apiKey"
    maskWith: "***"
```

#### 8.5.6 审计日志合规性

系统审计日志设计满足以下合规性要求：

| 合规要求 | 实现方式 |
|---------|---------|
| 不可篡改 | 写入后不可修改，追加模式 |
| 完整性 | 包含事件ID、时间戳、用户身份 |
| 可追溯 | 记录完整的操作上下文 |
| 保留期限 | 可配置，默认90天 |
| 访问控制 | 仅管理员可查询审计日志 |
| 独立存储 | 与应用日志分离 |

#### 8.5.7 审计报告

系统提供定期审计报告生成：

```go
package audit

import (
    "time"
)

// ReportGenerator 审计报告生成器
type ReportGenerator struct {
    store AuditStore
}

// DailyReport 生成每日审计报告
func (r *ReportGenerator) DailyReport(date time.Time) (*DailyAuditReport, error) {
    start := date.Truncate(24 * time.Hour)
    end := start.Add(24 * time.Hour)

    query := &AuditQuery{
        StartTime: start,
        EndTime:   end,
    }

    events, _, err := r.store.Query(context.Background(), query)
    if err != nil {
        return nil, err
    }

    report := &DailyAuditReport{
        Date:            date,
        TotalEvents:     len(events),
        EventsByType:    r.groupByType(events),
        EventsByUser:    r.groupByUser(events),
        FailedEvents:    r.filterByStatus(events, "failure"),
        SecurityEvents:  r.filterSecurityEvents(events),
    }

    return report, nil
}

// DailyAuditReport 每日审计报告
type DailyAuditReport struct {
    Date            time.Time              `json:"date"`
    TotalEvents     int                    `json:"total_events"`
    EventsByType    map[string]int         `json:"events_by_type"`
    EventsByUser    map[string]int         `json:"events_by_user"`
    FailedEvents    []*AuditEvent          `json:"failed_events"`
    SecurityEvents  []*AuditEvent          `json:"security_events"`
    TopUsers        []UserActivity         `json:"top_users"`
    Anomalies       []Anomaly              `json:"anomalies"`
}
```

### 8.6 密钥轮换机制

#### 8.6.1 密钥类型与轮换策略

| 密钥类型 | 用途 | 推荐轮换周期 | 轮换方式 |
|---------|------|-------------|---------|
| JWT Secret | JWT令牌签名 | 90天 | 手动/自动 |
| API Key | API认证 | 180天 | 手动 |
| TLS证书 | mTLS认证 | 365天 | 自动（ACME） |
| 数据加密密钥 | Payload加密 | 30天 | 自动 |
| HMAC密钥 | 消息签名 | 90天 | 自动 |
| 数据库密码 | 数据库连接 | 90天 | 手动 |

#### 8.6.2 JWT密钥轮换

```go
package security

import (
    "crypto/rand"
    "encoding/base64"
    "fmt"
    "sync"
    "time"

    "github.com/golang-jwt/jwt/v5"
)

// KeyRotation 密钥轮换管理器
type KeyRotation struct {
    mu              sync.RWMutex
    currentKey      []byte
    currentKeyID    string
    previousKeys    map[string][]byte // keyID => key
    rotationInterval time.Duration
    lastRotation    time.Time
}

// NewKeyRotation 创建密钥轮换管理器
func NewKeyRotation(initialKey []byte, interval time.Duration) *KeyRotation {
    keyID := generateKeyID()

    return &KeyRotation{
        currentKey:       initialKey,
        currentKeyID:     keyID,
        previousKeys:     make(map[string][]byte),
        rotationInterval: interval,
        lastRotation:     time.Now(),
    }
}

// RotateKey 执行密钥轮换
func (kr *KeyRotation) RotateKey() error {
    kr.mu.Lock()
    defer kr.mu.Unlock()

    // 生成新密钥
    newKey, err := generateSecretKey(32)
    if err != nil {
        return fmt.Errorf("failed to generate new key: %w", err)
    }

    // 将当前密钥移到previousKeys
    kr.previousKeys[kr.currentKeyID] = kr.currentKey

    // 更新当前密钥
    kr.currentKey = newKey
    kr.currentKeyID = generateKeyID()
    kr.lastRotation = time.Now()

    // 清理超过7天的旧密钥
    kr.cleanupOldKeys(7 * 24 * time.Hour)

    return nil
}

// GetCurrentKey 获取当前密钥
func (kr *KeyRotation) GetCurrentKey() ([]byte, string) {
    kr.mu.RLock()
    defer kr.mu.RUnlock()
    return kr.currentKey, kr.currentKeyID
}

// ValidateToken 验证令牌（支持旧密钥）
func (kr *KeyRotation) ValidateToken(tokenString string) (*jwt.Token, error) {
    kr.mu.RLock()
    defer kr.mu.RUnlock()

    // 首先尝试当前密钥
    token, err := jwt.Parse(tokenString, func(token *jwt.Token) (interface{}, error) {
        return kr.currentKey, nil
    })

    if err == nil && token.Valid {
        return token, nil
    }

    // 尝试使用旧密钥验证（用于令牌过渡期）
    for keyID, key := range kr.previousKeys {
        token, err := jwt.Parse(tokenString, func(token *jwt.Token) (interface{}, error) {
            return key, nil
        })
        if err == nil && token.Valid {
            return token, nil
        }
    }

    return nil, fmt.Errorf("invalid token")
}

// cleanupOldKeys 清理旧密钥
func (kr *KeyRotation) cleanupOldKeys(maxAge time.Duration) {
    // 简化实现：保留最近N个密钥
    // 实际应根据密钥创建时间判断
    if len(kr.previousKeys) > 5 {
        // 删除最老的密钥
        var oldestKeyID string
        for keyID := range kr.previousKeys {
            oldestKeyID = keyID
            break
        }
        delete(kr.previousKeys, oldestKeyID)
    }
}

// StartAutoRotation 启动自动轮换
func (kr *KeyRotation) StartAutoRotation() {
    ticker := time.NewTicker(kr.rotationInterval)
    go func() {
        for range ticker.C {
            if err := kr.RotateKey(); err != nil {
                // 记录错误但继续运行
                fmt.Printf("Key rotation failed: %v\n", err)
            }
        }
    }()
}

// generateKeyID 生成密钥ID
func generateKeyID() string {
    b := make([]byte, 8)
    rand.Read(b)
    return base64.URLEncoding.EncodeToString(b, 8)
}

// generateSecretKey 生成随机密钥
func generateSecretKey(size int) ([]byte, error) {
    key := make([]byte, size)
    if _, err := rand.Read(key); err != nil {
        return nil, err
    }
    return key, nil
}
```

#### 8.6.3 TLS证书自动轮换

```go
package security

import (
    "crypto/tls"
    "crypto/x509"
    "fmt"
    "os"
    "os/signal"
    "syscall"
    "time"

    "golang.org/x/crypto/acme"
    "golang.org/x/crypto/acme/autocert"
)

// CertRotation 证书轮换管理器
type CertRotation struct {
    manager *autocert.Manager
    cacheDir string
    domains  []string
}

// NewCertRotation 创建证书轮换管理器
func NewCertRotation(cacheDir string, domains []string, email string) *CertRotation {
    manager := &autocert.Manager{
        Prompt:     autocert.AcceptTOS,
        Cache:      autocert.DirCache(cacheDir),
        HostPolicy: autocert.HostWhitelist(domains...),
        Email:      email,
    }

    return &CertRotation{
        manager:  manager,
        cacheDir: cacheDir,
        domains:  domains,
    }
}

// GetTLSConfig 获取TLS配置
func (cr *CertRotation) GetTLSConfig() *tls.Config {
    return &tls.Config{
        GetCertificate: cr.manager.GetCertificate,
        MinVersion:     tls.VersionTLS12,
        ServerName:     cr.domains[0], // SNI
    }
}

// StartAutoRotation 启动自动续期
func (cr *CertRotation) StartAutoRotation() {
    // autocert会在证书到期前30天自动续期
    // 这里只需要监听系统信号，优雅关闭时保存缓存
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    go func() {
        <-sigChan
        cr.manager.Stop()
        os.Exit(0)
    }()
}

// ManualRotation 手动触发证书续期
func (cr *CertRotation) ManualRotation() error {
    for _, domain := range cr.domains {
        cert, err := cr.manager.GetCertificate(new(tls.ClientHelloInfo{
            ServerName: domain,
        }))
        if err != nil {
            return fmt.Errorf("failed to get certificate for %s: %w", domain, err)
        }

        x509Cert, err := x509.ParseCertificate(cert.Certificate[0])
        if err != nil {
            return fmt.Errorf("failed to parse certificate: %w", err)
        }

        fmt.Printf("Certificate for %s expires on: %s\n",
            domain, x509Cert.NotAfter.Format(time.RFC3339))
    }

    return nil
}

// CheckExpiry 检查证书过期时间
func (cr *CertRotation) CheckExpiry() (map[string]time.Time, error) {
    result := make(map[string]time.Time)

    for _, domain := range cr.domains {
        cert, err := cr.manager.GetCertificate(new(tls.ClientHelloInfo{
            ServerName: domain,
        }))
        if err != nil {
            return nil, fmt.Errorf("failed to get certificate for %s: %w", domain, err)
        }

        x509Cert, err := x509.ParseCertificate(cert.Certificate[0])
        if err != nil {
            return nil, fmt.Errorf("failed to parse certificate: %w", err)
        }

        result[domain] = x509Cert.NotAfter
    }

    return result, nil
}
```

#### 8.6.4 API密钥轮换

```go
package security

import (
    "crypto/rand"
    "encoding/base64"
    "fmt"
    "sync"
    "time"
)

// APIKeyRotation API密钥轮换管理
type APIKeyRotation struct {
    mu           sync.RWMutex
    keys         map[string]*APIKeyInfo // key => info
    rotationMap  map[string]string      // oldKey => newKey
    gracePeriod  time.Duration
}

// APIKeyInfo API密钥信息
type APIKeyInfo struct {
    Key        string
    UserID      string
    CreatedAt   time.Time
    ExpiresAt   time.Time
    Status      string // active, deprecated, revoked
    RotatedTo   string // 新密钥（轮换后）
}

// NewAPIKeyRotation 创建API密钥轮换管理器
func NewAPIKeyRotation(gracePeriod time.Duration) *APIKeyRotation {
    return &APIKeyRotation{
        keys:        make(map[string]*APIKeyInfo),
        rotationMap: make(map[string]string),
        gracePeriod: gracePeriod,
    }
}

// GenerateKey 生成新的API密钥
func (ar *APIKeyRotation) GenerateKey(userID string) (string, error) {
    keyBytes := make([]byte, 32)
    if _, err := rand.Read(keyBytes); err != nil {
        return "", err
    }
    key := base64.URLEncoding.EncodeToString(keyBytes)

    ar.mu.Lock()
    ar.keys[key] = &APIKeyInfo{
        Key:       key,
        UserID:    userID,
        CreatedAt: time.Now(),
        ExpiresAt: time.Now().Add(180 * 24 * time.Hour), // 180天
        Status:    "active",
    }
    ar.mu.Unlock()

    return key, nil
}

// RotateKey 轮换API密钥
func (ar *APIKeyRotation) RotateKey(oldKey string) (string, error) {
    ar.mu.Lock()
    defer ar.mu.Unlock()

    keyInfo, exists := ar.keys[oldKey]
    if !exists {
        return "", fmt.Errorf("key not found")
    }

    // 生成新密钥
    newKey, err := ar.GenerateKey(keyInfo.UserID)
    if err != nil {
        return "", err
    }

    // 标记旧密钥为deprecated
    keyInfo.Status = "deprecated"
    keyInfo.RotatedTo = newKey

    // 记录轮换映射
    ar.rotationMap[oldKey] = newKey

    // 设置宽限期后撤销旧密钥
    time.AfterFunc(ar.gracePeriod, func() {
        ar.mu.Lock()
        if info, ok := ar.keys[oldKey]; ok {
            info.Status = "revoked"
        }
        delete(ar.rotationMap, oldKey)
        ar.mu.Unlock()
    })

    return newKey, nil
}

// ValidateKey 验证密钥（支持轮换期内的旧密钥）
func (ar *APIKeyRotation) ValidateKey(key string) (string, bool) {
    ar.mu.RLock()
    defer ar.mu.RUnlock()

    info, exists := ar.keys[key]
    if !exists {
        return "", false
    }

    // 检查密钥状态
    if info.Status == "active" {
        return info.UserID, true
    }

    // 在宽限期内，deprecated密钥仍可使用
    if info.Status == "deprecated" {
        return info.UserID, true
    }

    return "", false
}

// GetRotationStatus 获取轮换状态
func (ar *APIKeyRotation) GetRotationStatus() map[string]interface{} {
    ar.mu.RLock()
    defer ar.mu.RUnlock()

    activeCount := 0
    deprecatedCount := 0
    revokedCount := 0

    for _, info := range ar.keys {
        switch info.Status {
        case "active":
            activeCount++
        case "deprecated":
            deprecatedCount++
        case "revoked":
            revokedCount++
        }
    }

    return map[string]interface{}{
        "active":      activeCount,
        "deprecated":  deprecatedCount,
        "revoked":     revokedCount,
        "total":       len(ar.keys),
        "in_rotation": len(ar.rotationMap),
    }
}
```

#### 8.6.5 配置示例

```yaml
# config/security.yaml
security:
  # 密钥轮换配置
  keyRotation:
    enabled: true

    # JWT密钥轮换
    jwt:
      enabled: true
      interval: 2160h  # 90天
      secret: "${JWT_SECRET}"
      keyStore: "/etc/iot-proxy/keys/jwt"

    # TLS证书轮换
    tls:
      enabled: false
      acme:
        enabled: false
        cacheDir: "/etc/iot-proxy/certs"
        email: "admin@example.com"
        domains:
          - "iot-proxy.example.com"

    # API密钥轮换
    apiKey:
      enabled: true
      maxAge: 4320h  # 180天
      rotationNotification: 7d  # 提前7天通知
      gracePeriod: 24h  # 宽限期24小时

    # 数据加密密钥轮换
    encryption:
      enabled: true
      interval: 720h  # 30天
      keyStore: "/etc/iot-proxy/keys/encryption"
      keySize: 32

  # 密钥存储
  keyStore:
    type: "file"  # file, vault, kms
    path: "/etc/iot-proxy/keys"
    encryptionEnabled: true

  # 轮换通知
  notifications:
    enabled: true
    channels:
      - type: "email"
        recipients: ["security@example.com"]
      - type: "webhook"
        url: "${WEBHOOK_URL}"
    beforeExpiry: 7d  # 过期前7天提醒
```

#### 8.6.6 密钥轮换监控

```go
package monitoring

import (
    "time"

    "github.com/prometheus/client_golang/prometheus"
)

// KeyRotationMetrics 密钥轮换指标
type KeyRotationMetrics struct {
    rotationsTotal    *prometheus.CounterVec
    rotationFailures  *prometheus.CounterVec
    daysUntilExpiry   *prometheus.GaugeVec
    keysActive        *prometheus.GaugeVec
    keysDeprecated    *prometheus.GaugeVec
}

// NewKeyRotationMetrics 创建密钥轮换指标
func NewKeyRotationMetrics() *KeyRotationMetrics {
    return &KeyRotationMetrics{
        rotationsTotal: promauto.NewCounterVec(
            prometheus.CounterOpts{
                Name: "iotproxy_key_rotations_total",
                Help: "Total number of key rotations",
            },
            []string{"key_type"},
        ),
        rotationFailures: promauto.NewCounterVec(
            prometheus.CounterOpts{
                Name: "iotproxy_key_rotation_failures_total",
                Help: "Total number of key rotation failures",
            },
            []string{"key_type"},
        ),
        daysUntilExpiry: promauto.NewGaugeVec(
            prometheus.GaugeOpts{
                Name: "iotproxy_key_days_until_expiry",
                Help: "Days until key expires",
            },
            []string{"key_type", "key_id"},
        ),
        keysActive: promauto.NewGaugeVec(
            prometheus.GaugeOpts{
                Name: "iotproxy_keys_active",
                Help: "Number of active keys",
            },
            []string{"key_type"},
        ),
        keysDeprecated: promauto.NewGaugeVec(
            prometheus.GaugeOpts{
                Name: "iotproxy_keys_deprecated",
                Help: "Number of deprecated keys",
            },
            []string{"key_type"},
        ),
    }
}

// RecordRotation 记录轮换事件
func (m *KeyRotationMetrics) RecordRotation(keyType string, success bool) {
    if success {
        m.rotationsTotal.WithLabelValues(keyType).Inc()
    } else {
        m.rotationFailures.WithLabelValues(keyType).Inc()
    }
}

// UpdateExpiry 更新过期时间指标
func (m *KeyRotationMetrics) UpdateExpiry(keyType, keyID string, expiry time.Time) {
    days := time.Until(expiry).Hours() / 24
    m.daysUntilExpiry.WithLabelValues(keyType, keyID).Set(days)
}
```

#### 8.6.7 密钥轮换流程图

```mermaid
sequenceDiagram
    participant Scheduler
    participant RotationMgr
    participant KeyStore
    participant Notification
    participant Monitoring

    Scheduler->>RotationMgr: 触发密钥轮换
    RotationMgr->>KeyStore: 生成新密钥
    KeyStore-->>RotationMgr: 返回新密钥
    RotationMgr->>KeyStore: 保存新密钥（标记为active）
    RotationMgr->>KeyStore: 更新旧密钥（标记为deprecated）
    RotationMgr->>Monitoring: 记录轮换指标
    RotationMgr->>Notification: 发送轮换通知
    Note over RotationMgr,KeyStore: 宽限期内新旧密钥并存
    RotationMgr->>KeyStore: 宽限期后撤销旧密钥
```

---

## 10. 非功能需求

### 9.1 性能指标

| 指标 | 目标值 | 测量方法 |
|------|--------|----------|
| 消息吞吐量 | ≥50,000 TPS | 单机压测 |
| 端到端延迟 | <100ms (P95) | 链路打点 |
| 连接数 | ≥10,000 | 单机并发连接 |
| 内存占用 | <512MB | 运行时监控 |
| CPU占用 | <80% | 运行时监控 |

### 9.2 可用性指标

| 指标 | 目标值 | 说明 |
|------|--------|------|
| 服务可用性 | 99.9% | 年度停机时间<9小时 |
| 启动时间 | <10s | 快速启动 |
| 故障恢复 | 自动 | 自动重连 |

### 9.3 可扩展性

| 维度 | 扩展方式 |
|------|----------|
| 协议适配器 | 插件化添加 |
| 云平台适配器 | 实现接口即可 |
| 数据转换规则 | 配置文件定义 |
| 水平扩展 | 无状态设计，多实例部署 |

---

## 11. 部署架构

### 10.1 单机部署

```bash
# 直接运行Go二进制文件
./iot-proxy --config=/path/to/config.yaml

# 后台运行
nohup ./iot-proxy --config=/path/to/config.yaml > iot-proxy.log 2>&1 &

# Docker容器运行
docker run -d \
  -v /path/to/config.yaml:/app/config.yaml \
  -p 8080:8080 \
  iot-proxy:latest
```

### 10.2 Kubernetes部署

```yaml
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
        image: iot-proxy:latest
        ports:
        - containerPort: 8080
        volumeMounts:
        - name: config
          mountPath: /app/config.yaml
          subPath: config.yaml
        env:
        - name: AES_KEY
          valueFrom:
            secretKeyRef:
              name: crypto-secrets
              key: aes-key
        - name: AES_IV
          valueFrom:
            secretKeyRef:
              name: crypto-secrets
              key: aes-iv
        resources:
          requests:
            memory: "256Mi"
            cpu: "250m"
          limits:
            memory: "512Mi"
            cpu: "500m"
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
      volumes:
      - name: config
        configMap:
          name: iot-proxy-config

---
apiVersion: v1
kind: Service
metadata:
  name: iot-proxy-service
spec:
  selector:
    app: iot-proxy
  ports:
  - port: 80
    targetPort: 8080
  type: LoadBalancer

---
apiVersion: v1
kind: ConfigMap
metadata:
  name: iot-proxy-config
data:
  config.yaml: |
    version: "1.0"
    global:
      workerThreads: 16
    inputs:
      - id: "mqtt-input"
        type: "MQTT_CLIENT"
        config:
          broker: "tcp://emqx:1883"
          topics:
            - "sensor/+/data"
    outputs:
      - id: "aliyun-output"
        type: "ALIYUN_IOT"
        config:
          region: "cn-shanghai"
          productKey: "${PRODUCT_KEY}"
    flows:
      - from: "mqtt-input"
        to: "aliyun-output"
        transform:
          - extract:
              source: "$.payload"
              target: "data"

---
apiVersion: v1
kind: Secret
metadata:
  name: crypto-secrets
type: Opaque
data:
  aes-key: <base64-encoded-key>
  aes-iv: <base64-encoded-iv>
```

### 10.3 配置管理（Go实现）

由于采用零依赖设计，配置管理完全基于YAML文件：

**配置文件加载流程：**

1. **启动时加载**：从 `config/iot-proxy.yaml` 加载配置
2. **环境变量替换**：支持 `${VAR_NAME}` 和 `${VAR_NAME:default}` 语法
3. **文件监听**：使用 fsnotify 监听配置文件变更，自动热重载

```yaml
# 配置文件路径
paths:
  main: "config/iot-proxy.yaml"
  plugins: "config/plugins.yaml"

# 环境变量替换示例
# 示例：在配置中使用 ${MQTT_BROKER:tcp://localhost:1883}
sources:
  - id: mqtt-input
    type: MQTT_CLIENT
    config:
      broker: "${MQTT_BROKER:tcp://localhost:1883}"
      clientId: "${CLIENT_ID:iot-proxy}"
      username: "${MQTT_USERNAME}"
      password: "${MQTT_PASSWORD}"
```

---

## 12. 监控和健康检查API

> **V3.3更新说明：** V3.3采用零依赖设计，不提供配置管理的写API。本章节只提供只读监控和健康检查API，用于运维和可观测性。

### 12.1 设计原则

**只读原则：** 所有API均为只读操作，不提供配置修改接口
- 配置修改通过编辑YAML文件实现
- 配置热重载通过文件系统监听自动完成
- API仅用于监控、健康检查和指标查询

### 12.2 API概览

| 资源 | GET | 描述 |
|------|-----|------|
| `/health` | ✅ | 应用健康检查 |
| `/health/live` | ✅ | 存活检查（Kubernetes liveness probe） |
| `/health/ready` | ✅ | 就绪检查（Kubernetes readiness probe） |
| `/metrics` | ✅ | Prometheus指标 |
| `/api/status` | ✅ | 运行状态概览 |
| `/api/adapters` | ✅ | 所有适配器状态 |
| `/api/adapters/{type}/{id}` | ✅ | 指定适配器详情 |
| `/api/routes` | ✅ | 路由规则列表 |
| `/api/config` | ✅ | 当前配置快照（只读） |
| `/api/info` | ✅ | 应用信息（版本、构建时间等） |

### 12.2.1 API版本管理

系统采用语义化版本控制（SemVer），所有API响应头包含版本信息：

#### 版本格式

```
API版本格式: v{major}.{minor}
- major: 主版本号，不兼容的API修改
- minor: 次版本号，向下兼容的功能性新增
```

#### 版本策略

| 版本 | 状态 | 说明 | 弃用时间 |
|------|------|------|---------|
| v1.0 | 当前 | 稳定版本 | - |
| v1.1 | Beta | 新功能测试中 | - |
| v2.0 | Alpha | 下一代API | - |

#### 版本检测

```http
GET /api/info
```

**响应头：**
```
X-API-Version: v1.0
X-API-Stable: true
X-API-Latest: v1.0
X-API-Deprecated: false
```

#### 版本迁移指南

当API升级时，系统提供迁移支持：

```go
package api

import (
    "fmt"
    "net/http"
    "strconv"
)

// VersionMiddleware API版本中间件
type VersionMiddleware struct {
    currentVersion string
    deprecatedVersions map[string]string // version => sunset date
}

// NewVersionMiddleware 创建版本中间件
func NewVersionMiddleware(current string) *VersionMiddleware {
    return &VersionMiddleware{
        currentVersion: current,
        deprecatedVersions: map[string]string{
            "v0.9": "2025-03-01",
        },
    }
}

// Middleware 版本检测中间件
func (vm *VersionMiddleware) Middleware(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        // 添加版本响应头
        w.Header().Set("X-API-Version", vm.currentVersion)
        w.Header().Set("X-API-Stable", "true")
        w.Header().Set("X-API-Latest", vm.currentVersion)

        // 检查客户端请求的版本
        requestedVersion := r.Header.Get("X-API-Version")
        if requestedVersion != "" && requestedVersion != vm.currentVersion {
            // 检查是否为已弃用版本
            if sunsetDate, deprecated := vm.deprecatedVersions[requestedVersion]; deprecated {
                w.Header().Set("X-API-Deprecated", "true")
                w.Header().Set("X-API-Sunset-Date", sunsetDate)
                w.Header().Set("Deprecation", `version="${requestedVersion}"`)
            }

            // 版本不兼容警告
            if !vm.isCompatible(requestedVersion) {
                http.Error(w, fmt.Sprintf("API version %s is not supported", requestedVersion), http.StatusBadRequest)
                return
            }
        }

        next.ServeHTTP(w, r)
    })
}

// isCompatible 检查版本兼容性
func (vm *VersionMiddleware) isCompatible(version string) bool {
    // v1.x 系列互相兼容
    return version == "v1.0" || version == "v1.1"
}

// VersionHandler API版本信息处理器
func (vm *VersionMiddleware) VersionHandler(w http.ResponseWriter, r *http.Request) {
    response := map[string]interface{}{
        "current": vm.currentVersion,
        "stable":  true,
        "latest":  vm.currentVersion,
        "supported": []string{"v1.0", "v1.1"},
        "deprecated": vm.deprecatedVersions,
    }

    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(response)
}
```

#### 版本化路由

```go
package api

import (
    "net/http"
)

// Router API路由器
type Router struct {
    v1 *V1Handler
    v2 *V2Handler
}

// NewRouter 创建路由器
func NewRouter(v1 *V1Handler, v2 *V2Handler) *Router {
    return &Router{v1: v1, v2: v2}
}

// RegisterRoutes 注册路由
func (r *Router) RegisterRoutes(mux *http.ServeMux) {
    // v1 API
    mux.HandleFunc("/api/v1/status", r.v1.StatusHandler)
    mux.HandleFunc("/api/v1/adapters", r.v1.AdaptersHandler)
    mux.HandleFunc("/api/v1/routes", r.v1.RoutesHandler)

    // v2 API (向后兼容v1)
    mux.HandleFunc("/api/v2/status", r.v2.StatusHandler)
    mux.HandleFunc("/api/v2/adapters", r.v2.AdaptersHandler)
    mux.HandleFunc("/api/v2/routes", r.v2.RoutesHandler)

    // 默认版本（当前稳定版本）
    mux.HandleFunc("/api/status", r.v1.StatusHandler)
    mux.HandleFunc("/api/adapters", r.v1.AdaptersHandler)
    mux.HandleFunc("/api/routes", r.v1.RoutesHandler)
}
```

#### 客户端版本适配

```go
package client

import (
    "encoding/json"
    "net/http"
)

// VersionedClient 版本化API客户端
type VersionedClient struct {
    baseURL    string
    httpClient *http.Client
    version    string
}

// NewVersionedClient 创建版本化客户端
func NewVersionedClient(baseURL, version string) *VersionedClient {
    return &VersionedClient{
        baseURL:    baseURL,
        httpClient: &http.Client{},
        version:    version,
    }
}

// DoRequest 执行版本化请求
func (c *VersionedClient) DoRequest(path string) (*http.Response, error) {
    url := c.baseURL + "/api/" + c.version + path

    req, err := http.NewRequest("GET", url, nil)
    if err != nil {
        return nil, err
    }

    // 添加版本头
    req.Header.Set("X-API-Version", c.version)
    req.Header.Set("Accept", "application/json")

    return c.httpClient.Do(req)
}

// DetectVersion 自动检测服务器API版本
func (c *VersionedClient) DetectVersion() (string, error) {
    resp, err := c.httpClient.Get(c.baseURL + "/api/info")
    if err != nil {
        return "", err
    }
    defer resp.Close()

    var info map[string]interface{}
    if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
        return "", err
    }

    return info["latest"].(string), nil
}
```

#### 配置示例

```yaml
# config/api.yaml
api:
  # 版本配置
  versioning:
    enabled: true
    current: "v1.0"
    stable: "v1.0"
    deprecated:
      v0.9:
        sunsetDate: "2025-03-01"
        warning: "API v0.9 will be deprecated on 2025-03-01, please migrate to v1.0"

  # 版本路由
  routes:
    v1:
      enabled: true
      pathPrefix: "/api/v1"
    v2:
      enabled: false  # 实验性功能
      pathPrefix: "/api/v2"

  # 默认版本
  defaultVersion: "v1"

  # 兼容性
  compatibility:
    allowDeprecated: true
    maxVersionDiff: 1  # 允许的最大版本差
```

#### API变更日志

| 版本 | 日期 | 变更类型 | 说明 |
|------|------|---------|------|
| v1.1 | TBD | New | 添加审计日志查询API |
| v1.1 | TBD | Enhanced | 适配器状态添加更多字段 |
| v1.0 | 2025-01-15 | Initial | 初始稳定版本 |
| v0.9 | 2024-12-01 | Beta | 测试版本 |

### 12.3 健康检查API

#### 12.3.1 总体健康检查

```http
GET /health
```

**响应：**
```json
{
  "status": "healthy",
  "timestamp": "2025-01-15T10:30:00Z",
  "components": {
    "configLoader": {
      "status": "healthy",
      "details": {
        "configFile": "config/iot-proxy.yaml",
        "lastReloadTime": "2025-01-15T10:30:00Z"
      }
    },
    "pluginManager": {
      "status": "healthy",
      "details": {
        "loadedPlugins": 3,
        "activePlugins": 3
      }
    },
    "routeManager": {
      "status": "healthy",
      "details": {
        "activeRoutes": 5,
        "totalRoutes": 5
      }
    },
    "diskSpace": {
      "status": "healthy",
      "details": {
        "total": "500GB",
        "free": "350GB",
        "usagePercent": 30
      }
    }
  }
}
```

#### 12.3.2 存活检查（Liveness Probe）

用于Kubernetes liveness probe，检测应用是否存活。

```http
GET /health/live
```

**响应：**
```json
{
  "status": "healthy"
}
```

**失败场景：**
- 应用主goroutine崩溃
- 严重错误导致应用无法恢复
- 返回`DOWN`时K8s会重启Pod

#### 12.3.3 就绪检查（Readiness Probe）

用于Kubernetes readiness probe，检测应用是否准备好接收流量。

```http
GET /health/ready
```

**响应：**
```json
{
  "status": "healthy",
  "components": {
    "config": {
      "status": "healthy"
    },
    "adapters": {
      "status": "healthy",
      "details": {
        "readySources": 3,
        "readySinks": 2
      }
    }
  }
}
```

**失败场景：**
- 配置文件加载失败
- 关键适配器未就绪
- 返回`unhealthy`时K8s会停止发送流量

### 12.4 运行状态API

#### 12.4.1 状态概览

```http
GET /api/status
```

**响应：**
```json
{
  "application": {
    "name": "iot-protocol-proxy",
    "version": "3.3.0",
    "buildTime": "2025-01-15T08:00:00Z",
    "startTime": "2025-01-15T10:00:00Z",
    "uptime": "2h30m15s"
  },
  "runtime": {
    "go": {
      "version": "go1.22.0",
      "os": "linux",
      "arch": "amd64",
      "numGoroutine": 25,
      "numCPU": 8,
      "memStats": {
        "alloc": "256MB",
        "totalAlloc": "5GB",
        "sys": "512MB",
        "heapAlloc": "128MB",
        "heapSys": "256MB",
        "heapInuse": "120MB",
        "heapReleased": "8MB",
        "heapObjects": 1500000,
        "stackInuse": "8MB",
        "mspanInuse": "16MB",
        "mcacheInuse": "32KB"
      }
    },
    "gcStats": {
      "numGC": 145,
      "pauseTotalNs": 850000000,
      "pauseLastNs": 5000000
    }
  },
  "summary": {
    "sources": {
      "total": 5,
      "enabled": 5,
      "running": 5,
      "stopped": 0,
      "error": 0
    },
    "sinks": {
      "total": 3,
      "enabled": 3,
      "connected": 3,
      "disconnected": 0,
      "error": 0
    },
    "routes": {
      "total": 5,
      "active": 5,
      "paused": 0
    }
  },
  "stats": {
    "messagesReceived": 152340,
    "messagesSent": 152330,
    "messagesFailed": 10,
    "errorRate": 0.0066
  }
}
```

#### 12.4.2 适配器状态列表

```http
GET /api/adapters
```

**响应：**
```json
{
  "sources": [
    {
      "id": "mqtt-input-1",
      "name": "MQTT传感器数据输入",
      "type": "MQTT_CLIENT",
      "status": "RUNNING",
      "enabled": true,
      "health": "UP",
      "stats": {
        "messagesReceived": 50000,
        "messagesPerSecond": 125,
        "lastReceiveTime": "2025-01-15T12:30:00Z"
      }
    },
    {
      "id": "kafka-input",
      "name": "Kafka消息队列输入",
      "type": "KAFKA",
      "status": "RUNNING",
      "enabled": true,
      "health": "UP",
      "stats": {
        "messagesReceived": 102340,
        "messagesPerSecond": 256,
        "lastReceiveTime": "2025-01-15T12:30:01Z"
      }
    }
  ],
  "sinks": [
    {
      "id": "aliyun-output-1",
      "name": "阿里云IoT平台输出",
      "type": "ALIYUN_IOT",
      "status": "CONNECTED",
      "enabled": true,
      "health": "UP",
      "stats": {
        "messagesSent": 80000,
        "messagesPerSecond": 200,
        "lastSendTime": "2025-01-15T12:30:00Z"
      }
    },
    {
      "id": "frontend-sse",
      "name": "前端SSE推送",
      "type": "SSE_SINK",
      "status": "CONNECTED",
      "enabled": true,
      "health": "UP",
      "stats": {
        "activeConnections": 15,
        "messagesSent": 72330,
        "messagesPerSecond": 180
      }
    }
  ]
}
```

#### 12.4.3 指定适配器详情

```http
GET /api/adapters/source/mqtt-input-1
```

**响应：**
```json
{
  "id": "mqtt-input-1",
  "name": "MQTT传感器数据输入",
  "type": "MQTT_CLIENT",
  "status": "RUNNING",
  "enabled": true,
  "health": "UP",
  "config": {
    "broker": "tcp://broker.emqx.io:1883",
    "clientId": "proxy-client-1",
    "topics": ["sensor/+/data"],
    "qos": 1
  },
  "metrics": {
    "connectionStatus": "CONNECTED",
    "connectionTime": "2025-01-15T10:00:00Z",
    "messagesReceived": 50000,
    "messagesPerSecond": 125,
    "avgLatencyMs": 15,
    "errorCount": 2,
    "lastError": "Connection lost, reconnected at 10:05:00"
  }
}
```

### 12.5 Prometheus监控指标

#### 12.5.1 指标概览

```http
GET /metrics
```

**响应（PROMETHEUS TEXT格式）：**
```
# HELP go_memstats_heap_inuse_bytes Go堆内存使用量
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 67108864

# HELP go_goroutines 当前Goroutine数量
# TYPE go_goroutines gauge
go_goroutines 25

# HELP iotproxy_messages_total IoT消息总数
# TYPE iotproxy_messages_total counter
iotproxy_messages_total{direction="received",protocol="mqtt"} 50000.0
iotproxy_messages_total{direction="sent",protocol="aliyun_iot"} 80000.0

# HELP iotproxy_messages_per_second IoT消息每秒速率
# TYPE iotproxy_messages_per_second gauge
iotproxy_messages_per_second{direction="received"} 381.0
iotproxy_messages_per_second{direction="sent"} 380.0

# HELP iotproxy_adapter_status 适配器状态
# TYPE iotproxy_adapter_status gauge
iotproxy_adapter_status{adapter_id="mqtt-input-1",type="source"} 1.0
iotproxy_adapter_status{adapter_id="aliyun-output-1",type="sink"} 1.0

# HELP iot_message_processing_seconds 消息处理耗时
# TYPE iot_message_processing_seconds summary
iot_message_processing_seconds{quantile="0.5"} 0.015
iot_message_processing_seconds{quantile="0.95"} 0.089
iot_message_processing_seconds{quantile="0.99"} 0.156

# HELP iot_errors_total 错误总数
# TYPE iot_errors_total counter
iot_errors_total{adapter_id="mqtt-input-1",error_type="connection"} 2.0
iot_errors_total{adapter_id="aliyun-output-1",error_type="timeout"} 5.0
```

#### 12.5.2 指定指标查询

注意：Prometheus指标端点直接返回文本格式，不支持单独查询某个指标。如需查询特定指标，使用PromQL表达式。

在Prometheus中查询指定指标：
```
iotproxy_messages_total{direction="received"}
```

或在Prometheus UI查询：
```http
GET /api/v1/query?query=iotproxy_messages_total
```

### 12.6 路由规则查询

#### 12.6.1 路由列表

```http
GET /api/routes
```

**响应：**
```json
{
  "routes": [
    {
      "id": "sensor-to-aliyun",
      "name": "传感器数据到阿里云",
      "enabled": true,
      "status": "ACTIVE",
      "source": "mqtt-input-1",
      "sink": "aliyun-output-1",
      "stats": {
        "messagesProcessed": 80000,
        "messagesPerSecond": 200,
        "errorCount": 5,
        "avgLatencyMs": 25
      }
    }
  ]
}
```

### 12.7 配置快照查询

#### 12.7.1 当前配置快照（只读）

```http
GET /api/config
```

**响应：**
```json
{
  "version": "3.3",
  "configFile": "config/iot-proxy.yaml",
  "lastReloadTime": "2025-01-15T10:30:00Z",
  "config": {
    "server": {
      "host": "0.0.0.0",
      "port": 8080
    },
    "sources": [
      {
        "id": "mqtt-input-1",
        "type": "MQTT_CLIENT",
        "enabled": true
      }
    ],
    "sinks": [
      {
        "id": "aliyun-output-1",
        "type": "ALIYUN_IOT",
        "enabled": true
      }
    ],
    "routes": [
      {
        "id": "sensor-to-aliyun",
        "source": "mqtt-input-1",
        "sink": "aliyun-output-1",
        "enabled": true
      }
    ]
  }
}
```

### 12.8 API响应格式规范

#### 12.8.1 成功响应

```json
{
  "code": 200,
  "message": "Success",
  "data": {
    // 实际数据
  },
  "timestamp": "2025-01-15T12:30:00Z"
}
```

#### 12.8.2 错误响应

```json
{
  "code": 400,
  "message": "Invalid request parameter",
  "error": {
    "type": "INVALID_PARAMETER",
    "details": "Adapter type 'INVALID' is not supported"
  },
  "timestamp": "2025-01-15T12:30:00Z",
  "path": "/api/adapters/INVALID/xxx"
}
```

#### 12.8.3 HTTP状态码规范

| 状态码 | 使用场景 |
|--------|----------|
| 200 | 成功 |
| 301 | 永久重定向（HTTPS升级） |
| 304 | 资源未修改（缓存） |
| 400 | 请求参数错误 |
| 401 | 认证失败 |
| 403 | 权限不足 |
| 404 | 资源不存在 |
| 409 | 配置冲突 |
| 500 | 服务器内部错误 |
| 503 | 服务不可用（过载或维护中） |
| 504 | 网关超时 |

---

## 13. 附录

| 方面 | V2.0 (完整平台) | V3.0 (中间件) |
|------|----------------|---------------|
| 定位 | 完整IoT平台 | 协议转换中间件 |
| 核心功能 | 设备管理、规则引擎、存储 | 协议转换、数据转发 |
| 依赖组件 | EMQX、MySQL、TDengine、Redis | 无依赖 |
| 部署复杂度 | 高（多服务集群） | 低（单一服务） |
| 通用性 | 绑定特定平台 | 适配任意平台 |
| 可扩展性 | 垂直扩展为主 | 水平扩展 |

### A. 与V2.0版本对比

| 术语 | 定义 |
|------|------|
| 协议适配器 | 将特定协议消息解析为统一格式的组件 |
| 云平台适配器 | 将统一格式消息转换为目标云平台协议的组件 |
| 数据转换 | 字段映射、类型转换、格式转换等数据处理 |
| 加密引擎 | 提供加解密、签名验证功能的组件 |
| 路由 | 将消息从输入端点路由到输出端点的规则 |
| 流 | 定义消息从输入到输出的完整处理链路 |

---

## 14. 核心数据模型定义

### 14.1 概述

IoT协议代理系统的核心数据模型定义了系统中消息的流转格式、配置结构和内部状态。所有数据模型遵循以下设计原则：

- **不可变性（Immutability）**：消息对象一旦创建不应被修改，确保线程安全
- **序列化友好**：所有核心模型支持JSON序列化，便于监控和调试
- **类型安全**：使用强类型定义，避免运行时类型错误
- **扩展性**：通过预留扩展字段支持未来需求

### 14.2 ParsedMessage - 解析后的统一消息格式

`ParsedMessage`是协议适配器解析原始消息后生成的统一格式消息，是系统内部流转的核心数据结构。

#### 14.2.1 结构体定义

```go
package model

import (
    "encoding/json"
    "time"
    "github.com/google/uuid"
)

// ParsedMessage 解析后的统一消息格式
// 所有协议适配器解析后的消息必须转换为该格式
type ParsedMessage struct {
    // 消息唯一标识 - UUID格式
    MessageID string `json:"messageId"`

    // 消息来源适配器类型
    SourceType string `json:"sourceType"`

    // 消息来源适配器实例ID
    SourceID string `json:"sourceId"`

    // 原始协议类型
    Protocol ProtocolType `json:"protocol"`

    // 原始消息元数据（保留原始协议的上下文信息）
    Metadata map[string]string `json:"metadata"`

    // 消息体 - 结构化数据
    Payload *MessageBody `json:"payload"`

    // 消息接收时间戳（毫秒）
    Timestamp int64 `json:"timestamp"`

    // 消息质量等级（MQTT QoS等效）
    QoS QoSLevel `json:"qos"`

    // 消息主题/路径
    Topic string `json:"topic"`

    // 消息标签（用于路由匹配）
    Tags map[string]string `json:"tags"`

    // 扩展字段（保留未来扩展）
    Extensions map[string]interface{} `json:"extensions,omitempty"`
}

// NewParsedMessage 创建新的ParsedMessage
func NewParsedMessage(sourceType, sourceID string, protocol ProtocolType, payload *MessageBody) *ParsedMessage {
    return &ParsedMessage{
        MessageID:  uuid.New().String(),
        SourceType: sourceType,
        SourceID:   sourceID,
        Protocol:   protocol,
        Metadata:   make(map[string]string),
        Payload:    payload,
        Timestamp:  time.Now().UnixMilli(),
        QoS:        QoSLevelAtMostOnce,
        Tags:       make(map[string]string),
        Extensions: make(map[string]interface{}),
    }
}

// GetMetadata 获取元数据值
func (m *ParsedMessage) GetMetadata(key string) (string, bool) {
    val, ok := m.Metadata[key]
    return val, ok
}

// GetTag 获取标签值
func (m *ParsedMessage) GetTag(key string) (string, bool) {
    val, ok := m.Tags[key]
    return val, ok
}

// WithTag 添加标签（返回新实例）
func (m *ParsedMessage) WithTag(key, value string) *ParsedMessage {
    newTags := make(map[string]string, len(m.Tags))
    for k, v := range m.Tags {
        newTags[k] = v
    }
    newTags[key] = value

    copy := *m
    copy.Tags = newTags
    return &copy
}

// ToJSON 转换为JSON（用于调试和监控）
func (m *ParsedMessage) ToJSON() string {
    data, _ := json.MarshalIndent(m, "", "  ")
    return string(data)
}

// ParsedMessageOption 用于构建ParsedMessage的选项函数
type ParsedMessageOption func(*ParsedMessage)

// WithMessageID 设置消息ID
func WithMessageID(id string) ParsedMessageOption {
    return func(m *ParsedMessage) {
        m.MessageID = id
    }
}

// WithTimestamp 设置时间戳
func WithTimestamp(ts int64) ParsedMessageOption {
    return func(m *ParsedMessage) {
        m.Timestamp = ts
    }
}

// WithQoS 设置QoS等级
func WithQoS(qos QoSLevel) ParsedMessageOption {
    return func(m *ParsedMessage) {
        m.QoS = qos
    }
}

// BuildParsedMessage 使用选项模式构建ParsedMessage
func BuildParsedMessage(sourceType, sourceID string, protocol ProtocolType, payload *MessageBody, opts ...ParsedMessageOption) *ParsedMessage {
    msg := NewParsedMessage(sourceType, sourceID, protocol, payload)
    for _, opt := range opts {
        opt(msg)
    }
    return msg
}
```

#### 14.2.2 MessageBody - 消息体结构

```go
package model

// MessageBody 消息体 - 支持多种数据格式
type MessageBody struct {
    // 数据类型
    DataType DataType `json:"dataType"`

    // 原始字节数据（二进制消息）
    RawBytes []byte `json:"rawBytes,omitempty"`

    // JSON数据（结构化消息）
    JSONData map[string]interface{} `json:"jsonData,omitempty"`

    // 文本数据（纯文本消息）
    TextData string `json:"textData,omitempty"`

    // 数据格式描述
    Format string `json:"format,omitempty"`
}

// NewMessageBodyFromBytes 从原始字节数据创建MessageBody
func NewMessageBodyFromBytes(data []byte, format string) *MessageBody {
    return &MessageBody{
        DataType: DataTypeBinary,
        RawBytes: data,
        Format:   format,
    }
}

// NewMessageBodyFromJSON 从JSON数据创建MessageBody
func NewMessageBodyFromJSON(data map[string]interface{}) *MessageBody {
    return &MessageBody{
        DataType: DataTypeJSON,
        JSONData: data,
    }
}

// NewMessageBodyFromText 从文本数据创建MessageBody
func NewMessageBodyFromText(text string) *MessageBody {
    return &MessageBody{
        DataType: DataTypeText,
        TextData: text,
    }
}

// GetField 获取字段值
func (mb *MessageBody) GetField(fieldName string) (interface{}, bool) {
    if mb.JSONData != nil {
        val, ok := mb.JSONData[fieldName]
        return val, ok
    }
    return nil, false
}

// GetStringField 获取字符串字段值
func (mb *MessageBody) GetStringField(fieldName string) (string, bool) {
    if val, ok := mb.GetField(fieldName); ok {
        if str, ok := val.(string); ok {
            return str, true
        }
    }
    return "", false
}

// GetNumberField 获取数字字段值
func (mb *MessageBody) GetNumberField(fieldName string) (float64, bool) {
    if val, ok := mb.GetField(fieldName); ok {
        switch v := val.(type) {
        case float64:
            return v, true
        case float32:
            return float64(v), true
        case int:
            return float64(v), true
        case int64:
            return float64(v), true
        }
    }
    return 0, false
}

func (mb *MessageBody) AsBytes() []byte {
    if mb.DataType == DataTypeBinary {
        return mb.RawBytes
    }
    return nil
}

func (mb *MessageBody) AsText() string {
    if mb.DataType == DataTypeText {
        return mb.TextData
    }
    return ""
}

func (mb *MessageBody) AsJSON() map[string]interface{} {
    if mb.DataType == DataTypeJSON {
        return mb.JSONData
    }
    return nil
}
```

#### 14.2.3 DataType 数据类型枚举

```go
package model

// DataType 数据类型枚举
type DataType string

const (
    // DataTypeJSON JSON结构化数据
    DataTypeJSON DataType = "JSON"
    // DataTypeText 纯文本
    DataTypeText DataType = "TEXT"
    // DataTypeBinary 二进制数据
    DataTypeBinary DataType = "BINARY"
    // DataTypeCustom 自定义格式
    DataTypeCustom DataType = "CUSTOM"
)

func (dt DataType) String() string {
    return string(dt)
}

func (dt DataType) IsValid() bool {
    switch dt {
    case DataTypeJSON, DataTypeText, DataTypeBinary, DataTypeCustom:
        return true
    default:
        return false
    }
}
```

#### 14.2.4 ProtocolType 协议类型枚举

```go
package model

// ProtocolType 支持的协议类型
type ProtocolType string

const (
    // 消息队列协议
    ProtocolTypeMQTT        ProtocolType = "MQTT"        // Message Queuing Telemetry Transport
    ProtocolTypeKafka       ProtocolType = "KAFKA"       // Apache Kafka
    ProtocolTypeRocketMQ    ProtocolType = "ROCKETMQ"    // Apache RocketMQ
    ProtocolTypeRedisPubsub ProtocolType = "REDIS_PUBSUB" // Redis Publish/Subscribe
    ProtocolTypeActiveMQ    ProtocolType = "ACTIVEMQ"    // ActiveMQ
    ProtocolTypeAMQP        ProtocolType = "AMQP"        // Advanced Message Queuing Protocol

    // HTTP协议
    ProtocolTypeHTTP  ProtocolType = "HTTP"  // Hypertext Transfer Protocol
    ProtocolTypeHTTPS ProtocolType = "HTTPS" // HTTP Secure
    ProtocolTypeSSE   ProtocolType = "SSE"   // Server-Sent Events

    // 物联网协议
    ProtocolTypeCoAP    ProtocolType = "COAP"     // Constrained Application Protocol
    ProtocolTypeCoAPS   ProtocolType = "COAPS"    // CoAP Secure
    ProtocolTypeMQTTSN  ProtocolType = "MQTT_SN"  // MQTT for Sensor Networks

    // 工业协议
    ProtocolTypeModbusTCP  ProtocolType = "MODBUS_TCP"  // Modbus TCP
    ProtocolTypeModbusRTU  ProtocolType = "MODBUS_RTU"  // Modbus RTU
    ProtocolTypeOPCUA      ProtocolType = "OPC_UA"      // OPC Unified Architecture
    ProtocolTypeOPCDA      ProtocolType = "OPC_DA"      // OPC Classic
    ProtocolTypeProfinet   ProtocolType = "PROFINET"    // PROFINET
    ProtocolTypeEthernetIP ProtocolType = "ETHERNET_IP" // EtherNet/IP

    // 无线协议
    ProtocolTypeBLE      ProtocolType = "BLE"       // Bluetooth Low Energy
    ProtocolTypeZigbee   ProtocolType = "ZIGBEE"    // Zigbee
    ProtocolTypeLoRaWAN  ProtocolType = "LORA_WAN"  // LoRaWAN
    ProtocolTypeNBIoT    ProtocolType = "NB_IOT"    // Narrowband IoT
    ProtocolTypeWiFi     ProtocolType = "WIFI"      // Wi-Fi

    // 数据库协议
    ProtocolTypeInfluxDB  ProtocolType = "INFLUXDB"  // InfluxDB Line Protocol
    ProtocolTypeMongoDB   ProtocolType = "MONGODB"   // MongoDB Protocol
    ProtocolTypePostgres  ProtocolType = "POSTGRESQL" // PostgreSQL Protocol
    ProtocolTypeMySQL     ProtocolType = "MYSQL"     // MySQL Protocol

    // 云平台协议
    ProtocolTypeAliyunIoT  ProtocolType = "ALIYUN_IOT"  // 阿里云IoT
    ProtocolTypeTencentIoT ProtocolType = "TENCENT_IOT" // 腾讯云IoT
    ProtocolTypeHuaweiIoT  ProtocolType = "HUAWEI_IOT"  // 华为云IoT
    ProtocolTypeAWSIoT     ProtocolType = "AWS_IOT"     // AWS IoT Core
    ProtocolTypeAzureIoT   ProtocolType = "AZURE_IOT"   // Azure IoT Hub

    // 其他
    ProtocolTypeTCP       ProtocolType = "TCP"       // TCP Socket
    ProtocolTypeUDP       ProtocolType = "UDP"       // UDP Datagram
    ProtocolTypeWebSocket ProtocolType = "WEBSOCKET" // WebSocket
    ProtocolTypeCustom    ProtocolType = "CUSTOM"    // 自定义协议
)

// String returns the string representation of the protocol type
func (pt ProtocolType) String() string {
    return string(pt)
}

// GetDescription returns the description of the protocol type
func (pt ProtocolType) GetDescription() string {
    descriptions := map[ProtocolType]string{
        ProtocolTypeMQTT:        "Message Queuing Telemetry Transport",
        ProtocolTypeKafka:       "Apache Kafka",
        ProtocolTypeRocketMQ:    "Apache RocketMQ",
        ProtocolTypeRedisPubsub: "Redis Publish/Subscribe",
        ProtocolTypeActiveMQ:    "ActiveMQ",
        ProtocolTypeAMQP:        "Advanced Message Queuing Protocol",
        ProtocolTypeHTTP:        "Hypertext Transfer Protocol",
        ProtocolTypeHTTPS:       "HTTP Secure",
        ProtocolTypeSSE:         "Server-Sent Events",
        ProtocolTypeCoAP:        "Constrained Application Protocol",
        ProtocolTypeCoAPS:       "CoAP Secure",
        ProtocolTypeMQTTSN:      "MQTT for Sensor Networks",
        ProtocolTypeModbusTCP:   "Modbus TCP",
        ProtocolTypeModbusRTU:   "Modbus RTU",
        ProtocolTypeOPCUA:       "OPC Unified Architecture",
        ProtocolTypeOPCDA:       "OPC Classic",
        ProtocolTypeProfinet:    "PROFINET",
        ProtocolTypeEthernetIP:  "EtherNet/IP",
        ProtocolTypeBLE:         "Bluetooth Low Energy",
        ProtocolTypeZigbee:      "Zigbee",
        ProtocolTypeLoRaWAN:     "LoRaWAN",
        ProtocolTypeNBIoT:       "Narrowband IoT",
        ProtocolTypeWiFi:        "Wi-Fi",
        ProtocolTypeInfluxDB:    "InfluxDB Line Protocol",
        ProtocolTypeMongoDB:     "MongoDB Protocol",
        ProtocolTypePostgres:    "PostgreSQL Protocol",
        ProtocolTypeMySQL:       "MySQL Protocol",
        ProtocolTypeAliyunIoT:   "阿里云IoT",
        ProtocolTypeTencentIoT:  "腾讯云IoT",
        ProtocolTypeHuaweiIoT:   "华为云IoT",
        ProtocolTypeAWSIoT:      "AWS IoT Core",
        ProtocolTypeAzureIoT:    "Azure IoT Hub",
        ProtocolTypeTCP:         "TCP Socket",
        ProtocolTypeUDP:         "UDP Datagram",
        ProtocolTypeWebSocket:   "WebSocket",
        ProtocolTypeCustom:      "自定义协议",
    }
    if desc, ok := descriptions[pt]; ok {
        return desc
    }
    return "Unknown Protocol"
}

// FromCode returns the ProtocolType from the given code string
func FromProtocolCode(code string) (ProtocolType, error) {
    pt := ProtocolType(strings.ToUpper(code))
    switch pt {
    case ProtocolTypeMQTT, ProtocolTypeKafka, ProtocolTypeRocketMQ, ProtocolTypeRedisPubsub,
        ProtocolTypeActiveMQ, ProtocolTypeAMQP, ProtocolTypeHTTP, ProtocolTypeHTTPS, ProtocolTypeSSE,
        ProtocolTypeCoAP, ProtocolTypeCoAPS, ProtocolTypeMQTTSN, ProtocolTypeModbusTCP,
        ProtocolTypeModbusRTU, ProtocolTypeOPCUA, ProtocolTypeOPCDA, ProtocolTypeProfinet,
        ProtocolTypeEthernetIP, ProtocolTypeBLE, ProtocolTypeZigbee, ProtocolTypeLoRaWAN,
        ProtocolTypeNBIoT, ProtocolTypeWiFi, ProtocolTypeInfluxDB, ProtocolTypeMongoDB,
        ProtocolTypePostgres, ProtocolTypeMySQL, ProtocolTypeAliyunIoT, ProtocolTypeTencentIoT,
        ProtocolTypeHuaweiIoT, ProtocolTypeAWSIoT, ProtocolTypeAzureIoT, ProtocolTypeTCP,
        ProtocolTypeUDP, ProtocolTypeWebSocket, ProtocolTypeCustom:
        return pt, nil
    default:
        return "", fmt.Errorf("unknown protocol type: %s", code)
    }
}
```

#### 14.2.5 QoSLevel QoS等级枚举

```go
package model

// QoSLevel 消息质量等级
type QoSLevel int

const (
    // QoSLevelAtMostOnce 最多一次（不保证送达）
    QoSLevelAtMostOnce QoSLevel = 0
    // QoSLevelAtLeastOnce 至少一次（保证送达，可能重复）
    QoSLevelAtLeastOnce QoSLevel = 1
    // QoSLevelExactlyOnce 恰好一次（保证送达且不重复）
    QoSLevelExactlyOnce QoSLevel = 2
)

// String returns the string representation of the QoS level
func (q QoSLevel) String() string {
    switch q {
    case QoSLevelAtMostOnce:
        return "AT_MOST_ONCE"
    case QoSLevelAtLeastOnce:
        return "AT_LEAST_ONCE"
    case QoSLevelExactlyOnce:
        return "EXACTLY_ONCE"
    default:
        return "UNKNOWN"
    }
}

// GetLevel returns the numeric level
func (q QoSLevel) GetLevel() int {
    return int(q)
}

// FromLevel returns the QoSLevel from the given numeric level
func FromQoSLevel(level int) (QoSLevel, error) {
    switch level {
    case 0:
        return QoSLevelAtMostOnce, nil
    case 1:
        return QoSLevelAtLeastOnce, nil
    case 2:
        return QoSLevelExactlyOnce, nil
    default:
        return QoSLevelAtMostOnce, fmt.Errorf("unknown QoS level: %d", level)
    }
}

// IsValid checks if the QoS level is valid
func (q QoSLevel) IsValid() bool {
    return q >= QoSLevelAtMostOnce && q <= QoSLevelExactlyOnce
}
```

### 14.3 TransformedMessage - 转换后的消息格式

`TransformedMessage`是经过加密、数据转换处理后的消息，准备发送到目标适配器。

#### 14.3.1 结构体定义

```go
package model

import (
    "time"
)

// TransformedMessage 转换后的消息
// 经过数据转换和加密处理后的消息
type TransformedMessage struct {
    // OriginalMessageID 原始消息ID
    OriginalMessageID string `json:"originalMessageId"`

    // TargetType 目标适配器类型
    TargetType string `json:"targetType"`

    // TargetID 目标适配器实例ID
    TargetID string `json:"targetId"`

    // TransformedPayload 转换后的消息体
    TransformedPayload interface{} `json:"transformedPayload"`

    // TargetFormat 目标协议格式
    TargetFormat TargetFormat `json:"targetFormat"`

    // TargetTopic 消息主题/路径（可能已转换）
    TargetTopic string `json:"targetTopic"`

    // Properties 消息属性（用于目标协议的特定属性）
    Properties map[string]interface{} `json:"properties"`

    // EncryptionInfo 加密信息
    EncryptionInfo *EncryptionInfo `json:"encryptionInfo,omitempty"`

    // TransformedTimestamp 转换时间戳
    TransformedTimestamp int64 `json:"transformedTimestamp"`
}

// NewTransformedMessage creates a new TransformedMessage
func NewTransformedMessage(originalMsgID, targetType, targetID string, payload interface{}, format TargetFormat) *TransformedMessage {
    return &TransformedMessage{
        OriginalMessageID:    originalMsgID,
        TargetType:          targetType,
        TargetID:            targetID,
        TransformedPayload:  payload,
        TargetFormat:        format,
        Properties:          make(map[string]interface{}),
        TransformedTimestamp: time.Now().UnixMilli(),
    }
}

// GetProperty retrieves a property value
func (tm *TransformedMessage) GetProperty(key string) (interface{}, bool) {
    if tm.Properties == nil {
        return nil, false
    }
    val, ok := tm.Properties[key]
    return val, ok
}

// SetProperty sets a property value
func (tm *TransformedMessage) SetProperty(key string, value interface{}) {
    if tm.Properties == nil {
        tm.Properties = make(map[string]interface{})
    }
    tm.Properties[key] = value
}

// ToJSON converts the transformed message to JSON
func (tm *TransformedMessage) ToJSON() ([]byte, error) {
    return json.Marshal(tm)
}

// Functional options pattern for building TransformedMessage
type TransformedMessageOption func(*TransformedMessage)

func WithTargetTopic(topic string) TransformedMessageOption {
    return func(tm *TransformedMessage) {
        tm.TargetTopic = topic
    }
}

func WithProperties(props map[string]interface{}) TransformedMessageOption {
    return func(tm *TransformedMessage) {
        tm.Properties = props
    }
}

func WithEncryptionInfo(info *EncryptionInfo) TransformedMessageOption {
    return func(tm *TransformedMessage) {
        tm.EncryptionInfo = info
    }
}

func BuildTransformedMessage(originalMsgID, targetType, targetID string, payload interface{}, format TargetFormat, opts ...TransformedMessageOption) *TransformedMessage {
    tm := NewTransformedMessage(originalMsgID, targetType, targetID, payload, format)
    for _, opt := range opts {
        opt(tm)
    }
    return tm
}
```

#### 14.3.2 TargetFormat 目标格式枚举

```go
package model

// TargetFormat 目标协议格式
type TargetFormat string

const (
    // TargetFormatJSON JSON格式
    TargetFormatJSON TargetFormat = "JSON"
    // TargetFormatXML XML格式
    TargetFormatXML TargetFormat = "XML"
    // TargetFormatBinary 二进制格式
    TargetFormatBinary TargetFormat = "BINARY"
    // TargetFormatText 文本格式
    TargetFormatText TargetFormat = "TEXT"
    // TargetFormatCustom 自定义格式
    TargetFormatCustom TargetFormat = "CUSTOM"
)

func (tf TargetFormat) String() string {
    return string(tf)
}

func (tf TargetFormat) IsValid() bool {
    switch tf {
    case TargetFormatJSON, TargetFormatXML, TargetFormatBinary, TargetFormatText, TargetFormatCustom:
        return true
    default:
        return false
    }
}
```

#### 14.3.3 EncryptionInfo 加密信息

```go
package model

// EncryptionInfo 加密信息
type EncryptionInfo struct {
    // Algorithm 加密算法
    Algorithm string `json:"algorithm"`

    // KeyID 密钥ID
    KeyID string `json:"keyId"`

    // Encrypted 是否已加密
    Encrypted bool `json:"encrypted"`

    // SignatureInfo 签名信息
    SignatureInfo *SignatureInfo `json:"signatureInfo,omitempty"`
}

// NewEncryptionInfo creates a new EncryptionInfo
func NewEncryptionInfo(algorithm, keyID string, encrypted bool) *EncryptionInfo {
    return &EncryptionInfo{
        Algorithm: algorithm,
        KeyID:     keyID,
        Encrypted: encrypted,
    }
}

// IsEncrypted returns whether the data is encrypted
func (ei *EncryptionInfo) IsEncrypted() bool {
    return ei.Encrypted
}

// Functional options for EncryptionInfo
type EncryptionInfoOption func(*EncryptionInfo)

func WithSignature(info *SignatureInfo) EncryptionInfoOption {
    return func(ei *EncryptionInfo) {
        ei.SignatureInfo = info
    }
}

func BuildEncryptionInfo(algorithm, keyID string, encrypted bool, opts ...EncryptionInfoOption) *EncryptionInfo {
    ei := NewEncryptionInfo(algorithm, keyID, encrypted)
    for _, opt := range opts {
        opt(ei)
    }
    return ei
}
```

#### 14.3.4 SignatureInfo 签名信息

```go
package model

// SignatureInfo 签名信息
type SignatureInfo struct {
    // Algorithm 签名算法
    Algorithm string `json:"algorithm"`

    // Signature 签名值
    Signature string `json:"signature"`

    // Timestamp 签名时间戳
    Timestamp int64 `json:"timestamp"`
}

// NewSignatureInfo creates a new SignatureInfo
func NewSignatureInfo(algorithm, signature string) *SignatureInfo {
    return &SignatureInfo{
        Algorithm: algorithm,
        Signature: signature,
        Timestamp: time.Now().UnixMilli(),
    }
}

// Verify verifies the signature with the given data
func (si *SignatureInfo) Verify(data []byte, publicKey []byte) (bool, error) {
    // Implementation depends on the algorithm
    // This is a placeholder for the actual verification logic
    switch si.Algorithm {
    case "RSA":
        return verifyRSA(data, publicKey, si.Signature)
    case "ECDSA":
        return verifyECDSA(data, publicKey, si.Signature)
    case "HMAC":
        return verifyHMAC(data, publicKey, si.Signature)
    default:
        return false, fmt.Errorf("unsupported signature algorithm: %s", si.Algorithm)
    }
}

// verifyRSA verifies RSA signature
func verifyRSA(data, publicKey, signature []byte) (bool, error) {
    // RSA verification implementation
    // This is a placeholder
    return false, nil
}

// verifyECDSA verifies ECDSA signature
func verifyECDSA(data, publicKey, signature []byte) (bool, error) {
    // ECDSA verification implementation
    // This is a placeholder
    return false, nil
}

// verifyHMAC verifies HMAC signature
func verifyHMAC(data, key, signature []byte) (bool, error) {
    // HMAC verification implementation
    // This is a placeholder
    return false, nil
}
```

### 14.4 配置模型

#### 14.4.1 SourceConfig - 源适配器配置

```go
package config

// SourceConfig 源适配器配置
type SourceConfig struct {
    // ID 适配器ID（唯一标识）
    ID string `yaml:"id" json:"id" validate:"required"`

    // Name 适配器名称
    Name string `yaml:"name" json:"name" validate:"required"`

    // Enabled 是否启用
    Enabled bool `yaml:"enabled" json:"enabled"`

    // Type 适配器类型 (source/sink)
    Type string `yaml:"type" json:"type"`

    // Protocol 协议类型
    Protocol string `yaml:"protocol" json:"protocol" validate:"required"`

    // Connection 连接配置
    Connection map[string]interface{} `yaml:"connection" json:"connection"`

    // Subscription 订阅配置（用于MQTT、Kafka等）
    Subscription *SubscriptionConfig `yaml:"subscription" json:"subscription,omitempty"`

    // Retry 重试配置
    Retry *RetryConfig `yaml:"retry" json:"retry,omitempty"`

    // TLS TLS配置
    TLS *TlsConfig `yaml:"tls" json:"tls,omitempty"`

    // Extensions 扩展配置
    Extensions map[string]interface{} `yaml:"extensions,omitempty" json:"extensions,omitempty"`
}

// IsEnabled returns whether the source adapter is enabled
func (sc *SourceConfig) IsEnabled() bool {
    return sc.Enabled
}

// GetConnectionValue retrieves a connection configuration value
func (sc *SourceConfig) GetConnectionValue(key string) (interface{}, bool) {
    if sc.Connection == nil {
        return nil, false
    }
    val, ok := sc.Connection[key]
    return val, ok
}

// GetExtensionValue retrieves an extension configuration value
func (sc *SourceConfig) GetExtensionValue(key string) (interface{}, bool) {
    if sc.Extensions == nil {
        return nil, false
    }
    val, ok := sc.Extensions[key]
    return val, ok
}
```

#### 14.4.2 SinkConfig - 目标适配器配置

```go
package config

// SinkConfig 目标适配器配置
type SinkConfig struct {
    // ID 适配器ID（唯一标识）
    ID string `yaml:"id" json:"id" validate:"required"`

    // Name 适配器名称
    Name string `yaml:"name" json:"name" validate:"required"`

    // Enabled 是否启用
    Enabled bool `yaml:"enabled" json:"enabled"`

    // Type 适配器类型 (source/sink)
    Type string `yaml:"type" json:"type"`

    // Protocol 协议类型
    Protocol string `yaml:"protocol" json:"protocol" validate:"required"`

    // Connection 连接配置
    Connection map[string]interface{} `yaml:"connection" json:"connection"`

    // Send 发送配置
    Send *SendConfig `yaml:"send" json:"send,omitempty"`

    // Retry 重试配置
    Retry *RetryConfig `yaml:"retry" json:"retry,omitempty"`

    // TLS TLS配置
    TLS *TlsConfig `yaml:"tls" json:"tls,omitempty"`

    // Extensions 扩展配置
    Extensions map[string]interface{} `yaml:"extensions,omitempty" json:"extensions,omitempty"`
}

// IsEnabled returns whether the sink adapter is enabled
func (sc *SinkConfig) IsEnabled() bool {
    return sc.Enabled
}

// GetConnectionValue retrieves a connection configuration value
func (sc *SinkConfig) GetConnectionValue(key string) (interface{}, bool) {
    if sc.Connection == nil {
        return nil, false
    }
    val, ok := sc.Connection[key]
    return val, ok
}

// GetExtensionValue retrieves an extension configuration value
func (sc *SinkConfig) GetExtensionValue(key string) (interface{}, bool) {
    if sc.Extensions == nil {
        return nil, false
    }
    val, ok := sc.Extensions[key]
    return val, ok
}
```

#### 14.4.3 RouteConfig - 路由配置

```go
package config

import (
    "encoding/json"
)

// RouteConfig 路由配置
type RouteConfig struct {
    // ID 路由ID
    ID string `yaml:"id" json:"id" validate:"required"`

    // Name 路由名称
    Name string `yaml:"name" json:"name" validate:"required"`

    // Enabled 是否启用
    Enabled bool `yaml:"enabled" json:"enabled"`

    // From 来源适配器ID
    From string `yaml:"from" json:"from" validate:"required"`

    // To 目标适配器ID列表
    To []string `yaml:"to" json:"to" validate:"required,min=1"`

    // Filter 过滤条件
    Filter *FilterConfig `yaml:"filter,omitempty" json:"filter,omitempty"`

    // Transform 数据转换规则
    Transform *TransformConfig `yaml:"transform,omitempty" json:"transform,omitempty"`

    // Encryption 加密配置
    Encryption *EncryptionConfig `yaml:"encryption,omitempty" json:"encryption,omitempty"`

    // Priority 路由优先级（数字越小优先级越高）
    Priority int `yaml:"priority" json:"priority"`

    // Description 描述
    Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// IsEnabled returns whether the route is enabled
func (rc *RouteConfig) IsEnabled() bool {
    return rc.Enabled
}

// GetTargetCount returns the number of target adapters
func (rc *RouteConfig) GetTargetCount() int {
    return len(rc.To)
}

// HasTransform returns whether the route has transform configuration
func (rc *RouteConfig) HasTransform() bool {
    return rc.Transform != nil
}

// HasEncryption returns whether the route has encryption configuration
func (rc *RouteConfig) HasEncryption() bool {
    return rc.Encryption != nil
}

// HasFilter returns whether the route has filter configuration
func (rc *RouteConfig) HasFilter() bool {
    return rc.Filter != nil
}
```

#### 14.4.4 子配置类

```go
package config

// SubscriptionConfig 订阅配置（用于MQTT、Kafka等）
type SubscriptionConfig struct {
    // Topics 订阅主题列表
    Topics []string `yaml:"topics" json:"topics" validate:"required,min=1"`

    // QoS QoS等级
    QoS int `yaml:"qos" json:"qos"`

    // SubscriptionGroup 订阅组ID
    SubscriptionGroup string `yaml:"subscriptionGroup,omitempty" json:"subscriptionGroup,omitempty"`
}

// SendConfig 发送配置
type SendConfig struct {
    // Topic 目标主题
    Topic string `yaml:"topic" json:"topic"`

    // Tags 消息标签
    Tags string `yaml:"tags,omitempty" json:"tags,omitempty"`

    // DelayLevel 延迟等级
    DelayLevel int `yaml:"delayLevel,omitempty" json:"delayLevel,omitempty"`

    // Timeout 发送超时时间（毫秒）
    Timeout int `yaml:"timeout,omitempty" json:"timeout,omitempty"`
}

// RetryConfig 重试配置
type RetryConfig struct {
    // MaxAttempts 最大重试次数
    MaxAttempts int `yaml:"maxAttempts" json:"maxAttempts"`

    // InitialBackoff 初始退避时间（毫秒）
    InitialBackoff int `yaml:"initialBackoff" json:"initialBackoff"`

    // MaxBackoff 最大退避时间（毫秒）
    MaxBackoff int `yaml:"maxBackoff" json:"maxBackoff"`

    // BackoffMultiplier 退避乘数
    BackoffMultiplier float64 `yaml:"backoffMultiplier" json:"backoffMultiplier"`
}

// TlsConfig TLS配置
type TlsConfig struct {
    // Enabled 是否启用TLS
    Enabled bool `yaml:"enabled" json:"enabled"`

    // CertPath 证书路径
    CertPath string `yaml:"certPath,omitempty" json:"certPath,omitempty"`

    // KeyPath 私钥路径
    KeyPath string `yaml:"keyPath,omitempty" json:"keyPath,omitempty"`

    // CaPath CA证书路径
    CaPath string `yaml:"caPath,omitempty" json:"caPath,omitempty"`

    // SkipVerify 是否跳过证书验证
    SkipVerify bool `yaml:"skipVerify" json:"skipVerify"`
}

// FilterConfig 过滤配置
type FilterConfig struct {
    // Topics 主题过滤列表
    Topics []string `yaml:"topics,omitempty" json:"topics,omitempty"`

    // Expression 过滤表达式
    Expression string `yaml:"expression,omitempty" json:"expression,omitempty"`

    // Script 过滤脚本
    Script string `yaml:"script,omitempty" json:"script,omitempty"`
}

// TransformConfig 数据转换配置
type TransformConfig struct {
    // Type 转换类型
    Type string `yaml:"type" json:"type"`

    // Template 转换模板
    Template string `yaml:"template,omitempty" json:"template,omitempty"`

    // Script 转换脚本
    Script string `yaml:"script,omitempty" json:"script,omitempty"`
}

// EncryptionConfig 加密配置
type EncryptionConfig struct {
    // Enabled 是否启用加密
    Enabled bool `yaml:"enabled" json:"enabled"`

    // Algorithm 加密算法
    Algorithm string `yaml:"algorithm,omitempty" json:"algorithm,omitempty"`

    // KeyID 密钥ID
    KeyID string `yaml:"keyId,omitempty" json:"keyId,omitempty"`

    // SignEnabled 是否启用签名
    SignEnabled bool `yaml:"signEnabled" json:"signEnabled"`

    // SignAlgorithm 签名算法
    SignAlgorithm string `yaml:"signAlgorithm,omitempty" json:"signAlgorithm,omitempty"`
}
```

### 14.5 插件系统

#### 14.5.1 插件接口定义

```go
package plugin

// Plugin 插件接口
type Plugin interface {
    // Init 初始化插件
    Init(config map[string]interface{}) error

    // Start 启动插件
    Start() error

    // Stop 停止插件
    Stop() error

    // GetMetadata 获取插件元数据
    GetMetadata() *PluginMetadata
}

// PluginMetadata 插件元数据
type PluginMetadata struct {
    // ID 插件ID
    ID string `json:"id"`

    // Name 插件名称
    Name string `json:"name"`

    // Version 插件版本
    Version string `json:"version"`

    // Description 插件描述
    Description string `json:"description"`

    // Author 插件作者
    Author string `json:"author"`

    // Type 插件类型 (source/sink/transform/crypto)
    Type string `json:"type"`

    // SupportedProtocols 支持的协议列表
    SupportedProtocols []string `json:"supportedProtocols"`
}

// PluginManager 插件管理器
type PluginManager interface {
    // LoadPlugin 加载插件
    LoadPlugin(pluginPath string) (Plugin, error)

    // UnloadPlugin 卸载插件
    UnloadPlugin(pluginID string) error

    // GetPlugin 获取插件
    GetPlugin(pluginID string) (Plugin, error)

    // ListPlugins 列出所有插件
    ListPlugins() []PluginMetadata
}
```

#### 14.5.2 协议适配器插件

```go
package plugin

import (
    "iot-proxy/internal/core/model"
)

// ProtocolAdapterPlugin 协议适配器插件接口
type ProtocolAdapterPlugin interface {
    Plugin

    // Parse 解析原始数据为ParsedMessage
    Parse(rawData []byte, metadata map[string]string) (*model.ParsedMessage, error)

    // Encode 将ParsedMessage编码为目标协议格式
    Encode(message *model.ParsedMessage, config interface{}) ([]byte, error)

    // HealthCheck 健康检查
    HealthCheck() bool

    // Connect 建立连接
    Connect() error

    // Disconnect 断开连接
    Disconnect() error
}

// RegisterProtocolAdapter 注册协议适配器插件
func RegisterProtocolAdapter(name string, adapter ProtocolAdapterPlugin) {
    // Plugin registration implementation
}
```

### 14.6 错误处理和异常管理

#### 14.6.1 错误码定义

```go
package errors

// ErrorCode 错误码类型
type ErrorCode int

const (
    // Success 成功
    Success ErrorCode = 0

    // 通用错误 1000-1999
    ErrUnknown ErrorCode = 1000
    ErrInvalidParam ErrorCode = 1001
    ErrTimeout ErrorCode = 1002
    ErrRateLimit ErrorCode = 1003

    // 配置错误 2000-2999
    ErrConfigLoad ErrorCode = 2000
    ErrConfigValidate ErrorCode = 2001
    ErrConfigMissing ErrorCode = 2002

    // 连接错误 3000-3999
    ErrConnectFailed ErrorCode = 3000
    ErrDisconnected ErrorCode = 3001
    ErrReconnectFailed ErrorCode = 3002

    // 协议错误 4000-4999
    ErrProtocolParse ErrorCode = 4000
    ErrProtocolEncode ErrorCode = 4001
    ErrProtocolNotSupported ErrorCode = 4002

    // 加密错误 5000-5999
    ErrEncryptFailed ErrorCode = 5000
    ErrDecryptFailed ErrorCode = 5001
    ErrSignFailed ErrorCode = 5002
    ErrVerifyFailed ErrorCode = 5003

    // 插件错误 6000-6999
    ErrPluginLoad ErrorCode = 6000
    ErrPluginInit ErrorCode = 6001
    ErrPluginExec ErrorCode = 6002
)

// String 返回错误码的字符串表示
func (e ErrorCode) String() string {
    switch e {
    case Success:
        return "SUCCESS"
    case ErrUnknown:
        return "UNKNOWN_ERROR"
    case ErrInvalidParam:
        return "INVALID_PARAM"
    case ErrTimeout:
        return "TIMEOUT"
    case ErrRateLimit:
        return "RATE_LIMIT"
    case ErrConfigLoad:
        return "CONFIG_LOAD"
    case ErrConfigValidate:
        return "CONFIG_VALIDATE"
    case ErrConfigMissing:
        return "CONFIG_MISSING"
    case ErrConnectFailed:
        return "CONNECT_FAILED"
    case ErrDisconnected:
        return "DISCONNECTED"
    case ErrReconnectFailed:
        return "RECONNECT_FAILED"
    case ErrProtocolParse:
        return "PROTOCOL_PARSE"
    case ErrProtocolEncode:
        return "PROTOCOL_ENCODE"
    case ErrProtocolNotSupported:
        return "PROTOCOL_NOT_SUPPORTED"
    case ErrEncryptFailed:
        return "ENCRYPT_FAILED"
    case ErrDecryptFailed:
        return "DECRYPT_FAILED"
    case ErrSignFailed:
        return "SIGN_FAILED"
    case ErrVerifyFailed:
        return "VERIFY_FAILED"
    case ErrPluginLoad:
        return "PLUGIN_LOAD"
    case ErrPluginInit:
        return "PLUGIN_INIT"
    case ErrPluginExec:
        return "PLUGIN_EXEC"
    default:
        return "UNKNOWN"
    }
}

// GetDescription 获取错误描述
func (e ErrorCode) GetDescription() string {
    descriptions := map[ErrorCode]string{
        Success:                 "操作成功",
        ErrUnknown:              "未知错误",
        ErrInvalidParam:         "无效的参数",
        ErrTimeout:              "操作超时",
        ErrRateLimit:            "超过频率限制",
        ErrConfigLoad:           "配置加载失败",
        ErrConfigValidate:       "配置验证失败",
        ErrConfigMissing:        "缺少必要的配置",
        ErrConnectFailed:        "连接失败",
        ErrDisconnected:         "连接已断开",
        ErrReconnectFailed:      "重连失败",
        ErrProtocolParse:        "协议解析失败",
        ErrProtocolEncode:       "协议编码失败",
        ErrProtocolNotSupported: "不支持的协议",
        ErrEncryptFailed:        "加密失败",
        ErrDecryptFailed:        "解密失败",
        ErrSignFailed:           "签名失败",
        ErrVerifyFailed:         "验签失败",
        ErrPluginLoad:           "插件加载失败",
        ErrPluginInit:           "插件初始化失败",
        ErrPluginExec:           "插件执行失败",
    }
    if desc, ok := descriptions[e]; ok {
        return desc
    }
    return "未定义的错误"
}
```

#### 14.6.2 自定义错误类型

```go
package errors

// AppError 应用错误类型
type AppError struct {
    Code    ErrorCode `json:"code"`
    Message string    `json:"message"`
    Details string    `json:"details,omitempty"`
    Cause   error     `json:"-"`
}

// Error 实现error接口
func (e *AppError) Error() string {
    if e.Cause != nil {
        return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
    }
    return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap 返回底层错误
func (e *AppError) Unwrap() error {
    return e.Cause
}

// NewError 创建新的应用错误
func NewError(code ErrorCode, message string) *AppError {
    return &AppError{
        Code:    code,
        Message: message,
    }
}

// Wrap 包装错误
func Wrap(err error, code ErrorCode, message string) *AppError {
    return &AppError{
        Code:    code,
        Message: message,
        Cause:   err,
    }
}

// Wrapf 包装错误（格式化消息）
func Wrapf(err error, code ErrorCode, format string, args ...interface{}) *AppError {
    return &AppError{
        Code:    code,
        Message: fmt.Sprintf(format, args...),
        Cause:   err,
    }
}
```

### 14.7 配置加载和管理

#### 14.7.1 配置结构

```go
package config

// ApplicationConfig 应用配置
type ApplicationConfig struct {
    // Server 服务器配置
    Server *ServerConfig `yaml:"server" json:"server"`

    // Sources 源适配器配置列表
    Sources []*SourceConfig `yaml:"sources" json:"sources"`

    // Sinks 目标适配器配置列表
    Sinks []*SinkConfig `yaml:"sinks" json:"sinks"`

    // Routes 路由配置列表
    Routes []*RouteConfig `yaml:"routes" json:"routes"`

    // GlobalTransform 全局数据转换配置
    GlobalTransform *TransformConfig `yaml:"globalTransform,omitempty" json:"globalTransform,omitempty"`

    // GlobalEncryption 全局加密配置
    GlobalEncryption *EncryptionConfig `yaml:"globalEncryption,omitempty" json:"globalEncryption,omitempty"`

    // Plugin 插件配置
    Plugin *PluginConfig `yaml:"plugin" json:"plugin"`

    // Logging 日志配置
    Logging *LoggingConfig `yaml:"logging" json:"logging"`

    // Metrics 监控配置
    Metrics *MetricsConfig `yaml:"metrics" json:"metrics"`
}

// ServerConfig 服务器配置
type ServerConfig struct {
    // Host 服务器监听地址
    Host string `yaml:"host" json:"host"`

    // Port 服务器监听端口
    Port int `yaml:"port" json:"port"`

    // Mode 运行模式 (dev/prod)
    Mode string `yaml:"mode" json:"mode"`

    // ContextPath 上下文路径
    ContextPath string `yaml:"contextPath" json:"contextPath"`
}

// PluginConfig 插件配置
type PluginConfig struct {
    // Enabled 是否启用插件
    Enabled bool `yaml:"enabled" json:"enabled"`

    // Directory 插件目录
    Directory string `yaml:"directory" json:"directory"`

    // BuiltinPlugins 内置插件列表
    BuiltinPlugins []string `yaml:"builtinPlugins" json:"builtinPlugins"`
}

// LoggingConfig 日志配置
type LoggingConfig struct {
    // Level 日志级别
    Level string `yaml:"level" json:"level"`

    // Format 日志格式 (json/console)
    Format string `yaml:"format" json:"format"`

    // Output 输出目标
    Output string `yaml:"output" json:"output"`
}

// MetricsConfig 监控配置
type MetricsConfig struct {
    // Enabled 是否启用监控
    Enabled bool `yaml:"enabled" json:"enabled"`

    // Port 监控端口
    Port int `yaml:"port" json:"port"`

    // Path 监控路径
    Path string `yaml:"path" json:"path"`
}
```

#### 14.7.2 配置加载器

```go
package config

import (
    "fmt"
    "os"

    "gopkg.in/yaml.v3"
)

// LoadConfig 从文件加载配置
func LoadConfig(configPath string) (*ApplicationConfig, error) {
    data, err := os.ReadFile(configPath)
    if err != nil {
        return nil, fmt.Errorf("读取配置文件失败: %w", err)
    }

    var config ApplicationConfig
    if err := yaml.Unmarshal(data, &config); err != nil {
        return nil, fmt.Errorf("解析配置文件失败: %w", err)
    }

    // 验证配置
    if err := ValidateConfig(&config); err != nil {
        return nil, fmt.Errorf("配置验证失败: %w", err)
    }

    return &config, nil
}

// ValidateConfig 验证配置
func ValidateConfig(config *ApplicationConfig) error {
    if config.Server == nil {
        return fmt.Errorf("服务器配置不能为空")
    }

    if config.Server.Port <= 0 || config.Server.Port > 65535 {
        return fmt.Errorf("无效的端口号: %d", config.Server.Port)
    }

    // 验证源配置
    for i, source := range config.Sources {
        if source.ID == "" {
            return fmt.Errorf("源适配器[%d]的ID不能为空", i)
        }
        if source.Protocol == "" {
            return fmt.Errorf("源适配器[%s]的协议类型不能为空", source.ID)
        }
    }

    // 验证目标配置
    for i, sink := range config.Sinks {
        if sink.ID == "" {
            return fmt.Errorf("目标适配器[%d]的ID不能为空", i)
        }
        if sink.Protocol == "" {
            return fmt.Errorf("目标适配器[%s]的协议类型不能为空", sink.ID)
        }
    }

    // 验证路由配置
    for i, route := range config.Routes {
        if route.ID == "" {
            return fmt.Errorf("路由[%d]的ID不能为空", i)
        }
        if route.From == "" {
            return fmt.Errorf("路由[%s]的来源不能为空", route.ID)
        }
        if len(route.To) == 0 {
            return fmt.Errorf("路由[%s]的目标列表不能为空", route.ID)
        }
    }

    return nil
}

// SaveConfig 保存配置到文件
func SaveConfig(config *ApplicationConfig, configPath string) error {
    data, err := yaml.Marshal(config)
    if err != nil {
        return fmt.Errorf("序列化配置失败: %w", err)
    }

    if err := os.WriteFile(configPath, data, 0644); err != nil {
        return fmt.Errorf("写入配置文件失败: %w", err)
    }

    return nil
}
```

## 15. 构建和部署

### 15.1 go.mod 配置

```go
module github.com/paladin/iot-protocol-proxy

go 1.22

require (
    github.com/eclipse/paho.mqtt.golang v1.4.3
    github.com/gorilla/mux v1.8.1
    github.com/gorilla/websocket v1.5.1
    go.uber.org/zap v1.26.0
    gopkg.in/yaml.v3 v3.0.1
)

require (
    github.com/eclipse/paho.golang v0.21.0 // indirect
    github.com/google/uuid v1.5.0 // indirect
    go.uber.org/multierr v1.11.0 // indirect
)
```

### 15.2 构建脚本

```bash
#!/bin/bash
# build.sh - 构建脚本

set -e

VERSION=${VERSION:-"1.0.0"}
BUILD_TIME=$(date -u '+%Y-%m-%d_%H:%M:%S')
GIT_COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")

echo "Building IoT Protocol Proxy..."
echo "Version: ${VERSION}"
echo "Build Time: ${BUILD_TIME}"
echo "Git Commit: ${GIT_COMMIT}"

# 构建标志
LDFLAGS="-X main.Version=${VERSION} \
         -X main.BuildTime=${BUILD_TIME} \
         -X main.GitCommit=${GIT_COMMIT} \
         -s -w"

# 构建二进制文件
CGO_ENABLED=0 go build \
    -ldflags "${LDFLAGS}" \
    -o bin/iot-proxy \
    ./cmd/proxy

echo "Build complete: bin/iot-proxy"
```

### 15.3 Makefile

```makefile
.PHONY: all build clean test run docker-build docker-run

VERSION ?= 1.0.0
BUILD_TIME := $(shell date -u '+%Y-%m-%d_%H:%M:%S')
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

LDFLAGS := -X main.Version=$(VERSION) \
           -X main.BuildTime=$(BUILD_TIME) \
           -X main.GitCommit=$(GIT_COMMIT) \
           -s -w

all: build

build:
	@echo "Building IoT Protocol Proxy..."
	@echo "Version: $(VERSION)"
	@echo "Build Time: $(BUILD_TIME)"
	@echo "Git Commit: $(GIT_COMMIT)"
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/iot-proxy ./cmd/proxy
	@echo "Build complete: bin/iot-proxy"

clean:
	@echo "Cleaning..."
	@rm -rf bin/
	@go clean
	@echo "Clean complete"

test:
	@echo "Running tests..."
	@go test -v -race -coverprofile=coverage.out ./...
	@go tool cover -html=coverage.out -o coverage.html
	@echo "Tests complete"

run:
	@echo "Running IoT Protocol Proxy..."
	@go run ./cmd/proxy --config=./config/iot-proxy.yaml

docker-build:
	@echo "Building Docker image..."
	@docker build -t iot-protocol-proxy:$(VERSION) .

docker-run:
	@echo "Running Docker container..."
	@docker run -p 8080:8080 -v $(PWD)/config:/app/config iot-protocol-proxy:$(VERSION)

deps:
	@echo "Downloading dependencies..."
	@go mod download
	@go mod tidy

fmt:
	@echo "Formatting code..."
	@go fmt ./...

vet:
	@echo "Vetting code..."
	@go vet ./...

lint:
	@echo "Linting code..."
	@golangci-lint run

help:
	@echo "Available targets:"
	@echo "  all           - Build the application (default)"
	@echo "  build         - Build the application"
	@echo "  clean         - Clean build artifacts"
	@echo "  test          - Run tests with coverage"
	@echo "  run           - Run the application"
	@echo "  docker-build  - Build Docker image"
	@echo "  docker-run    - Run Docker container"
	@echo "  deps          - Download and tidy dependencies"
	@echo "  fmt           - Format code"
	@echo "  vet           - Vet code"
	@echo "  lint          - Run linter"
	@echo "  help          - Show this help message"
```

### 15.4 Dockerfile

```dockerfile
# 多阶段构建 - 构建阶段
FROM golang:1.22-alpine AS builder

# 安装构建依赖
RUN apk add --no-cache git make

WORKDIR /build

# 复制go mod文件
COPY go.mod go.sum ./
RUN go mod download

# 复制源代码
COPY . .

# 构建应用
ARG VERSION=1.0.0
ARG BUILD_TIME
ARG GIT_COMMIT

RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags "-X main.Version=${VERSION} \
               -X main.BuildTime=${BUILD_TIME} \
               -X main.GitCommit=${GIT_COMMIT} \
               -s -w" \
    -o iot-proxy \
    ./cmd/proxy

# 运行阶段
FROM alpine:latest

# 安装运行时依赖（如果需要）
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app

# 从构建阶段复制二进制文件
COPY --from=builder /build/iot-proxy .

# 创建配置目录
RUN mkdir -p /app/config

# 创建非root用户
RUN addgroup -g 1000 iotproxy && \
    adduser -D -u 1000 -G iotproxy iotproxy && \
    chown -R iotproxy:iotproxy /app

USER iotproxy

# 暴露端口
EXPOSE 8080

# 健康检查
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget --no-verbose --tries=1 --spider http://localhost:8080/health || exit 1

# 启动应用
CMD ["./iot-proxy", "--config=/app/config/iot-proxy.yaml"]
```

### 15.5 docker-compose.yml

```yaml
version: '3.8'

services:
  iot-proxy:
    build:
      context: .
      dockerfile: Dockerfile
      args:
        VERSION: ${VERSION:-1.0.0}
        BUILD_TIME: ${BUILD_TIME}
        GIT_COMMIT: ${GIT_COMMIT}
    image: iot-protocol-proxy:${VERSION:-1.0.0}
    container_name: iot-proxy
    ports:
      - "8080:8080"
      - "9090:9090"  # Prometheus metrics
    volumes:
      - ./config:/app/config
      - ./logs:/app/logs
      - ./plugins:/app/plugins
    environment:
      - LOG_LEVEL=info
      - CONFIG_PATH=/app/config/iot-proxy.yaml
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "wget", "--spider", "-q", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 40s
    networks:
      - iot-network

networks:
  iot-network:
    driver: bridge
```

## 16. 日志配置

### 16.1 Zap 日志配置

```go
package logger

import (
    "os"
    "strings"

    "go.uber.org/zap"
    "go.uber.org/zap/zapcore"
)

// Config 日志配置
type Config struct {
    Level      string `yaml:"level" json:"level"`           // 日志级别
    Format     string `yaml:"format" json:"format"`         // 日志格式 (json/console)
    Output     string `yaml:"output" json:"output"`         // 输出路径
    MaxSize    int    `yaml:"maxSize" json:"maxSize"`       // 单个日志文件最大大小(MB)
    MaxBackups int    `yaml:"maxBackups" json:"maxBackups"` // 保留的旧日志文件最大数量
    MaxAge     int    `yaml:"maxAge" json:"maxAge"`         // 保留旧日志文件的最大天数
    Compress   bool   `yaml:"compress" json:"compress"`     // 是否压缩旧日志文件
}

// InitLogger 初始化日志
func InitLogger(config *Config) (*zap.Logger, error) {
    // 解析日志级别
    level := zapcore.InfoLevel
    if config.Level != "" {
        if err := level.UnmarshalText([]byte(strings.ToLower(config.Level)), &level); err != nil {
            return nil, err
        }
    }

    // 编码器配置
    encoderConfig := zapcore.EncoderConfig{
        TimeKey:        "time",
        LevelKey:       "level",
        NameKey:        "logger",
        CallerKey:      "caller",
        MessageKey:     "msg",
        StacktraceKey:  "stacktrace",
        LineEnding:     zapcore.DefaultLineEnding,
        EncodeLevel:    zapcore.LowercaseLevelEncoder,
        EncodeTime:     zapcore.ISO8601TimeEncoder,
        EncodeDuration: zapcore.SecondsDurationEncoder,
        EncodeCaller:   zapcore.ShortCallerEncoder,
    }

    // 选择编码器
    var encoder zapcore.Encoder
    if config.Format == "json" {
        encoder = zapcore.NewJSONEncoder(encoderConfig)
    } else {
        encoder = zapcore.NewConsoleEncoder(encoderConfig)
    }

    // 输出配置
    var writer zapcore.WriteSyncer
    if config.Output == "" || config.Output == "stdout" {
        writer = zapcore.AddSync(os.Stdout)
    } else {
        file, err := os.OpenFile(config.Output, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
        if err != nil {
            return nil, err
        }
        writer = zapcore.AddSync(file)
    }

    // 创建Core
    core := zapcore.NewCore(encoder, writer, level)

    // 创建Logger
    logger := zap.New(core, zap.AddCaller(), zap.AddStacktrace(zapcore.ErrorLevel))

    return logger, nil
}

// NewDevelopmentLogger 创建开发环境日志
func NewDevelopmentLogger() (*zap.Logger, error) {
    return zap.NewDevelopment()
}

// NewProductionLogger 创建生产环境日志
func NewProductionLogger() (*zap.Logger, error) {
    return zap.NewProduction()
}
```

## 17. 测试

### 17.1 单元测试示例

```go
package config

import (
    "testing"

    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestLoadConfig(t *testing.T) {
    // 测试加载有效配置
    config, err := LoadConfig("testdata/valid-config.yaml")
    require.NoError(t, err)
    require.NotNil(t, config)

    // 验证服务器配置
    assert.NotNil(t, config.Server)
    assert.Equal(t, "0.0.0.0", config.Server.Host)
    assert.Equal(t, 8080, config.Server.Port)

    // 验证源配置
    assert.Len(t, config.Sources, 1)
    assert.Equal(t, "mqtt-source", config.Sources[0].ID)
    assert.Equal(t, "MQTT", config.Sources[0].Protocol)
}

func TestValidateConfig(t *testing.T) {
    tests := []struct {
        name    string
        config  *ApplicationConfig
        wantErr bool
        errMsg  string
    }{
        {
            name: "valid config",
            config: &ApplicationConfig{
                Server: &ServerConfig{
                    Host: "0.0.0.0",
                    Port: 8080,
                },
                Sources: []*SourceConfig{
                    {
                        ID:       "source-1",
                        Protocol: "MQTT",
                    },
                },
            },
            wantErr: false,
        },
        {
            name: "missing server config",
            config: &ApplicationConfig{
                Server: nil,
            },
            wantErr: true,
            errMsg:  "服务器配置不能为空",
        },
        {
            name: "invalid port",
            config: &ApplicationConfig{
                Server: &ServerConfig{
                    Host: "0.0.0.0",
                    Port: -1,
                },
            },
            wantErr: true,
            errMsg:  "无效的端口号",
        },
        {
            name: "missing source ID",
            config: &ApplicationConfig{
                Server: &ServerConfig{
                    Host: "0.0.0.0",
                    Port: 8080,
                },
                Sources: []*SourceConfig{
                    {
                        ID:       "",
                        Protocol: "MQTT",
                    },
                },
            },
            wantErr: true,
            errMsg:  "ID不能为空",
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            err := ValidateConfig(tt.config)
            if tt.wantErr {
                require.Error(t, err)
                assert.Contains(t, err.Error(), tt.errMsg)
            } else {
                require.NoError(t, err)
            }
        })
    }
}
```

### 17.2 集成测试示例

```go
package integration

import (
    "testing"
    "time"

    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestMQTTSourceToEnd(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping integration test")
    }

    // 创建测试配置
    config := createTestConfig(t)

    // 启动应用
    app, err := StartApplication(config)
    require.NoError(t, err)
    defer app.Stop()

    // 等待应用就绪
    time.Sleep(2 * time.Second)

    // 发送测试消息
    err = sendTestMessage("test/topic", []byte("test message"))
    require.NoError(t, err)

    // 验证消息被正确处理
    messages := app.GetProcessedMessages()
    assert.Len(t, messages, 1)
    assert.Equal(t, "test message", string(messages[0].Payload))
}

func createTestConfig(t *testing.T) *ApplicationConfig {
    return &ApplicationConfig{
        Server: &ServerConfig{
            Host: "localhost",
            Port: 1883,
        },
        Sources: []*SourceConfig{
            {
                ID:       "test-mqtt",
                Protocol: "MQTT",
                Connection: map[string]interface{}{
                    "broker":   "tcp://localhost:1883",
                    "clientId": "test-client",
                    "username": "test",
                    "password": "test",
                },
                Subscription: &SubscriptionConfig{
                    Topics: []string{"test/#"},
                    QoS:    1,
                },
            },
        },
        Routes: []*RouteConfig{
            {
                ID:     "test-route",
                From:   "test-mqtt",
                To:     []string{"test-sink"},
                Enabled: true,
            },
        },
    }
}
```

## 18. 部署指南

### 18.1 系统要求

- **操作系统**: Linux (推荐 Ubuntu 20.04+, CentOS 8+, Debian 11+)
- **Go版本**: 1.22+
- **内存**: 最小 512MB，推荐 2GB+
- **磁盘**: 最小 100MB，推荐根据日志和数据量调整
- **网络**: 根据连接的设备和协议类型确定

### 18.2 安装步骤

```bash
# 1. 下载二进制文件
wget https://github.com/paladin/iot-protocol-proxy/releases/download/v1.0.0/iot-proxy-linux-amd64.tar.gz

# 2. 解压
tar -xzf iot-proxy-linux-amd64.tar.gz

# 3. 移动到安装目录
sudo mv iot-proxy /usr/local/bin/
sudo chmod +x /usr/local/bin/iot-proxy

# 4. 创建配置目录
sudo mkdir -p /etc/iot-proxy
sudo mkdir -p /var/log/iot-proxy
sudo mkdir -p /var/lib/iot-proxy/plugins

# 5. 复制配置文件
sudo cp config/iot-proxy.yaml /etc/iot-proxy/

# 6. 创建systemd服务文件
sudo tee /etc/systemd/system/iot-proxy.service > /dev/null <<EOF
[Unit]
Description=IoT Protocol Proxy
After=network.target

[Service]
Type=simple
User=iotproxy
Group=iotproxy
WorkingDirectory=/etc/iot-proxy
ExecStart=/usr/local/bin/iot-proxy --config=/etc/iot-proxy/iot-proxy.yaml
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF

# 7. 创建用户
sudo useradd -r -s /bin/false iotproxy
sudo chown -R iotproxy:iotproxy /etc/iot-proxy /var/log/iot-proxy /var/lib/iot-proxy

# 8. 重载systemd并启动服务
sudo systemctl daemon-reload
sudo systemctl enable iot-proxy
sudo systemctl start iot-proxy

# 9. 检查状态
sudo systemctl status iot-proxy
```

### 18.3 配置文件示例

```yaml
# /etc/iot-proxy/iot-proxy.yaml
server:
  host: "0.0.0.0"
  port: 8080
  mode: "production"
  contextPath: "/"

sources:
  - id: "mqtt-source-1"
    name: "MQTT数据源"
    enabled: true
    protocol: "MQTT"
    connection:
      broker: "tcp://mqtt-broker:1883"
      clientId: "iot-proxy-source"
      username: "${MQTT_USERNAME}"
      password: "${MQTT_PASSWORD}"
      keepAlive: 60
    subscription:
      topics:
        - "devices/+/data"
        - "sensors/+/telemetry"
      qos: 1
    retry:
      maxAttempts: 3
      initialBackoff: 1000
      maxBackoff: 30000
      backoffMultiplier: 2.0

sinks:
  - id: "kafka-sink-1"
    name: "Kafka数据转发"
    enabled: true
    protocol: "KAFKA"
    connection:
      brokers: "kafka-broker:9092"
      topic: "iot-data"
      compression: "snappy"
    send:
      topic: "iot-data"
      timeout: 5000

routes:
  - id: "route-1"
    name: "设备数据路由"
    enabled: true
    from: "mqtt-source-1"
    to:
      - "kafka-sink-1"
    filter:
      topics:
        - "devices/+/data"
    transform:
      type: "json"
      template: |
        {
          "device_id": "{{ .device_id }}",
          "timestamp": {{ .timestamp }},
          "data": {{ .data }}
        }

plugin:
  enabled: true
  directory: "/var/lib/iot-proxy/plugins"
  builtinPlugins:
    - "mqtt"
    - "kafka"
    - "http"

logging:
  level: "info"
  format: "json"
  output: "/var/log/iot-proxy/iot-proxy.log"
  maxSize: 100
  maxBackups: 10
  maxAge: 30
  compress: true

metrics:
  enabled: true
  port: 9090
  path: "/metrics"
```

### 18.4 环境变量

```bash
# 服务配置
IOT_PROXY_HOST=0.0.0.0
IOT_PROXY_PORT=8080
IOT_PROXY_MODE=production

# MQTT配置
MQTT_USERNAME=admin
MQTT_PASSWORD=secret

# 日志配置
LOG_LEVEL=info
LOG_FORMAT=json

# 插件配置
PLUGIN_ENABLED=true
PLUGIN_DIR=/var/lib/iot-proxy/plugins
```

## 19. API接口

### 19.1 健康检查

```go
package api

import (
    "net/http"

    "github.com/gin-gonic/gin"
)

// HealthCheck 健康检查接口
func (s *Server) HealthCheck(c *gin.Context) {
    c.JSON(http.StatusOK, gin.H{
        "status": "UP",
        "timestamp": time.Now().Unix(),
        "version": Version,
    })
}
```

### 19.2 状态查询

```go
// Status 状态查询接口
func (s *Server) Status(c *gin.Context) {
    stats := s.app.GetStatistics()

    c.JSON(http.StatusOK, gin.H{
        "uptime":      stats.Uptime,
        "connections": stats.ActiveConnections,
        "messages":    stats.TotalMessages,
        "errors":      stats.TotalErrors,
        "sources":     stats.SourceStats,
        "sinks":       stats.SinkStats,
        "routes":      stats.RouteStats,
    })
}
```

## 20. 性能优化

### 20.1 连接池配置

```go
package pool

import (
    "context"
    "time"
)

// ConnectionPool 连接池
type ConnectionPool struct {
    factory    func() (interface{}, error)
    close      func(interface{}) error
    pool       chan interface{}
    maxSize    int
    maxSize    int
    timeout    time.Duration
}

// NewConnectionPool 创建连接池
func NewConnectionPool(factory func() (interface{}, error), close func(interface{}) error, minSize, maxSize int, timeout time.Duration) (*ConnectionPool, error) {
    pool := &ConnectionPool{
        factory: factory,
        close:   close,
        pool:    make(chan interface{}, maxSize),
        minSize: minSize,
        maxSize: maxSize,
        timeout: timeout,
    }

    // 预创建最小连接数
    for i := 0; i < minSize; i++ {
        conn, err := factory()
        if err != nil {
            return nil, err
        }
        pool.pool <- conn
    }

    return pool, nil
}

// Get 从连接池获取连接
func (p *ConnectionPool) Get(ctx context.Context) (interface{}, error) {
    select {
    case conn := <-p.pool:
        return conn, nil
    default:
        // 池中没有可用连接，创建新连接
        conn, err := p.factory()
        if err != nil {
            return nil, err
        }
        return conn, nil
    }
}

// Put 将连接放回连接池
func (p *ConnectionPool) Put(conn interface{}) error {
    select {
    case p.pool <- conn:
        return nil
    default:
        // 池已满，关闭连接
        return p.close(conn)
    }
}
```

### 20.2 批量处理

```go
package processor

import (
    "context"
    "sync"
)

// BatchProcessor 批量处理器
type BatchProcessor struct {
    batchSize int
    timeout   time.Duration
    handler   func([]interface{}) error
}

// NewBatchProcessor 创建批量处理器
func NewBatchProcessor(batchSize int, timeout time.Duration, handler func([]interface{}) error) *BatchProcessor {
    return &BatchProcessor{
        batchSize: batchSize,
        timeout:   timeout,
        handler:   handler,
    }
}

// Process 批量处理
func (p *BatchProcessor) Process(ctx context.Context, items <-chan interface{}) error {
    batch := make([]interface{}, 0, p.batchSize)
    timer := time.NewTimer(p.timeout)
    defer timer.Stop()

    for {
        select {
        case item, ok := <-items:
            if !ok {
                // 通道关闭，处理剩余批次
                if len(batch) > 0 {
                    return p.handler(batch)
                }
                return nil
            }

            batch = append(batch, item)

            // 批次已满，处理
            if len(batch) >= p.batchSize {
                if err := p.handler(batch); err != nil {
                    return err
                }
                batch = make([]interface{}, 0, p.batchSize)
                timer.Reset(p.timeout)
            }

        case <-timer.C:
            // 超时，处理当前批次
            if len(batch) > 0 {
                if err := p.handler(batch); err != nil {
                    return err
                }
                batch = make([]interface{}, 0, p.batchSize)
            }
            timer.Reset(p.timeout)

        case <-ctx.Done():
            // 上下文取消，处理剩余批次
            if len(batch) > 0 {
                return p.handler(batch)
            }
            return ctx.Err()
        }
    }
}
```

### 14.5 适配器状态模型

```go
package model

import "time"

// AdapterStatus 适配器状态
type AdapterStatus struct {
    AdapterID         string             `json:"adapterId"`
    AdapterType       string             `json:"adapterType"`
    State             AdapterState       `json:"state"`
    LastUpdateTime    time.Time          `json:"lastUpdateTime"`
    ConnectionDetails *ConnectionDetails `json:"connectionDetails"`
    Statistics        *Statistics        `json:"statistics"`
    Error             *ErrorInfo         `json:"error,omitempty"`
}

// AdapterState 适配器运行状态
type AdapterState string

const (
    StateStarting AdapterState = "STARTING" // 启动中
    StateRunning  AdapterState = "RUNNING"  // 运行中
    StateStopped  AdapterState = "STOPPED"  // 已停止
    StatePaused   AdapterState = "PAUSED"   // 已暂停
    StateError    AdapterState = "ERROR"    // 错误状态
)

func (s AdapterState) String() string {
    return string(s)
}

func (s AdapterState) IsValid() bool {
    switch s {
    case StateStarting, StateRunning, StateStopped, StatePaused, StateError:
        return true
    default:
        return false
    }
}

// ConnectionDetails 连接详情
type ConnectionDetails struct {
    Connected          bool      `json:"connected"`
    RemoteAddress      string    `json:"remoteAddress"`
    ConnectTime        time.Time `json:"connectTime"`
    LastHeartbeatTime  time.Time `json:"lastHeartbeatTime"`
}

// Statistics 统计信息
type Statistics struct {
    TotalMessagesReceived   int64   `json:"totalMessagesReceived"`
    TotalMessagesSent       int64   `json:"totalMessagesSent"`
    TotalErrors             int64   `json:"totalErrors"`
    TotalBytesReceived      int64   `json:"totalBytesReceived"`
    TotalBytesSent          int64   `json:"totalBytesSent"`
    AverageProcessingTime   float64 `json:"averageProcessingTime"`
}

// IncrementReceived 增加接收消息计数
func (s *Statistics) IncrementReceived(bytes int64) {
    s.TotalMessagesReceived++
    s.TotalBytesReceived += bytes
}

// IncrementSent 增加发送消息计数
func (s *Statistics) IncrementSent(bytes int64) {
    s.TotalMessagesSent++
    s.TotalBytesSent += bytes
}

// IncrementError 增加错误计数
func (s *Statistics) IncrementError() {
    s.TotalErrors++
}

// UpdateAverageProcessingTime 更新平均处理时间
func (s *Statistics) UpdateAverageProcessingTime(duration float64) {
    // 指数移动平均
    if s.AverageProcessingTime == 0 {
        s.AverageProcessingTime = duration
    } else {
        s.AverageProcessingTime = 0.9*s.AverageProcessingTime + 0.1*duration
    }
}

// ErrorInfo 错误信息
type ErrorInfo struct {
    ErrorCode   string    `json:"errorCode"`
    ErrorMessage string   `json:"errorMessage"`
    ErrorTime   time.Time `json:"errorTime"`
    StackTrace  string    `json:"stackTrace"`
}

// NewAdapterStatus 创建新的适配器状态
func NewAdapterStatus(adapterID, adapterType string) *AdapterStatus {
    return &AdapterStatus{
        AdapterID:      adapterID,
        AdapterType:    adapterType,
        State:         StateStarting,
        LastUpdateTime: time.Now(),
        Statistics:     &Statistics{},
    }
}

// SetState 设置状态并更新时间
func (a *AdapterStatus) SetState(state AdapterState) {
    a.State = state
    a.LastUpdateTime = time.Now()
}

// SetError 设置错误信息
func (a *AdapterStatus) SetError(errorCode, errorMessage, stackTrace string) {
    a.Error = &ErrorInfo{
        ErrorCode:    errorCode,
        ErrorMessage: errorMessage,
        ErrorTime:    time.Now(),
        StackTrace:   stackTrace,
    }
    a.State = StateError
    a.LastUpdateTime = time.Now()
}

// ClearError 清除错误信息
func (a *AdapterStatus) ClearError() {
    a.Error = nil
    if a.State == StateError {
        a.State = StateRunning
    }
}
```

### 14.6 数据模型使用示例

#### 14.6.1 创建解析消息

```go
package main

import (
    "iot-proxy/internal/model"
)

func main() {
    // 创建JSON消息体
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "humidity":    60,
        "deviceId":    "sensor-001",
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        SetFormat("application/json").
        Build()

    // 创建ParsedMessage
    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        AddMetadata("clientId", "sensor-001").
        AddMetadata("qos", "1").
        SetPayload(payload).
        SetQoS(model.QoSAtLeastOnce).
        SetTopic("sensor/temperature").
        AddTag("deviceType", "temperatureSensor").
        AddTag("location", "building1").
        Build()
}
```

#### 14.6.2 转换消息

```go
// 从ParsedMessage创建TransformedMessage
transformed := model.BuildTransformedMessage(
    message.GetMessageID(),
    "KAFKA",
    "kafka-output-1",
    message.GetPayload().GetJSONData(),
    model.TargetFormatJSON,
    model.WithTargetTopic("iot.events"),
    model.WithProperty("partitionKey", message.GetSourceID()),
    model.WithEncryptionInfo(model.NewEncryptionInfoBuilder().
        SetAlgorithm("AES").
        SetKeyID("key-001").
        SetEncrypted(true).
        Build()),
)
```

#### 14.6.3 配置使用

```go
// 创建源适配器配置
sourceConfig := &model.SourceConfig{
    ID:   "mqtt-input-1",
    Name: "MQTT传感器数据输入",
    Type: "SOURCE",
    Protocol: "MQTT",
    Enabled: true,
    Connection: map[string]interface{}{
        "broker":       "tcp://broker.emqx.io:1883",
        "clientId":     "iot-proxy-001",
        "cleanSession": true,
    },
    Subscription: &model.SubscriptionConfig{
        Topics: []string{"sensor/#", "device/#"},
        QoS:    1,
    },
}

// 创建路由配置
routeConfig := &model.RouteConfig{
    ID:       "route-1",
    Name:     "传感器数据转发",
    From:     "mqtt-input-1",
    To:       []string{"kafka-output-1", "influxdb-output-1"},
    Priority: 0,
    Enabled:  true,
    Filter: &model.FilterConfig{
        Topics: []string{"sensor/temperature", "sensor/humidity"},
    },
    Transform: &model.TransformConfig{
        Type: "FIELD_MAPPING",
        Mappings: map[string]interface{}{
            "device_id":  "$.deviceId",
            "temp_value": "$.temperature",
            "timestamp":  "$.timestamp",
        },
    },
}
```

---

## 15. Go模块和构建配置

### 15.1 项目结构

IoT协议代理采用Go语言开发，使用标准Go模块管理依赖。项目结构如下：

```
iot-protocol-proxy-go/
├── cmd/
│   └── proxy/           # 主应用入口
│       └── main.go
├── internal/            # 私有应用代码
│   ├── config/          # 配置管理
│   ├── core/            # 核心业务逻辑
│   ├── adapter/         # 协议适配器
│   ├── transformer/     # 数据转换器
│   ├── router/          # 消息路由器
│   └── plugin/          # 插件管理
├── pkg/                 # 公共库
│   ├── logger/          # 日志封装
│   ├── model/           # 数据模型
│   └── errors/          # 错误处理
├── plugins/             # 内置插件
│   ├── mqtt/
│   ├── kafka/
│   └── modbus/
├── config/              # 配置文件
│   ├── iot-proxy.yaml
│   └── plugins.yaml
├── build/               # 构建脚本
│   └── build.sh
├── deployments/         # 部署配置
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── docker-compose.yml
│   └── systemd/
│       └── iot-proxy.service
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

### 15.2 go.mod 模块定义

```go
module github.com/paladin/iot-protocol-proxy

go 1.22

require (
    github.com/eclipse/paho.mqtt.golang v1.4.3
    github.com/gin-gonic/gin v1.9.1
    github.com/gorilla/websocket v1.5.1
    go.uber.org/zap v1.26.0
    gopkg.in/yaml.v3 v3.0.1
)
```

### 15.3 构建命令

```bash
# 编译
go build -o bin/iot-proxy ./cmd/proxy

# 交叉编译
GOOS=linux GOARCH=amd64 go build -o bin/iot-proxy-linux ./cmd/proxy
GOOS=windows GOARCH=amd64 go build -o bin/iot-proxy.exe ./cmd/proxy

# 运行
./bin/iot-proxy --config=./config/iot-proxy.yaml

# 使用Makefile
make build    # 编译
make test     # 运行测试
make run      # 运行应用
make docker   # 构建Docker镜像
```

### 15.4 依赖管理

```bash
# 添加依赖
go get github.com/example/package

# 更新依赖
go get -u ./...
go mod tidy

# 查看依赖
go list -m all
```

---

## 16. Go应用启动类

### 16.1 主启动类 (main.go)

```go
// Package main 提供IoT协议代理的入口点
package main

import (
    "context"
    "flag"
    "fmt"
    "os"
    "os/signal"
    "runtime"
    "syscall"

    "iot-proxy/internal/config"
    "iot-proxy/internal/core"
    "iot-proxy/internal/adapter"
    "iot-proxy/pkg/logger"

    "go.uber.org/zap"
)

// Version 应用版本信息
var (
    Version   = "1.0.0"
    BuildTime = "2026-01-15"
    GitCommit = "unknown"
)

var (
    configPath string
    version    bool
)

func init() {
    flag.StringVar(&configPath, "config", "./config/iot-proxy.yaml", "配置文件路径")
    flag.BoolVar(&version, "version", false, "显示版本信息")
}

/**
 * IoT协议代理主启动函数
 *
 * 应用特性：
 *   - 零依赖：无需数据库，纯YAML配置
 *   - 协程池：使用Go协程实现高并发处理
 *   - 监控支持：内置Prometheus指标和健康检查
 *   - 优雅关闭：支持信号处理和资源清理
 *
 * @author IoT Proxy Team
 * @version 1.0.0
 */
func main() {
    flag.Parse()

    if version {
        printVersion()
        os.Exit(0)
    }

    // 初始化日志
    log := initLogger()
    defer log.Sync()

    // 加载配置
    cfg, err := config.Load(configPath)
    if err != nil {
        log.Fatal("加载配置失败", zap.Error(err))
    }

    // 创建上下文
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    // 初始化核心组件
    app, err := core.NewApplication(cfg, log)
    if err != nil {
        log.Fatal("初始化应用失败", zap.Error(err))
    }

    // 启动应用
    if err := app.Start(ctx); err != nil {
        log.Fatal("启动应用失败", zap.Error(err))
    }

    // 等待退出信号
    waitForSignal()

    // 优雅关闭
    if err := app.Shutdown(ctx); err != nil {
        log.Error("关闭应用失败", zap.Error(err))
    }

    log.Info("IoT协议代理已退出")
}

func printVersion() {
    fmt.Printf("IoT Protocol Proxy | Version: %s | Go: %s\n", Version, runtime.Version())
}

func initLogger() *zap.Logger {
    logger, err := zap.NewProduction()
    if err != nil {
        panic(err)
    }
    return logger
}

func waitForSignal() {
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    <-sigChan
}
```

### 16.2 核心组件

#### 16.2.1 应用核心结构

```go
package core

import (
    "context"
    "fmt"
    "sync"

    "iot-proxy/internal/adapter"
    "iot-proxy/internal/config"
    "iot-proxy/internal/plugin"
    "iot-proxy/internal/router"

    "go.uber.org/zap"
)

// Application IoT协议代理应用核心
type Application struct {
    config     *config.ApplicationConfig
    logger     *zap.Logger
    adapterMgr *adapter.Manager
    router     *router.MessageRouter
    pluginMgr  *plugin.Manager
    mu         sync.RWMutex
    started    bool
}

// NewApplication 创建新应用实例
func NewApplication(cfg *config.ApplicationConfig, logger *zap.Logger) (*Application, error) {
    app := &Application{
        config: cfg,
        logger: logger,
    }

    // 初始化插件管理器
    app.pluginMgr = plugin.NewManager(cfg.Plugins, logger)

    // 初始化适配器管理器
    app.adapterMgr = adapter.NewManager(cfg, logger)

    // 初始化消息路由器
    app.router = router.NewMessageRouter(cfg.Routes, logger)

    return app, nil
}

// Start 启动应用
func (a *Application) Start(ctx context.Context) error {
    a.mu.Lock()
    defer a.mu.Unlock()

    if a.started {
        return fmt.Errorf("application already started")
    }

    // 加载插件
    if err := a.pluginMgr.LoadPlugins(); err != nil {
        return fmt.Errorf("failed to load plugins: %w", err)
    }

    // 启动适配器
    if err := a.adapterMgr.Start(ctx); err != nil {
        return fmt.Errorf("failed to start adapters: %w", err)
    }

    // 启动路由器
    if err := a.router.Start(ctx); err != nil {
        return fmt.Errorf("failed to start router: %w", err)
    }

    a.started = true
    a.logger.Info("IoT Protocol Proxy started successfully")
    return nil
}

// Shutdown 关闭应用
func (a *Application) Shutdown(ctx context.Context) error {
    a.mu.Lock()
    defer a.mu.Unlock()

    if !a.started {
        return nil
    }

    // 停止路由器
    if err := a.router.Stop(ctx); err != nil {
        a.logger.Error("Failed to stop router", zap.Error(err))
    }

    // 停止适配器
    if err := a.adapterMgr.Stop(ctx); err != nil {
        a.logger.Error("Failed to stop adapters", zap.Error(err))
    }

    // 卸载插件
    if err := a.pluginMgr.UnloadPlugins(); err != nil {
        a.logger.Error("Failed to unload plugins", zap.Error(err))
    }

    a.started = false
    a.logger.Info("IoT Protocol Proxy shutdown complete")
    return nil
}

// GetStatus 获取应用状态
func (a *Application) GetStatus() map[string]interface{} {
    a.mu.RLock()
    defer a.mu.RUnlock()

    return map[string]interface{}{
        "started":  a.started,
        "adapters": a.adapterMgr.GetStatus(),
        "plugins":  a.pluginMgr.GetStatus(),
        "router":   a.router.GetStatus(),
    }
}
```

---

## 17. 测试策略

### 17.1 测试层次

IoT协议代理采用分层测试策略，确保系统质量和可靠性。

```
┌─────────────────────────────────────────────────────────┐
│                    E2E Tests                            │
│              (端到端集成测试 - 少量)                      │
└─────────────────────────────────────────────────────────┘
                           ↑
┌─────────────────────────────────────────────────────────┐
│              Integration Tests                          │
│           (集成测试 - 适配器集成)                         │
└─────────────────────────────────────────────────────────┘
                           ↑
┌─────────────────────────────────────────────────────────┐
│                Unit Tests                               │
│         (单元测试 - 高覆盖率 >80%)                       │
└─────────────────────────────────────────────────────────┘
```

### 17.2 单元测试

#### 17.2.1 测试原则

- **快速执行**：单元测试应在秒级完成
- **独立运行**：测试之间无依赖，可并行执行
- **可重复性**：多次运行结果一致
- **覆盖率目标**：核心模块 >80%，整体 >70%
- **命名规范**：`{filename}_test.go`

#### 17.2.2 数据模型单元测试

```go
package model_test

import (
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/core/model"
    "github.com/stretchr/testify/assert"
)

// TestParsedMessageBuilder 测试使用Builder创建ParsedMessage
func TestParsedMessageBuilder(t *testing.T) {
    // Given
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "deviceId":    "sensor-001",
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        SetFormat("application/json").
        Build()

    // When
    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/temperature").
        SetQoS(model.QoSAtLeastOnce).
        Build()

    // Then
    assert.NotEmpty(t, message.MessageID)
    assert.Equal(t, "MQTT_CLIENT", message.SourceType)
    assert.Equal(t, "mqtt-input-1", message.SourceID)
    assert.Equal(t, model.ProtocolTypeMQTT, message.Protocol)
    assert.Equal(t, "sensor/temperature", message.Topic)
    assert.Equal(t, model.QoSAtLeastOnce, message.QoS)
}

// TestParsedMessageRequiredFields 测试验证必填字段
func TestParsedMessageRequiredFields(t *testing.T) {
    // Given - 缺少必填字段
    builder := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT")

    // When & Then
    message := builder.Build()
    assert.Empty(t, message.MessageID)
}

// TestParsedMessageMetadata 测试元数据操作
func TestParsedMessageMetadata(t *testing.T) {
    // Given
    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{}).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-1").
        SetProtocol(model.ProtocolTypeMQTT).
        AddMetadata("clientId", "sensor-001").
        SetPayload(payload).
        Build()

    // When & Then
    val, ok := message.Metadata["clientId"]
    assert.True(t, ok)
    assert.Equal(t, "sensor-001", val)

    _, ok = message.Metadata["nonExistent"]
    assert.False(t, ok)
}

// TestParsedMessageTags 测试标签操作
func TestParsedMessageTags(t *testing.T) {
    // Given
    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"test": "data"}).
        Build()

    original := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        Build()

    originalID := original.MessageID

    // When
    modified := original.WithTag("location", "building1")

    // Then
    assert.Equal(t, originalID, modified.MessageID)
    assert.NotEqual(t, &original, &modified)
    _, ok := modified.Tags["location"]
    assert.True(t, ok)
    _, ok = original.Tags["location"]
    assert.False(t, ok)
}
```

#### 17.2.3 消息路由单元测试

```go
package router_test

import (
    "context"
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/core/model"
    "github.com/paladin/iot-protocol-proxy/internal/core/router"
    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

// TestMessageRouter_RouteToSingleTarget 测试成功路由消息到单个目标
func TestMessageRouter_RouteToSingleTarget(t *testing.T) {
    // Given
    cfg := &config.RouteConfig{
        ID:     "route-1",
        From:   "mqtt-input-1",
        To:     []string{"kafka-output-1"},
        Enabled: true,
    }

    r := router.NewMessageRouter([]*config.RouteConfig{cfg}, nil)

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/temperature").
        Build()

    // When
    targets := r.FindTargets(message)

    // Then
    assert.Len(t, targets, 1)
    assert.Equal(t, "kafka-output-1", targets[0])
}

// TestMessageRouter_RouteToMultipleTargets 测试成功路由消息到多个目标
func TestMessageRouter_RouteToMultipleTargets(t *testing.T) {
    // Given
    cfg := &config.RouteConfig{
        ID:      "route-1",
        From:    "mqtt-input-1",
        To:      []string{"kafka-output-1", "influxdb-output-1"},
        Enabled: true,
    }

    r := router.NewMessageRouter([]*config.RouteConfig{cfg}, nil)

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/temperature").
        Build()

    // When
    targets := r.FindTargets(message)

    // Then
    assert.Len(t, targets, 2)
    assert.Contains(t, targets, "kafka-output-1")
    assert.Contains(t, targets, "influxdb-output-1")
}

// TestMessageRouter_DisabledRoute 测试禁用路由不生效
func TestMessageRouter_DisabledRoute(t *testing.T) {
    // Given
    cfg := &config.RouteConfig{
        ID:      "route-1",
        From:    "mqtt-input-1",
        To:      []string{"kafka-output-1"},
        Enabled: false,
    }

    r := router.NewMessageRouter([]*config.RouteConfig{cfg}, nil)

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/temperature").
        Build()

    // When
    targets := r.FindTargets(message)

    // Then
    assert.Len(t, targets, 0)
}

// TestMessageRouter_TopicFilter 测试主题过滤器
func TestMessageRouter_TopicFilter(t *testing.T) {
    // Given
    cfg := &config.RouteConfig{
        ID:        "route-1",
        From:      "mqtt-input-1",
        To:        []string{"kafka-output-1"},
        Enabled:   true,
        TopicFilter: "sensor/+/temperature",
    }

    r := router.NewMessageRouter([]*config.RouteConfig{cfg}, nil)

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    // 匹配的主题
    matchingMsg := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/room1/temperature").
        Build()

    // 不匹配的主题
    nonMatchingMsg := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        SetTopic("sensor/room1/humidity").
        Build()

    // When - 匹配主题
    targets1 := r.FindTargets(matchingMsg)

    // When - 不匹配主题
    targets2 := r.FindTargets(nonMatchingMsg)

    // Then
    assert.Len(t, targets1, 1)
    assert.Len(t, targets2, 0)
}
```

#### 17.2.4 配置加载单元测试

```go
package config_test

import (
    "os"
    "path/filepath"
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

// TestLoadConfig_Success 测试成功加载YAML配置文件
func TestLoadConfig_Success(t *testing.T) {
    // Given
    yamlContent := `
version: "1.0"
server:
  host: "0.0.0.0"
  port: 8080
sources:
  - id: "mqtt-input-1"
    type: "MQTT_CLIENT"
    protocol: "MQTT"
    enabled: true
    connection:
      broker: "tcp://localhost:1883"
      clientId: "test-client"
sinks:
  - id: "kafka-output-1"
    type: "KAFKA_PRODUCER"
    protocol: "KAFKA"
    enabled: true
    connection:
      bootstrapServers: "localhost:9092"
routes:
  - id: "route-1"
    from: "mqtt-input-1"
    to: ["kafka-output-1"]
    enabled: true
`

    // 创建临时配置文件
    tmpDir := t.TempDir()
    configPath := filepath.Join(tmpDir, "config.yaml")
    err := os.WriteFile(configPath, []byte(yamlContent), 0644)
    require.NoError(t, err)

    // When
    cfg, err := config.Load(configPath)

    // Then
    require.NoError(t, err)
    assert.NotNil(t, cfg)
    assert.Equal(t, "1.0", cfg.Version)
    assert.NotNil(t, cfg.Server)
    assert.Equal(t, "0.0.0.0", cfg.Server.Host)
    assert.Equal(t, 8080, cfg.Server.Port)
    assert.Len(t, cfg.Sources, 1)
    assert.Len(t, cfg.Sinks, 1)
    assert.Len(t, cfg.Routes, 1)
}

// TestLoadConfig_InvalidYAML 测试无效YAML格式
func TestLoadConfig_InvalidYAML(t *testing.T) {
    // Given
    invalidYAML := `
version: "1.0"
server:
  host: "0.0.0.0"
  port: [invalid
`

    // 创建临时配置文件
    tmpDir := t.TempDir()
    configPath := filepath.Join(tmpDir, "config.yaml")
    err := os.WriteFile(configPath, []byte(invalidYAML), 0644)
    require.NoError(t, err)

    // When
    cfg, err := config.Load(configPath)

    // Then
    assert.Error(t, err)
    assert.Nil(t, cfg)
}

// TestLoadConfig_FileNotFound 测试配置文件不存在
func TestLoadConfig_FileNotFound(t *testing.T) {
    // When
    cfg, err := config.Load("/nonexistent/config.yaml")

    // Then
    assert.Error(t, err)
    assert.Nil(t, cfg)
}

// TestValidateConfig 测试配置验证
func TestValidateConfig(t *testing.T) {
    // Given - 缺少必需字段
    invalidCfg := &config.ApplicationConfig{
        Version: "1.0",
        // 缺少 server 配置
    }

    // When
    err := config.Validate(invalidCfg)

    // Then
    assert.Error(t, err)
}

// TestLoadConfig_Defaults 测试默认值
func TestLoadConfig_Defaults(t *testing.T) {
    // Given - 最小化配置
    minimalYAML := `
version: "1.0"
server:
  port: 8080
`

    // 创建临时配置文件
    tmpDir := t.TempDir()
    configPath := filepath.Join(tmpDir, "config.yaml")
    err := os.WriteFile(configPath, []byte(minimalYAML), 0644)
    require.NoError(t, err)

    // When
    cfg, err := config.Load(configPath)

    // Then
    require.NoError(t, err)
    assert.Equal(t, "0.0.0.0", cfg.Server.Host)  // 默认值
}
```

### 17.3 集成测试

#### 17.3.1 适配器集成测试

```go
package integration_test

import (
    "context"
    "testing"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/adapter"
    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/core/model"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
    "github.com/testcontainers/testcontainers-go"
    "github.com/testcontainers/testcontainers-go/wait"
)

// TestMqttAdapter_ConnectAndSubscribe 测试连接到MQTT Broker并订阅消息
func TestMqttAdapter_ConnectAndSubscribe(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping integration test")
    }

    // Given - 启动MQTT容器
    ctx := context.Background()
    req := testcontainers.ContainerRequest{
        Image:        "eclipse-mosquitto:2.0.15",
        ExposedPorts: []string{"1883"},
        WaitingFor:   wait.ForLog("mosquitto version 2.0.15"),
    }

    mosquittoContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
        ContainerRequest: req,
        Started:          true,
    })
    require.NoError(t, err)
    defer mosquittoContainer.Terminate(ctx)

    host, err := mosquittoContainer.Host(ctx)
    require.NoError(t, err)

    port, err := mosquittoContainer.MappedPort(ctx, "1883")
    require.NoError(t, err)

    broker := "tcp://" + host + ":" + port.Port()

    // 创建MQTT适配器配置
    cfg := &config.SourceConfig{
        ID:       "mqtt-input-1",
        Type:     "MQTT_CLIENT",
        Protocol: "MQTT",
        Enabled:  true,
        Connection: map[string]interface{}{
            "broker":  broker,
            "clientId": "test-client",
        },
        Subscription: &config.SubscriptionConfig{
            Topics: []string{"sensor/#"},
            QoS:    1,
        },
    }

    mqttAdapter := adapter.NewMQTTAdapter(cfg, nil)

    // When - 启动适配器
    adapterCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    err = mqttAdapter.Start(adapterCtx)
    require.NoError(t, err)

    // Then - 验证连接状态
    status := mqttAdapter.GetStatus()
    assert.True(t, status["running"].(bool))

    // Cleanup
    err = mqttAdapter.Stop(adapterCtx)
    assert.NoError(t, err)
}

// TestMqttAdapter_SendAndReceive 测试发送和接收消息
func TestMqttAdapter_SendAndReceive(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping integration test")
    }

    // Given - 启动MQTT容器
    ctx := context.Background()
    req := testcontainers.ContainerRequest{
        Image:        "eclipse-mosquitto:2.0.15",
        ExposedPorts: []string{"1883"},
        WaitingFor:   wait.ForLog("mosquitto version 2.0.15"),
    }

    mosquittoContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
        ContainerRequest: req,
        Started:          true,
    })
    require.NoError(t, err)
    defer mosquittoContainer.Terminate(ctx)

    host, err := mosquittoContainer.Host(ctx)
    require.NoError(t, err)

    port, err := mosquittoContainer.MappedPort(ctx, "1883")
    require.NoError(t, err)

    broker := "tcp://" + host + ":" + port.Port()

    // 创建订阅者适配器
    subCfg := &config.SourceConfig{
        ID:       "mqtt-sub",
        Type:     "MQTT_CLIENT",
        Protocol: "MQTT",
        Connection: map[string]interface{}{
            "broker":   broker,
            "clientId": "test-subscriber",
        },
        Subscription: &config.SubscriptionConfig{
            Topics: []string{"test/topic"},
            QoS:    1,
        },
    }

    subscriber := adapter.NewMQTTAdapter(subCfg, nil)

    // 创建发布者适配器
    pubCfg := &config.SinkConfig{
        ID:       "mqtt-pub",
        Type:     "MQTT_PRODUCER",
        Protocol: "MQTT",
        Connection: map[string]interface{}{
            "broker":   broker,
            "clientId": "test-publisher",
        },
    }

    publisher := adapter.NewMQTTPublisher(pubCfg, nil)

    // 启动订阅者和发布者
    adapterCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    err = subscriber.Start(adapterCtx)
    require.NoError(t, err)

    // 创建消息通道用于接收
    messageChan := make(chan *model.ParsedMessage, 10)
    subscriber.SetMessageHandler(func(msg *model.ParsedMessage) {
        messageChan <- msg
    })

    err = publisher.Start(adapterCtx)
    require.NoError(t, err)

    // When - 发送消息
    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    transformedMsg := model.NewTransformedMessageBuilder().
        SetTargetTopic("test/topic").
        SetPayload(payload).
        Build()

    err = publisher.Send(adapterCtx, transformedMsg)
    require.NoError(t, err)

    // Then - 接收并验证消息
    select {
    case receivedMsg := <-messageChan:
        assert.NotNil(t, receivedMsg)
        assert.Equal(t, "test/topic", receivedMsg.Topic)
    case <-time.After(5 * time.Second):
        t.Fatal("timeout waiting for message")
    }
}
```

#### 17.3.2 Kafka集成测试

```go
package integration_test

import (
    "context"
    "testing"
    "time"

    "github.com/paladin/iot-protocol-proxy/internal/adapter"
    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/paladin/iot-protocol-proxy/internal/core/model"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
    "github.com/testcontainers/testcontainers-go"
    "github.com/testcontainers/testcontainers-go/wait"
)

// TestKafkaAdapter_ProducerSendMessage 测试Kafka生产者发送消息
func TestKafkaAdapter_ProducerSendMessage(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping integration test")
    }

    // Given - 启动Kafka容器
    ctx := context.Background()
    req := testcontainers.ContainerRequest{
        Image:        "confluentinc/cp-kafka:7.5.0",
        ExposedPorts: []string{"9093"},
        Env: map[string]string{
            "KAFKA_ZOOKEEPER_CONNECT": "zookeeper:2181",
            "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:9092",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        },
        WaitingFor: wait.ForLog("Recorded new controller"),
    }

    kafkaContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
        ContainerRequest: req,
        Started:          true,
    })
    require.NoError(t, err)
    defer kafkaContainer.Terminate(ctx)

    host, err := kafkaContainer.Host(ctx)
    require.NoError(t, err)

    port, err := kafkaContainer.MappedPort(ctx, "9093")
    require.NoError(t, err)

    bootstrapServers := host + ":" + port.Port()

    // 创建Kafka生产者配置
    cfg := &config.SinkConfig{
        ID:       "kafka-output-1",
        Type:     "KAFKA_PRODUCER",
        Protocol: "KAFKA",
        Enabled:  true,
        Connection: map[string]interface{}{
            "bootstrapServers": bootstrapServers,
            "topic":           "test-topic",
        },
    }

    producer := adapter.NewKafkaProducer(cfg, nil)

    // When - 启动生产者
    adapterCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    err = producer.Start(adapterCtx)
    require.NoError(t, err)

    // 发送测试消息
    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(map[string]interface{}{"temp": 25.5}).
        Build()

    message := model.NewTransformedMessageBuilder().
        SetTargetTopic("test-topic").
        SetPayload(payload).
        Build()

    err = producer.Send(adapterCtx, message)
    require.NoError(t, err)

    // Then - 验证发送成功
    status := producer.GetStatus()
    assert.True(t, status["running"].(bool))

    // Cleanup
    err = producer.Stop(adapterCtx)
    assert.NoError(t, err)
}

// TestKafkaAdapter_ConsumerReceiveMessage 测试Kafka消费者接收消息
func TestKafkaAdapter_ConsumerReceiveMessage(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping integration test")
    }

    // Given - 启动Kafka容器
    ctx := context.Background()
    req := testcontainers.ContainerRequest{
        Image:        "confluentinc/cp-kafka:7.5.0",
        ExposedPorts: []string{"9093"},
        Env: map[string]string{
            "KAFKA_ZOOKEEPER_CONNECT": "zookeeper:2181",
            "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:9092",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        },
        WaitingFor: wait.ForLog("Recorded new controller"),
    }

    kafkaContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
        ContainerRequest: req,
        Started:          true,
    })
    require.NoError(t, err)
    defer kafkaContainer.Terminate(ctx)

    host, err := kafkaContainer.Host(ctx)
    require.NoError(t, err)

    port, err := kafkaContainer.MappedPort(ctx, "9093")
    require.NoError(t, err)

    bootstrapServers := host + ":" + port.Port()

    // 创建Kafka消费者配置
    cfg := &config.SourceConfig{
        ID:       "kafka-input-1",
        Type:     "KAFKA_CONSUMER",
        Protocol: "KAFKA",
        Enabled:  true,
        Connection: map[string]interface{}{
            "bootstrapServers": bootstrapServers,
            "topics":          []string{"test-topic"},
            "groupId":         "test-group",
        },
    }

    consumer := adapter.NewKafkaConsumer(cfg, nil)

    // When - 启动消费者
    adapterCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    err = consumer.Start(adapterCtx)
    require.NoError(t, err)

    // 创建消息通道
    messageChan := make(chan *model.ParsedMessage, 10)
    consumer.SetMessageHandler(func(msg *model.ParsedMessage) {
        messageChan <- msg
    })

    // Then - 验证消费者运行状态
    status := consumer.GetStatus()
    assert.True(t, status["running"].(bool))

    // Cleanup
    err = consumer.Stop(adapterCtx)
    assert.NoError(t, err)
}
```

### 17.4 测试配置

#### 17.4.1 Go测试配置

```go
// _test.go 文件命名规范
// 单元测试文件：*_test.go
// 集成测试文件：*_integration_test.go
// 基准测试文件：*_benchmark_test.go

// build tags用于区分测试类型
//go:build unit

package config_test

import (
    "os"
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
)

func TestLoadConfig(t *testing.T) {
    // 测试代码...
}

// === Makefile测试配置 ===
# Makefile
.PHONY: test test-unit test-integration test-coverage test-race

# 运行所有测试
test: test-unit test-integration

# 运行单元测试（短测试）
test-unit:
    go test -short -v -count=1 ./...

# 运行集成测试
test-integration:
    go test -v -tags=integration ./...

# 运行测试并生成覆盖率报告
test-coverage:
    go test -v -coverprofile=coverage.out -covermode=atomic ./...
    go tool cover -html=coverage.out -o coverage.html

# 运行竞态检测
test-race:
    go test -race -short ./...

# 基准测试
bench:
    go test -bench=. -benchmem ./...
```

#### 17.4.2 Go Test Main配置

```go
// 文件：testdata/setup_test.go
package testdata

import (
    "os"
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/config"
    "go.uber.org/zap"
)

var (
    TestLogger *zap.Logger
    TestConfig *config.ApplicationConfig
)

func TestMain(m *testing.M) {
    // 测试前设置
    TestLogger, _ = zap.NewDevelopment()
    defer TestLogger.Sync()

    // 加载测试配置
    TestConfig, _ = config.Load("./testdata/config.yaml")

    // 运行测试
    code := m.Run()

    // 测试后清理
    os.Exit(code)
}
```

### 17.5 测试覆盖率

#### 17.5.1 覆盖率配置

```bash
# 生成覆盖率报告
go test -coverprofile=coverage.out -covermode=atomic ./...

# 查看覆盖率
go tool cover -func=coverage.out | grep total

# 生成HTML报告
go tool cover -html=coverage.out -o coverage.html

# 在CI环境中检查覆盖率阈值
go test -coverprofile=coverage.out ./...
coverage=$$(go tool cover -func=coverage.out | grep total | awk '{print $$3}' | sed 's/%//')
if [ $$(echo "$$coverage < 80" | bc) -eq 1 ]; then
    echo "Coverage $$coverage% is below 80% threshold"
    exit 1
fi
```

#### 17.5.2 覆盖率目标

| 模块 | 指令覆盖率 | 分支覆盖率 | 说明 |
|------|-----------|-----------|------|
| iot-proxy-core | >80% | >75% | 核心模块高覆盖率 |
| iot-proxy-adapter-* | >70% | >65% | 适配器模块 |
| iot-proxy-app | >60% | >60% | 应用启动类 |

### 17.6 性能测试

#### 17.6.1 Go基准测试

```go
// 文件：model_benchmark_test.go
//go:build !integration

package model_test

import (
    "testing"

    "github.com/paladin/iot-protocol-proxy/internal/core/model"
)

// BenchmarkParsedMessageBuilder 测试消息构建性能
func BenchmarkParsedMessageBuilder(b *testing.B) {
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "humidity":    60,
        "deviceId":    "sensor-001",
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        Build()

    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        message := model.NewParsedMessageBuilder().
            SetSourceType("MQTT_CLIENT").
            SetSourceID("mqtt-input-1").
            SetProtocol(model.ProtocolTypeMQTT).
            SetPayload(payload).
            SetQoS(model.QoSAtLeastOnce).
            Build()

        _ = message.MessageID
    }
}

// BenchmarkMessageSerialization 测试消息序列化性能
func BenchmarkMessageSerialization(b *testing.B) {
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "humidity":    60,
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        Build()

    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        data, _ := message.Payload.Serialize()
        _ = data
    }
}

// BenchmarkMessageDeserialization 测试消息反序列化性能
func BenchmarkMessageDeserialization(b *testing.B) {
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "humidity":    60,
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        Build()

    message := model.NewParsedMessageBuilder().
        SetSourceType("MQTT_CLIENT").
        SetSourceID("mqtt-input-1").
        SetProtocol(model.ProtocolTypeMQTT).
        SetPayload(payload).
        Build()

    serialized, _ := message.Payload.Serialize()

    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        newPayload, _ := model.DeserializeMessage(serialized)
        _ = newPayload
    }
}

// BenchmarkParallelMessageBuilder 测试并行消息构建
func BenchmarkParallelMessageBuilder(b *testing.B) {
    jsonData := map[string]interface{}{
        "temperature": 25.5,
        "humidity":    60,
    }

    payload := model.NewMessageBuilder().
        SetDataType(model.DataTypeJSON).
        SetJSONData(jsonData).
        Build()

    b.ResetTimer()
    b.RunParallel(func(pb *testing.PB) {
        for pb.Next() {
            message := model.NewParsedMessageBuilder().
                SetSourceType("MQTT_CLIENT").
                SetSourceID("mqtt-input-1").
                SetProtocol(model.ProtocolTypeMQTT).
                SetPayload(payload).
                Build()

            _ = message.MessageID
        }
    })
}
```

### 17.7 测试命令速查

```bash
# 运行所有单元测试
go test ./...

# 运行指定测试文件
go test -v ./internal/core/model

# 运行指定测试函数
go test -v -run TestParsedMessageBuilder ./internal/core/model

# 运行所有集成测试
go test -v -tags=integration ./...

# 生成测试覆盖率报告
go test -coverprofile=coverage.out -covermode=atomic ./...
go tool cover -html=coverage.out -o coverage.html

# 查看覆盖率
go tool cover -func=coverage.out | grep total

# 运行基准测试
go test -bench=. -benchmem ./...

# 运行指定基准测试
go test -bench=BenchmarkParsedMessageBuilder -benchmem ./internal/core/model

# 运行竞态检测
go test -race -short ./...

# 跳过测试快速编译
go build -o /dev/null ./...

# 快速反馈（失败即停）
go test -failfast ./...

# 详细输出
go test -v ./...

# 计数运行（禁用缓存）
go test -count=1 ./...

# 超时设置
go test -timeout=30s ./...

# 并行测试
go test -parallel=4 ./...
```

---

## 18. 开发环境搭建指南

### 18.1 前置要求

#### 18.1.1 必需软件

| 软件 | 版本要求 | 用途 | 下载地址 |
|------|---------|------|----------|
| Go | 1.22+ | Go语言开发环境 | https://go.dev/dl/ |
| Git | 2.30+ | 版本控制 | https://git-scm.com/downloads |
| Docker | 20.10+ | 容器化(集成测试) | https://www.docker.com/products/docker-desktop |

#### 18.1.2 可选软件

| 软件 | 版本要求 | 用途 |
|------|---------|------|
| GoLand | 2024.1+ | 推荐IDE (JetBrains) |
| VS Code | 1.80+ | 轻量级IDE (配合Go扩展) |
| Postman | 最新版 | API测试 |
| Mosquitto | 2.0+ | MQTT测试Broker |

### 18.2 环境安装

#### 18.2.1 安装Go 1.22+

**macOS:**
```bash
# 使用Homebrew安装
brew install go

# 验证安装
go version
```

**Linux (Ubuntu/Debian):**
```bash
# 下载并安装Go
wget https://go.dev/dl/go1.22.0.linux-amd64.tar.gz
sudo tar -C /usr/local -xzf go1.22.0.linux-amd64.tar.gz

# 设置环境变量
echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
echo 'export GOPATH=$HOME/go' >> ~/.bashrc
echo 'export PATH=$PATH:$GOPATH/bin' >> ~/.bashrc
source ~/.bashrc

# 验证安装
go version
```

**Windows:**
1. 下载Go安装包：https://go.dev/dl/
2. 运行安装程序，按提示完成安装
3. 验证安装：
```cmd
go version
```

**Windows:**
1. 下载Go安装包：https://go.dev/dl/
2. 运行安装程序，按提示完成安装
3. 验证安装：
```cmd
go version
```

#### 18.2.3 安装Docker（可选，用于集成测试）

**macOS:**
```bash
brew install --cask docker
# 或下载 Docker Desktop for Mac
# https://www.docker.com/products/docker-desktop
```

**Linux:**
```bash
# Ubuntu/Debian
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
sudo usermod -aG docker $USER

# 验证安装
docker --version
docker run hello-world
```

**Windows:**
1. 下载Docker Desktop：https://www.docker.com/products/docker-desktop
2. 运行安装程序，按提示完成安装
3. 启用WSL 2功能（Windows 10/11）
4. 验证安装：
```cmd
docker --version
docker run hello-world
```

### 18.3 IDE配置

#### 18.3.1 IntelliJ IDEA配置

**1. 安装插件：**

打开 `Settings` → `Plugins`，安装以下插件：

- **Lombok Plugin** - Lombok支持
- **GitToolBox** - Git集成
- **Rainbow Brackets** - 彩虹括号
- **String Manipulation** - 字符串处理
- **Key Promoter X** - 快捷键提示

**2. 配置Go SDK：**

```
Settings → Go → GOROOT
→ 选择Go安装路径 (如: /usr/local/go)
```

**3. 配置GOPATH：**

```
Settings → Go → GOPATH
→ 设置GOPATH (如: /Users/username/go)
```

**4. 配置代码风格：**

导入项目代码风格配置：
```
Settings → Editor → Code Style → Go
→ Scheme: 选择 "Project"
```

**5. 配置Save Actions：**

```
Settings → Tools → Actions on Save
→ 勾选:
  ✓ Reformat code
  ✓ Optimize imports
  ✓ Arrange code
```

#### 18.3.2 VS Code配置

**1. 安装扩展：**

```bash
code --install-extension golang.go
```

**2. 配置settings.json：**

```json
{
  "go.useLanguageServer": true,
  "go.autocompleteUnimportedPackages": true,
  "go.goroot": "/usr/local/go",
  "go.gopath": "/Users/username/go",
  "files.encoding": "UTF-8",
  "editor.formatOnSave": true,
  "editor.codeActionsOnSave": {
    "source.organizeImports": "explicit"
  }
}
```

### 18.4 克隆项目

```bash
# 克隆仓库
git clone https://gitee.com/paladin024/iot-protocol-proxy-demo.git
cd iot-protocol-proxy-demo

# 查看项目结构
tree -L 2

# 或使用ls
ls -la
```

### 18.5 项目构建

```bash
# 下载依赖
go mod download

# 编译项目
go build -o bin/iot-proxy ./cmd/proxy

# 运行项目
go run ./cmd/proxy

# 交叉编译
GOOS=linux GOARCH=amd64 go build -o bin/iot-proxy-linux ./cmd/proxy
GOOS=windows GOARCH=amd64 go build -o bin/iot-proxy.exe ./cmd/proxy
GOOS=darwin GOARCH=amd64 go build -o bin/iot-proxy-mac ./cmd/proxy
```

### 18.6 配置文件准备

#### 18.6.1 创建配置目录

```bash
# 在项目根目录下创建config目录
mkdir -p config
mkdir -p plugins
mkdir -p logs
```

#### 18.6.2 创建默认配置文件

**config/iot-proxy.yaml:**

```yaml
version: "1.0"

# 输入适配器配置
inputs:
  - id: "mqtt-input-1"
    name: "MQTT传感器数据输入"
    type: "MQTT_CLIENT"
    protocol: "MQTT"
    enabled: true
    connection:
      broker: "tcp://broker.emqx.io:1883"
      clientId: "iot-proxy-${random.uuid}"
      cleanSession: true
      automaticReconnect: true
      connectionTimeout: 30
      keepAliveInterval: 60
    subscription:
      topics:
        - "sensor/#"
        - "device/#"
      qos: 1
    retry:
      enabled: true
      maxAttempts: 3
      initialInterval: 1000
      multiplier: 2.0
      maxInterval: 30000

# 输出适配器配置
outputs:
  - id: "kafka-output-1"
    name: "Kafka消息转发"
    type: "KAFKA_PRODUCER"
    protocol: "KAFKA"
    enabled: true
    connection:
      bootstrapServers: "localhost:9092"
      acks: "1"
      retries: 3
      lingerMs: 10
      batchSize: 16384
    send:
      topic: "iot.events"
    retry:
      enabled: true
      maxAttempts: 3
      initialInterval: 1000
      multiplier: 2.0

  - id: "log-output-1"
    name: "日志输出"
    type: "LOG_SINK"
    protocol: "LOG"
    enabled: true

# 路由配置
routes:
  - id: "route-1"
    name: "传感器数据转发到Kafka"
    enabled: true
    from: "mqtt-input-1"
    to:
      - "kafka-output-1"
      - "log-output-1"
    priority: 0
    filter:
      topics:
        - "sensor/temperature"
        - "sensor/humidity"
    transform:
      type: "FIELD_MAPPING"
      mappings:
        device_id: "$.deviceId"
        timestamp: "$.timestamp"
        metric_name: "$.topic"
        metric_value: "$.value"
    encryption:
      enabled: false

# 全局配置
global:
  # 线程池配置
  threadPool:
    coreSize: 8
    maxSize: 200
    queueCapacity: 10000
    keepAliveSeconds: 60

  # 消息处理配置
  messageProcessing:
    maxConcurrentMessages: 10000
    processingTimeout: 30000
    backpressureEnabled: true
    backpressureThreshold: 0.8

  # 磁盘保护
  diskProtection:
    enabled: true
    checkInterval: 60000
    diskUsageThreshold: 0.9
    action: "DROP_OLDEST"

  # 监控配置
  monitoring:
    prometheusEnabled: true
    metricsExportInterval: 60
    healthCheckInterval: 30

# 插件配置
plugins:
  directory: "plugins"
  autoLoad: true
  reloadInterval: 60000
```

### 18.7 启动应用

#### 18.7.1 Go命令启动

```bash
# 开发环境启动
go run ./cmd/proxy

# 指定配置文件启动
go run ./cmd/proxy --config=./config/iot-proxy.yaml

# 调试模式启动
dlv debug ./cmd/proxy --listen=:2345 --headless=true --api-version=2
```

#### 18.7.2 IDE启动（GoLand）

1. 打开 `cmd/proxy/main.go`
2. 右键 → Run 'go build main.go'
3. 或点击函数名旁边的绿色运行按钮

#### 18.7.3 编译后启动

```bash
# 编译
go build -o bin/iot-proxy ./cmd/proxy

# 启动
./bin/iot-proxy

# 指定配置文件
./bin/iot-proxy --config=./config/iot-proxy.yaml

# 后台运行
nohup ./bin/iot-proxy --config=./config/iot-proxy.yaml > app.log 2>&1 &
```

### 18.8 本地测试MQTT

#### 18.8.1 安装Mosquitto MQTT Broker

**macOS:**
```bash
brew install mosquitto
brew services start mosquitto
```

**Linux:**
```bash
sudo apt install -y mosquitto mosquitto-clients
sudo systemctl start mosquitto
sudo systemctl enable mosquitto
```

**Windows (Docker):**
```bash
docker run -d -p 1883:1883 -p 9001:9001 \
  eclipse-mosquitto:2.0.15
```

#### 18.8.2 测试MQTT连接

**订阅消息：**
```bash
mosquitto_sub -h localhost -t "sensor/#" -v
```

**发布消息：**
```bash
mosquitto_pub -h localhost -t "sensor/temperature" \
  -m '{"deviceId":"sensor-001","temperature":25.5,"timestamp":1705281600000}'
```

#### 18.8.3 配置IoT代理连接本地MQTT

修改 `config/iot-proxy.yaml`:

```yaml
inputs:
  - id: "mqtt-input-1"
    name: "本地MQTT测试"
    type: "MQTT_CLIENT"
    protocol: "MQTT"
    enabled: true
    connection:
      broker: "tcp://localhost:1883"
      clientId: "iot-proxy-test"
      cleanSession: true
    subscription:
      topics:
        - "sensor/#"
      qos: 1
```

### 18.9 本地测试Kafka

#### 18.9.1 启动Kafka (Docker)

```bash
# 启动Zookeeper和Kafka
docker run -d --name zookeeper \
  -p 2181:2181 \
  confluentinc/cp-zookeeper:7.5.0

docker run -d --name kafka \
  -p 9092:9092 \
  --link zookeeper:zookeeper \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  confluentinc/cp-kafka:7.5.0
```

#### 18.9.2 测试Kafka连接

**创建主题：**
```bash
docker exec -it kafka kafka-topics --create \
  --topic iot.events \
  --bootstrap-server localhost:9092
```

**查看主题：**
```bash
docker exec -it kafka kafka-topics --list \
  --bootstrap-server localhost:9092
```

**消费消息：**
```bash
docker exec -it kafka kafka-console-consumer \
  --topic iot.events \
  --bootstrap-server localhost:9092 \
  --from-beginning
```

### 18.10 常见问题排查

#### 18.10.1 Maven依赖下载失败

**问题：** 无法下载依赖

**解决：**
```bash
# 使用阿里云Maven镜像
# 编辑 ~/.m2/settings.xml

<?xml version="1.0" encoding="UTF-8"?>
<settings>
  <mirrors>
    <mirror>
      <id>aliyun</id>
      <mirrorOf>central</mirrorOf>
      <url>https://maven.aliyun.com/repository/public</url>
    </mirror>
  </mirrors>
</settings>
```

#### 18.10.2 Go版本不匹配

**问题：** go.mod requires go1.22 or later

**解决：**
```bash
# 检查Go版本
go version

# 安装或升级Go版本
# macOS
brew upgrade go

# Linux
wget https://go.dev/dl/go1.22.0.linux-amd64.tar.gz
sudo rm -rf /usr/local/go
sudo tar -C /usr/local -xzf go1.22.0.linux-amd64.tar.gz

# 在go.mod中指定版本
module github.com/yourorg/iot-proxy

go 1.22

require (
    github.com/eclipse/paho.mqtt.golang v1.4.3
    // ...
)
```

#### 18.10.3 端口被占用

**问题：** Port 8080 is already in use

**解决：**
```bash
# 查看占用端口的进程
lsof -i :8080

# 杀死进程
kill -9 <PID>

# 或更改应用端口
./iot-proxy --http-port=8081 --config=/path/to/config.yaml
```

#### 18.10.4 配置文件找不到

**问题：** Config file not found: config/iot-proxy.yaml

**解决：**
```bash
# 检查配置文件路径
ls -la config/

# 使用绝对路径
./iot-proxy --config=/path/to/config/iot-proxy.yaml

# 或在当前目录创建config目录
mkdir -p config
cp your-config.yaml config/iot-proxy.yaml
```

### 18.11 开发工具推荐

#### 18.11.1 API测试工具

- **Postman** - REST API测试
- **MQTTX** - MQTT客户端测试
- **Kafka Tool** - Kafka消息查看
- **RedisInsight** - Redis数据查看

#### 18.11.2 监控工具

- **Prometheus** - 指标采集
  - 访问地址：http://localhost:9090
- **Grafana** - 可视化监控
  - 访问地址：http://localhost:3000
- **Go Metrics Endpoint** - Go应用指标
  - 访问地址：http://localhost:8080/metrics

#### 18.11.3 日志工具

```bash
# 实时查看日志
tail -f logs/iot-proxy.log

# 搜索错误日志
grep -i "error" logs/iot-proxy.log

# 统计日志行数
wc -l logs/iot-proxy.log
```

### 18.12 Zap日志配置

#### 18.12.1 完整 logger/config.go

```go
package logger

import (
    "os"
    "path/filepath"
    "time"

    "go.uber.org/zap"
    "go.uber.org/zap/zapcore"
    "gopkg.in/natefinch/lumberjack.v2"
)

// Config 日志配置
type Config struct {
    Level      string `yaml:"level"`       // 日志级别: DEBUG, INFO, WARN, ERROR
    Format     string `yaml:"format"`      // 输出格式: json, console
    Output     string `yaml:"output"`      // 输出目标: stdout, file, both
    LogDir     string `yaml:"logDir"`      // 日志目录
    MaxSize    int    `yaml:"maxSize"`     // 单个日志文件最大大小(MB)
    MaxBackups int    `yaml:"maxBackups"`  // 保留的旧日志文件最大数量
    MaxAge     int    `yaml:"maxAge"`      // 保留旧日志文件的最大天数
    Compress   bool   `yaml:"compress"`    // 是否压缩旧日志文件
}

// DefaultConfig 返回默认配置
func DefaultConfig() *Config {
    return &Config{
        Level:      "INFO",
        Format:     "json",
        Output:     "both",
        LogDir:     "logs",
        MaxSize:    100,
        MaxBackups: 30,
        MaxAge:     30,
        Compress:   true,
    }
}

// Logger 全局日志实例
var Logger *zap.Logger

// MessageTraceLogger 消息追踪专用日志
var MessageTraceLogger *zap.Logger

// Init 初始化日志系统
func Init(cfg *Config) error {
    if cfg == nil {
        cfg = DefaultConfig()
    }

    // 解析日志级别
    level := zapcore.InfoLevel
    if cfg.Level != "" {
        _ = level.UnmarshalText([]byte(cfg.Level))
    }

    // 创建编码器配置
    encoderConfig := zapcore.EncoderConfig{
        TimeKey:        "ts",
        LevelKey:       "level",
        NameKey:        "logger",
        CallerKey:      "caller",
        MessageKey:     "msg",
        StacktraceKey:  "stacktrace",
        LineEnding:     zapcore.DefaultLineEnding,
        EncodeLevel:    zapcore.CapitalLevelEncoder,
        EncodeTime:     zapcore.ISO8601TimeEncoder,
        EncodeDuration: zapcore.SecondsDurationEncoder,
        EncodeCaller:   zapcore.ShortCallerEncoder,
    }

    // 选择输出格式
    var encoder zapcore.Encoder
    if cfg.Format == "console" {
        encoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
        encoder = zapcore.NewConsoleEncoder(encoderConfig)
    } else {
        encoder = zapcore.NewJSONEncoder(encoderConfig)
    }

    // 构建输出写入器
    var writers []zapcore.WriteSyncer

    // 标准输出
    if cfg.Output == "stdout" || cfg.Output == "both" {
        writers = append(writers, zapcore.AddSync(os.Stdout))
    }

    // 文件输出
    if cfg.Output == "file" || cfg.Output == "both" {
        // 确保日志目录存在
        if err := os.MkdirAll(cfg.LogDir, 0755); err != nil {
            return err
        }

        // 主日志文件 - 滚动策略
        mainLogFile := &lumberjack.Logger{
            Filename:   filepath.Join(cfg.LogDir, "iot-proxy.log"),
            MaxSize:    cfg.MaxSize,
            MaxBackups: cfg.MaxBackups,
            MaxAge:     cfg.MaxAge,
            Compress:   cfg.Compress,
        }
        writers = append(writers, zapcore.AddSync(mainLogFile))

        // 错误日志单独文件
        errorLogFile := &lumberjack.Logger{
            Filename:   filepath.Join(cfg.LogDir, "iot-proxy-error.log"),
            MaxSize:    cfg.MaxSize,
            MaxBackups: cfg.MaxBackups,
            MaxAge:     cfg.MaxAge,
            Compress:   cfg.Compress,
        }

        // 错误日志核心 - 只记录ERROR级别
        errorCore := zapcore.NewCore(
            encoder,
            zapcore.AddSync(errorLogFile),
            zapcore.ErrorLevel,
        )

        // 将错误核心添加到整体日志中
        Logger = zap.New(
            zapcore.NewTee(
                zapcore.NewCore(encoder, zapcore.NewMultiWriteSync(writers...), level),
                errorCore,
            ),
            zap.AddCaller(),
            zap.AddCallerSkip(1),
            zap.AddStacktrace(zapcore.ErrorLevel),
        )

        // 初始化消息追踪日志
        messageTraceFile := &lumberjack.Logger{
            Filename:   filepath.Join(cfg.LogDir, "iot-proxy-messages.log"),
            MaxSize:    200,
            MaxBackups: 7,
            MaxAge:     7,
            Compress:   cfg.Compress,
        }

        MessageTraceLogger = zap.New(
            zapcore.NewCore(
                zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
                    TimeKey:    "ts",
                    MessageKey: "msg",
                    LineEnding: zapcore.DefaultLineEnding,
                    EncodeTime: zapcore.ISO8601TimeEncoder,
                }),
                zapcore.AddSync(messageTraceFile),
                zapcore.InfoLevel,
            ),
        )

        return nil
    }

    // 创建核心和Logger
    core := zapcore.NewCore(
        encoder,
        zapcore.NewMultiWriteSync(writers...),
        level,
    )

    Logger = zap.New(core,
        zap.AddCaller(),
        zap.AddCallerSkip(1),
        zap.AddStacktrace(zapcore.ErrorLevel),
    )

    return nil
}

// Sync 同步日志缓冲区
func Sync() {
    if Logger != nil {
        _ = Logger.Sync()
    }
    if MessageTraceLogger != nil {
        _ = MessageTraceLogger.Sync()
    }
}

// MessageTrace 记录消息追踪日志
func MessageTrace(msg string, fields ...zap.Field) {
    if MessageTraceLogger != nil {
        MessageTraceLogger.Info(msg, fields...)
    }
}
```

#### 18.12.2 简化版配置

如果不需要复杂的滚动策略，可以使用简化版本：

```go
package logger

import (
    "go.uber.org/zap"
    "go.uber.org/zap/zapcore"
)

// InitSimple 初始化简单日志配置
func InitSimple(level string) error {
    // 解析日志级别
    var zapLevel zapcore.Level
    switch level {
    case "debug":
        zapLevel = zapcore.DebugLevel
    case "info":
        zapLevel = zapcore.InfoLevel
    case "warn":
        zapLevel = zapcore.WarnLevel
    case "error":
        zapLevel = zapcore.ErrorLevel
    default:
        zapLevel = zapcore.InfoLevel
    }

    // 创建配置
    config := zap.Config{
        Level:            zap.NewAtomicLevelAt(zapLevel),
        Development:      false,
        Encoding:         "console",
        EncoderConfig: zapcore.EncoderConfig{
            TimeKey:        "T",
            LevelKey:       "L",
            NameKey:        "N",
            CallerKey:      "C",
            FunctionKey:    zapcore.OmitKey,
            MessageKey:     "M",
            StacktraceKey:  "S",
            LineEnding:     zapcore.DefaultLineEnding,
            EncodeLevel:    zapcore.CapitalColorLevelEncoder,
            EncodeTime:     zapcore.ISO8601TimeEncoder,
            EncodeDuration: zapcore.StringDurationEncoder,
            EncodeCaller:   zapcore.ShortCallerEncoder,
        },
        OutputPaths:      []string{"stdout", "logs/iot-proxy.log"},
        ErrorOutputPaths: []string{"stderr"},
    }

    var err error
    Logger, err = config.Build(
        zap.AddCallerSkip(1),
        zap.AddStacktrace(zapcore.ErrorLevel),
    )

    return err
}
```

#### 18.12.3 日志级别说明

| 级别 | 值 | 用途 | 使用场景 |
|------|---|------|----------|
| TRACE | 500 | 最详细信息 | 问题诊断、追踪消息流 |
| DEBUG | 400 | 调试信息 | 开发环境、问题排查 |
| INFO | 300 | 一般信息 | 生产环境默认级别 |
| WARN | 400 | 警告信息 | 潜在问题提示 |
| ERROR | 500 | 错误信息 | 错误记录和告警 |

#### 18.12.4 日志最佳实践

**1. 结构化日志：**
```go
// 使用结构化字段而非字符串拼接
logger.Info("Message routed",
    zap.String("from", sourceID),
    zap.String("to", targetID),
)

// 避免这样
logger.Info(fmt.Sprintf("Message routed from %s to %s", sourceID, targetID))
```

**2. 异常日志：**
```go
// 记录完整堆栈
logger.Error("Failed to parse message",
    zap.Error(err),
    zap.String("messageId", messageID),
)

// 避免这样
logger.Error("Failed to parse message: " + err.Error())
```

**3. 条件日志：**
```go
// zap会自动处理日志级别，无需手动判断
// Debug级别的日志在生产环境会自动跳过，不影响性能
logger.Debug("Message details",
    zap.Any("payload", message.Payload),
    zap.String("messageId", message.MessageID),
)
```

**4. 结构化字段（相当于Java的MDC）：**
```go
// 使用zap结构化字段添加追踪信息
logger.Info("Processing message",
    zap.String("messageId", message.MessageID),
    zap.String("sourceId", message.SourceID),
)

// 或者使用命名方式在多处使用相同字段
messageIDField := zap.String("messageId", message.MessageID)
sourceIDField := zap.String("sourceId", message.SourceID)

logger.Info("Processing message", messageIDField, sourceIDField)
logger.Debug("Message details", messageIDField, sourceIDField, zap.Any("payload", message.Payload))
```

---

### 18.13 监控指标定义

IoT Protocol Proxy 使用 Micrometer 暴露 Prometheus 格式的监控指标。本节定义所有系统指标。

#### 18.13.1 指标命名规范

遵循 Prometheus 命名约定：

```
<application_name>_<metric_type>_<metric_name>_<unit>
```

**示例：**
- `iotproxy_messages_received_total` - 消息接收总数
- `iotproxy_adapter_connection_duration_seconds` - 适配器连接持续时间

**指标单位后缀：**
- `_total` - Counter 类型的累计值
- `_bytes` - 字节数
- `_seconds` - 秒
- `_milliseconds` - 毫秒
- `_ratio` - 比率（0-1）
- `_percent` - 百分比（0-100）

#### 18.13.2 系统核心指标

##### 18.13.2.1 消息处理指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_messages_received_total` | Counter | `source_type`, `source_id`, `protocol` | 接收的消息总数 |
| `iotproxy_messages_sent_total` | Counter | `sink_type`, `sink_id`, `protocol` | 发送的消息总数 |
| `iotproxy_messages_failed_total` | Counter | `stage`, `error_type` | 处理失败的消息总数 |
| `iotproxy_messages_transformed_total` | Counter | `transformation_type` | 转换的消息总数 |
| `iotproxy_messages_encrypted_total` | Counter | `encryption_algorithm` | 加密的消息总数 |
| `iotproxy_messages_decrypted_total` | Counter | `decryption_algorithm` | 解密的消息总数 |
| `iotproxy_message_processing_duration_seconds` | Histogram | `operation_type`, `status` | 消息处理耗时分布 |
| `iotproxy_message_size_bytes` | Histogram | `direction`, `protocol` | 消息大小分布 |

**示例 PromQL 查询：**

```promql
# 消息接收速率（每秒）
rate(iotproxy_messages_received_total[5m])

# 按协议分组的消息接收速率
sum(rate(iotproxy_messages_received_total[5m])) by (protocol)

# 消息处理 P99 延迟
histogram_quantile(0.99,
  sum(rate(iotproxy_message_processing_duration_seconds_bucket[5m])) by (le, operation_type)
)

# 消息失败率
sum(rate(iotproxy_messages_failed_total[5m])) /
sum(rate(iotproxy_messages_received_total[5m]))
```

##### 18.13.2.2 适配器连接指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_adapter_connections_current` | Gauge | `adapter_id`, `adapter_type`, `protocol` | 当前连接数 |
| `iotproxy_adapter_connections_max` | Gauge | `adapter_id`, `adapter_type` | 最大连接数 |
| `iotproxy_adapter_connection_duration_seconds` | Histogram | `adapter_id`, `status` | 连接持续时间 |
| `iotproxy_adapter_connection_failures_total` | Counter | `adapter_id`, `error_type` | 连接失败总数 |
| `iotproxy_adapter_reconnect_total` | Counter | `adapter_id` | 重连次数 |
| `iotproxy_adapter_bytes_sent_total` | Counter | `adapter_id`, `protocol` | 发送字节总数 |
| `iotproxy_adapter_bytes_received_total` | Counter | `adapter_id`, `protocol` | 接收字节总数 |
| `iotproxy_adapter_connection_health` | Gauge | `adapter_id`, `health_check_type` | 连接健康度（0-1） |

**示例 PromQL 查询：**

```promql
# 连接池使用率
iotproxy_adapter_connections_current / iotproxy_adapter_connections_max

# 连接失败率
sum(rate(iotproxy_adapter_connection_failures_total[5m])) by (adapter_id) /
sum(rate(iotproxy_adapter_connections_total[5m])) by (adapter_id)

# 平均连接持续时间
rate(iotproxy_adapter_connection_duration_seconds_sum[5m]) /
rate(iotproxy_adapter_connection_duration_seconds_count[5m])
```

##### 18.13.2.3 路由和转发指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_route_messages_total` | Counter | `route_id`, `from`, `to`, `status` | 路由消息总数 |
| `iotproxy_route_filter_matched_total` | Counter | `route_id`, `filter_type` | 过滤器匹配次数 |
| `iotproxy_route_filter_rejected_total` | Counter | `route_id`, `filter_type`, `reason` | 过滤器拒绝次数 |
| `iotproxy_route_transform_duration_seconds` | Histogram | `route_id`, `transform_type` | 路由转换耗时 |
| `iotproxy_route_backpressure_rejections_total` | Counter | `route_id`, `reason` | 反压拒绝次数 |
| `iotproxy_duplicate_message_detected_total` | Counter | `route_id` | 检测到的重复消息数 |

##### 18.13.2.4 系统资源指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_go_memstats_heap_inuse_bytes` | Gauge | - | Go 堆内存使用量 |
| `iotproxy_go_memstats_heap_sys_bytes` | Gauge | - | Go 堆内存系统分配量 |
| `iotproxy_go_memstats_stack_inuse_bytes` | Gauge | - | Go 栈内存使用量 |
| `iotproxy_go_gc_pause_seconds_total` | Counter | - | GC 暂停总时间 |
| `iotproxy_go_gc_pause_seconds_count` | Counter | - | GC 暂停次数 |
| `iotproxy_go_goroutines` | Gauge | - | 当前 Goroutine 数量 |
| `iotproxy_go_threads` | Gauge | - | 当前 OS 线程数 |
| `iotproxy_process_cpu_usage` | Gauge | - | 进程 CPU 使用率 |
| `iotproxy_disk_space_used_bytes` | Gauge | `path`, `type` | 磁盘空间使用量 |
| `iotproxy_disk_space_available_bytes` | Gauge | `path` | 可用磁盘空间 |

**示例 PromQL 查询：**

```promql
# Go 堆内存使用率
iotproxy_go_memstats_heap_inuse_bytes /
iotproxy_go_memstats_heap_sys_bytes

# GC 暂停时间占比（每秒）
rate(iotproxy_go_gc_pause_seconds_total[5m]) * 100

# Goroutine 数量趋势
iotproxy_go_goroutines

# 磁盘空间预警
iotproxy_disk_space_available_bytes{path="/var/log"} < 1073741824
```

##### 18.13.2.5 插件系统指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_plugin_loaded_count` | Gauge | `plugin_type` | 已加载插件数量 |
| `iotproxy_plugin_load_duration_seconds` | Histogram | `plugin_id`, `status` | 插件加载耗时 |
| `iotproxy_plugin_execution_duration_seconds` | Histogram | `plugin_id`, `extension_point` | 插件执行耗时 |
| `iotproxy_plugin_errors_total` | Counter | `plugin_id`, `error_type` | 插件错误总数 |

##### 18.13.2.6 配置管理指标

| 指标名称 | 类型 | 标签 | 描述 |
|---------|------|------|------|
| `iotproxy_config_reload_total` | Counter | `status` | 配置重载次数 |
| `iotproxy_config_reload_duration_seconds` | Histogram | `status` | 配置重载耗时 |
| `iotproxy_config_validation_errors_total` | Counter | `config_type`, `error_type` | 配置验证错误数 |
| `iotproxy_yaml_watcher_events_total` | Counter | `event_type`, `file` | YAML 文件监听事件数 |

#### 18.13.3 健康检查指标

IoT Protocol Proxy 提供以下健康指标：

| 健康指标 | 状态 | 描述 |
|---------|------|------|
| `config` | healthy/unhealthy | 配置文件加载状态 |
| `plugins` | healthy/unhealthy | 插件系统状态 |
| `adapters` | healthy/unhealthy | 适配器连接状态 |
| `diskSpace` | healthy/unhealthy | 磁盘空间状态 |
| `ping` | healthy | 存活检查（总是 healthy） |

**健康检查响应示例：**

```json
{
  "status": "healthy",
  "components": {
    "config": {
      "status": "healthy",
      "details": {
        "configFile": "/etc/iot-proxy/config.yaml",
        "lastModified": "2026-01-15T10:30:00Z",
        "version": "v3.3.0"
      }
    },
    "plugins": {
      "status": "healthy",
      "details": {
        "loadedPlugins": 5,
        "failedPlugins": 0
      }
    },
    "adapters": {
      "status": "healthy",
      "details": {
        "totalAdapters": 10,
        "activeAdapters": 10,
        "failedAdapters": 0
      }
    },
    "diskSpace": {
      "status": "UP",
      "details": {
        "total": 107374182400,
        "free": 53687091200,
        "threshold": 10737418240,
        "path": "/var/log/iot-proxy",
        "exists": true
      }
    }
  }
}
```

#### 18.13.4 自定义指标实现示例

```go
package metrics

import (
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"
)

type MetricsExporter struct {
    // Counter 指标
    messagesReceived prometheus.Counter
    messagesSent     prometheus.Counter
    messagesFailed   prometheus.Counter

    // Histogram 指标
    processingDuration prometheus.Histogram

    // Gauge 指标
    connectionCount prometheus.Gauge
}

func NewMetricsExporter() *MetricsExporter {
    m := &MetricsExporter{}

    // Counter 示例
    m.messagesReceived = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "iotproxy_messages_received_total",
            Help: "Total number of messages received",
        },
        []string{"source_type", "protocol"},
    )

    m.messagesSent = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "iotproxy_messages_sent_total",
            Help: "Total number of messages sent",
        },
        []string{"sink_type", "protocol"},
    )

    m.messagesFailed = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "iotproxy_messages_failed_total",
            Help: "Total number of failed messages",
        },
        []string{"stage", "error_type"},
    )

    // Histogram 示例（相当于Java的DistributionSummary/Timer）
    m.processingDuration = promauto.NewHistogramVec(
        prometheus.HistogramOpts{
            Name:    "iotproxy_message_processing_duration_seconds",
            Help:    "Message processing duration",
            Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0},
        },
        []string{"operation_type", "status"},
    )

    // Gauge 示例
    m.connectionCount = promauto.NewGaugeVec(
        prometheus.GaugeOpts{
            Name: "iotproxy_adapter_connections_current",
            Help: "Current number of adapter connections",
        },
        []string{"adapter_id", "adapter_type"},
    )

    return m
}

// RecordMessageReceived 记录接收到的消息
func (m *MetricsExporter) RecordMessageReceived(sourceType, protocol string) {
    m.messagesReceived.WithLabelValues(sourceType, protocol).Inc()
}

// RecordProcessingTime 记录处理时间（秒）
func (m *MetricsExporter) RecordProcessingTime(duration float64, operationType, status string) {
    m.processingDuration.WithLabelValues(operationType, status).Observe(duration)
}

// UpdateConnectionCount 更新连接数
func (m *MetricsExporter) UpdateConnectionCount(count float64, adapterID, adapterType string) {
    m.connectionCount.WithLabelValues(adapterID, adapterType).Set(count)
}

// RecordMessageFailed 记录失败的消息
func (m *MetricsExporter) RecordMessageFailed(stage, errorType string) {
    m.messagesFailed.WithLabelValues(stage, errorType).Inc()
}
```

#### 18.13.5 Prometheus 告警规则

**文件：`prometheus-alerts.yml`**

```yaml
groups:
  - name: iot-proxy-alerts
    interval: 30s
    rules:
      # 高消息丢失率告警
      - alert: HighMessageLossRate
        expr: |
          sum(rate(iotproxy_messages_failed_total[5m])) /
          sum(rate(iotproxy_messages_received_total[5m])) > 0.05
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High message loss rate detected"
          description: "Message loss rate is {{ $value | humanizePercentage }} for the last 5 minutes"

      # 适配器连接失败告警
      - alert: AdapterConnectionFailure
        expr: |
          sum(rate(iotproxy_adapter_connection_failures_total[5m])) by (adapter_id) > 10
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Adapter connection failures detected"
          description: "Adapter {{ $labels.adapter_id }} has {{ $value }} connection failures per second"

      # 内存使用率告警
      - alert: HighMemoryUsage
        expr: |
          iotproxy_go_memstats_heap_inuse_bytes /
          iotproxy_go_memstats_heap_sys_bytes > 0.85
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High Go heap memory usage"
          description: "Heap memory usage is {{ $value | humanizePercentage }}"

      # GC 时间过长告警
      - alert: LongGcPause
        expr: |
          rate(iotproxy_go_gc_pause_seconds_total[5m]) > 0.1
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Long GC pause detected"
          description: "GC pause rate is {{ $value }}s/s"

      # 磁盘空间不足告警
      - alert: LowDiskSpace
        expr: |
          iotproxy_disk_space_available_bytes < 10737418240
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Low disk space"
          description: "Only {{ $value | humanize }}B available on {{ $labels.path }}"

      # 消息处理延迟告警
      - alert: HighProcessingLatency
        expr: |
          histogram_quantile(0.99,
            sum(rate(iotproxy_message_processing_duration_seconds_bucket[5m])) by (le)
          ) > 1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High message processing latency"
          description: "P99 processing latency is {{ $value }}s"

      # 适配器断开连接告警
      - alert: AdapterDisconnected
        expr: |
          iotproxy_adapter_connections_current == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Adapter disconnected"
          description: "Adapter {{ $labels.adapter_id }} has no active connections"

      # 配置重载失败告警
      - alert: ConfigReloadFailure
        expr: |
          sum(rate(iotproxy_config_reload_total{status="failure"}[5m])) > 0.1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Configuration reload failures detected"
          description: "Configuration reload is failing frequently"
```

#### 18.13.6 Grafana 仪表板配置

**文件：`grafana-dashboard.json`**

```json
{
  "dashboard": {
    "title": "IoT Protocol Proxy - Monitoring Dashboard",
    "tags": ["iot", "proxy", "monitoring"],
    "timezone": "browser",
    "panels": [
      {
        "id": 1,
        "title": "Message Throughput",
        "type": "graph",
        "targets": [
          {
            "expr": "sum(rate(iotproxy_messages_received_total[5m]))",
            "legendFormat": "Received (msg/s)"
          },
          {
            "expr": "sum(rate(iotproxy_messages_sent_total[5m]))",
            "legendFormat": "Sent (msg/s)"
          },
          {
            "expr": "sum(rate(iotproxy_messages_failed_total[5m]))",
            "legendFormat": "Failed (msg/s)"
          }
        ]
      },
      {
        "id": 2,
        "title": "Processing Latency (P99)",
        "type": "graph",
        "targets": [
          {
            "expr": "histogram_quantile(0.99, sum(rate(iotproxy_message_processing_duration_seconds_bucket[5m])) by (le))",
            "legendFormat": "P99 Latency"
          }
        ]
      },
      {
        "id": 3,
        "title": "Adapter Connections",
        "type": "graph",
        "targets": [
          {
            "expr": "sum(iotproxy_adapter_connections_current) by (adapter_id)",
            "legendFormat": "{{ adapter_id }}"
          }
        ]
      },
      {
        "id": 4,
        "title": "Go Heap Memory Usage",
        "type": "graph",
        "targets": [
          {
            "expr": "iotproxy_go_memstats_heap_inuse_bytes / iotproxy_go_memstats_heap_sys_bytes * 100",
            "legendFormat": "Heap Usage %"
          },
          {
            "expr": "iotproxy_go_goroutines",
            "legendFormat": "Goroutines"
          }
        ]
      },
      {
        "id": 5,
        "title": "GC Pause Duration",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(iotproxy_go_gc_pause_seconds_total[5m]) * 1000",
            "legendFormat": "GC Time (ms/s)"
          },
          {
            "expr": "iotproxy_go_gc_duration_seconds_count",
            "legendFormat": "GC Count"
          }
        ]
      },
      {
        "id": 6,
        "title": "Protocol Distribution",
        "type": "piechart",
        "targets": [
          {
            "expr": "sum(rate(iotproxy_messages_received_total[5m])) by (protocol)",
            "legendFormat": "{{ protocol }}"
          }
        ]
      },
      {
        "id": 7,
        "title": "Error Rate by Type",
        "type": "table",
        "targets": [
          {
            "expr": "sum(rate(iotproxy_messages_failed_total[5m])) by (error_type)",
            "legendFormat": "{{ error_type }}"
          }
        ]
      },
      {
        "id": 8,
        "title": "Message Size Distribution",
        "type": "heatmap",
        "targets": [
          {
            "expr": "sum(rate(iotproxy_message_size_bytes_bucket[5m])) by (le, protocol)",
            "legendFormat": "{{ protocol }}"
          }
        ]
      }
    ]
  }
}
```

#### 18.13.6.1 告警阈值定义

**告警级别分类：**

| 级别 | 说明 | 响应时间 | 通知方式 |
|------|------|----------|----------|
| Critical | 严重故障，影响服务可用性 | 立即 | 电话+短信+邮件 |
| Warning | 潜在问题，需要关注 | 15分钟内 | 邮件+IM |
| Info | 信息性告警 | 工作时间 | 邮件 |

**业务指标阈值：**

| 指标 | Warning | Critical | 说明 |
|------|---------|----------|------|
| 消息丢失率 | >1% | >5% | 失败消息/接收消息 |
| 消息处理延迟P99 | >500ms | >1000ms | 端到端延迟 |
| 消息吞吐量下降 | <1000 msg/s | <500 msg/s | 连续5分钟 |
| 适配器连接数 | 0 | 0 | 关键适配器断开 |
| 路由失败率 | >5% | >10% | 路由失败/总路由 |

**系统资源阈值：**

| 指标 | Warning | Critical | 说明 |
|------|---------|----------|------|
| CPU使用率 | >70% | >90% | 连续5分钟 |
| 内存使用率 | >75% | >85% | 堆内存使用率 |
| 磁盘使用率 | >80% | >90% | 数据目录 |
| Goroutine数 | >1000 | >5000 | 当前运行goroutine |
| GC频率 | >10次/分钟 | >30次/分钟 | GC暂停次数 |
| GC暂停时间P99 | >10ms | >50ms | 单次GC暂停 |
| 磁盘IO等待 | >20% | >50% | iowait时间占比 |
| 网络错误率 | >1% | >5% | 重传/丢包率 |

**应用层指标阈值：**

| 指标 | Warning | Critical | 说明 |
|------|---------|----------|------|
| 错误日志速率 | >10/分钟 | >50/分钟 | ERROR级别日志 |
| 配置重载失败 | 连续3次 | 连续5次 | 配置加载失败 |
| 插件加载失败 | 任意 | 任意 | 插件加载失败 |
| 健康检查失败 | 3次 | 5次 | 连续检查失败 |
| API请求错误率 | >5% | >10% | 4xx/5xx比例 |

**告警抑制规则：**

```yaml
# 抑制规则：在维护窗口期间抑制告警
inhibit_rules:
  - source_match:
      severity: 'critical'
    target_match:
      alertname: 'HighMessageLossRate'
    equal: ['instance']
    # 在维护窗口期间抑制

# 告警分组
group_by: ['alertname', 'cluster', 'service']
group_wait: 10s
group_interval: 10s
repeat_interval: 12h

# 路由配置
routes:
  - match:
      severity: critical
    receiver: 'pagerduty'
    continue: true

  - match:
      severity: warning
    receiver: 'slack'
```

**动态阈值调整：**

```go
package monitoring

import (
    "math"
    "time"
)

// DynamicThreshold 动态阈值计算器
type DynamicThreshold struct {
    history []float64
    window  int
    sigma   float64 // 标准差倍数
}

// NewDynamicThreshold 创建动态阈值计算器
func NewDynamicThreshold(window int, sigma float64) *DynamicThreshold {
    return &DynamicThreshold{
        history: make([]float64, 0, window),
        window:  window,
        sigma:   sigma,
    }
}

// Update 更新历史数据并计算阈值
func (dt *DynamicThreshold) Update(value float64) (warning, critical float64) {
    dt.history = append(dt.history, value)
    if len(dt.history) > dt.window {
        dt.history = dt.history[1:]
    }

    if len(dt.history) < dt.window/2 {
        // 数据不足，返回默认阈值
        return 0.7, 0.9
    }

    // 计算均值和标准差
    mean := dt.mean()
    std := dt.stddev(mean)

    // 动态阈值 = 均值 ± N × 标准差
    warning = mean + 2*std
    critical = mean + 3*std

    return warning, critical
}

// mean 计算均值
func (dt *DynamicThreshold) mean() float64 {
    sum := 0.0
    for _, v := range dt.history {
        sum += v
    }
    return sum / float64(len(dt.history))
}

// stddev 计算标准差
func (dt *DynamicThreshold) stddev(mean float64) float64 {
    sum := 0.0
    for _, v := range dt.history {
        diff := v - mean
        sum += diff * diff
    }
    variance := sum / float64(len(dt.history))
    return math.Sqrt(variance)
}

// AdaptiveThresholdConfig 自适应阈值配置
type AdaptiveThresholdConfig struct {
    Enabled          bool          `yaml:"enabled"`
    LearningPeriod   time.Duration `yaml:"learningPeriod"`
    MinDataPoints    int           `yaml:"minDataPoints"`
    Sensitivity      float64       `yaml:"sensitivity"`      // 0-1，越低越敏感
    Seasonality      bool          `yaml:"seasonality"`      // 是否考虑季节性
    BusinessHours    bool          `yaml:"businessHours"`    // 是否区分工作时间
}
```

**告警阈值配置文件：**

```yaml
# config/alert-thresholds.yaml
thresholds:
  # 业务指标
  business:
    messageLossRate:
      warning: 0.01  # 1%
      critical: 0.05 # 5%
      duration: 5m

    processingLatency:
      warning:
        p50: 100ms
        p95: 300ms
        p99: 500ms
      critical:
        p50: 200ms
        p95: 500ms
        p99: 1000ms

    throughput:
      warning: 1000  # msg/s
      critical: 500  # msg/s
      duration: 5m

  # 系统资源
  resources:
    cpu:
      warning: 70
      critical: 90
      duration: 5m

    memory:
      warning: 0.75  # 75%
      critical: 0.85 # 85%
      duration: 5m

    goroutines:
      warning: 1000
      critical: 5000
      duration: 3m

    gc:
      pauseTime:
        warning: 10ms
        critical: 50ms
        percentile: p99

      frequency:
        warning: 10  # per minute
        critical: 30 # per minute

    disk:
      usage:
        warning: 80  # percent
        critical: 90 # percent

      available:
        warning: 20GB
        critical: 10GB

  # 应用层
  application:
    errorLogRate:
      warning: 10  # per minute
      critical: 50 # per minute

    configReloadFailure:
      warning: 3  # consecutive
      critical: 5 # consecutive

    healthCheck:
      warning: 3  # consecutive
      critical: 5 # consecutive

# 自定义规则
customRules:
  - name: "WeekendRelaxation"
    condition: "now().hour() in [0,1,2,3,4,5,6] and now().dayOfWeek() in [6,7]"
    adjustments:
      cpu.warning: 90  # 周末放宽CPU告警
      memory.warning: 0.85

  - name: "BusinessHours"
    condition: "now().hour() in [9,10,11,12,13,14,15,16,17,18]"
    adjustments:
      latency.warning.p99: 300ms  # 工作时间更严格的延迟要求
      latency.critical.p99: 500ms

# 阈值调优历史
tuningHistory:
  - timestamp: "2025-01-10T10:00:00Z"
    metric: "cpu"
    oldValue: 80
    newValue: 70
    reason: "频繁误报，调整warning阈值"
    operator: "admin@company.com"
```

#### 18.13.7 监控最佳实践

**1. 标签使用原则：**

```go
// ✅ 好的做法：标签基数可控
messagesReceived := promauto.NewCounterVec(
    prometheus.CounterOpts{
        Name: "iotproxy_messages_received_total",
        Help: "Total number of messages received",
    },
    []string{"protocol", "status"},  // 有限值：MQTT, HTTP, KAFKA 等
)

// ❌ 避免：高基数标签
// 不要使用 message_id 或 timestamp 作为标签
// 每条消息都不同的值会导致标签基数爆炸
```

**2. 采样和聚合：**

```promql
# 使用 recording rules 预聚合高频查询
# 文件：prometheus-recording-rules.yml
groups:
  - name: iot-proxy-aggregations
    interval: 30s
    rules:
      - record: job:iotproxy_messages_received_total:rate5m
        expr: sum(rate(iotproxy_messages_received_total[5m])) by (job)
```

**3. 指标性能考虑：**

```go
// 使用 Prometheus 的批量更新
messagesTotal := promauto.NewCounterVec(
    prometheus.CounterOpts{
        Name: "iotproxy_messages_total",
        Help: "Total number of messages",
    },
    []string{"protocol"},
)

// ✅ 批量更新
// Prometheus 客户端会自动批量发送指标
messagesTotal.WithLabelValues("mqtt").Add(100)

// ❌ 避免频繁单次更新
for i := 0; i < 100; i++ {
    messagesTotal.WithLabelValues("mqtt").Inc()
}
```

**4. 监控数据保留：**

```yaml
# prometheus.yml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

retention:
  time: 15d
  size: 10GB
```

#### 18.13.8 常用 PromQL 查询速查表

| 查询需求 | PromQL 表达式 |
|---------|--------------|
| 消息接收速率（最近5分钟） | `rate(iotproxy_messages_received_total[5m])` |
| 平均消息处理时间 | `rate(iotproxy_message_processing_duration_seconds_sum[5m]) / rate(iotproxy_message_processing_duration_seconds_count[5m])` |
| P99 延迟 | `histogram_quantile(0.99, rate(iotproxy_message_processing_duration_seconds_bucket[5m]))` |
| 错误率 | `rate(iotproxy_messages_failed_total[5m]) / rate(iotproxy_messages_received_total[5m])` |
| 内存使用率 | `iotproxy_go_memstats_heap_inuse_bytes / iotproxy_go_memstats_heap_sys_bytes` |
| GC 时间占比 | `rate(iotproxy_go_gc_pause_seconds_total[5m])` |
| Goroutine数量 | `iotproxy_go_goroutines` |
| 按协议分组的消息量 | `sum(rate(iotproxy_messages_received_total[5m])) by (protocol)` |
| 连接池使用率 | `iotproxy_adapter_connections_current / iotproxy_adapter_connections_max` |

---

**文档结束**
