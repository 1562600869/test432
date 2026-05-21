# Go 服务熔断与降级框架

一个纯Go标准库实现的HTTP服务熔断与降级中间件框架。

## 功能特性

- **熔断器三态**: Closed（关闭）→ Open（打开）→ HalfOpen（半开）
- **滑动窗口统计**: 基于时间窗口（最近10秒）的请求成功率判断
- **独立超时控制**: 每个被保护的路由可配置独立超时时间
- **路由级降级策略**: 可针对每个路由配置不同的降级函数
- **事件日志**: 状态变化时触发事件回调，记录状态转换
- **并发安全**: 使用 `sync.RWMutex` 保证状态和计数器的线程安全
- **管理接口**: 提供RESTful API查询和控制熔断器状态
- **零依赖**: 仅使用Go标准库，无需 `go get` 任何第三方包

## 快速开始

### 启动服务

```bash
go run main.go
```

服务将在 `http://localhost:8080` 启动。

### 测试端点

| 端点 | 说明 |
|------|------|
| `GET /api/users` | 用户API，30%超时概率，40%错误概率 |
| `GET /api/orders` | 订单API，50%错误概率 |
| `GET /api/health` | 健康检查API |

### 管理接口

#### 1. 列出所有熔断器状态

```bash
curl http://localhost:8080/circuit-breakers
```

响应示例：
```json
{
  "circuit_breakers": [
    {
      "name": "users-api",
      "route": "GET /api/users",
      "state": "Closed",
      "error_rate": "20.00%",
      "metrics": {
        "total": 100,
        "success": 80,
        "failure": 15,
        "timeout": 5
      },
      "config": {
        "error_threshold": "50.00%",
        "open_timeout": "30s",
        "window_size": 10,
        "bucket_duration": "1s"
      }
    }
  ]
}
```

#### 2. 手动设置熔断器状态

```bash
# 强制打开熔断器
curl -X PUT http://localhost:8080/circuit-breakers/users-api/state \
  -H "Content-Type: application/json" \
  -d '{"state": "open"}'

# 强制关闭熔断器
curl -X PUT http://localhost:8080/circuit-breakers/users-api/state \
  -H "Content-Type: application/json" \
  -d '{"state": "closed"}'

# 设置为半开状态
curl -X PUT http://localhost:8080/circuit-breakers/users-api/state \
  -H "Content-Type: application/json" \
  -d '{"state": "halfopen"}'
```

## 核心概念

### 熔断器状态机

```
+--------+   错误率达阈值   +--------+   等待超时   +-----------+
| Closed | ----------------> |  Open  | ------------> | HalfOpen  |
+--------+                   +--------+               +-----------+
    ^                                                         |
    |                    半开期成功率达标                      |
    +---------------------------------------------------------+
                                    |
                                    v
                          半开期失败率达阈值
```

- **Closed**: 正常状态，所有请求都会通过
- **Open**: 熔断状态，所有请求直接走降级逻辑
- **HalfOpen**: 恢复探测状态，允许有限数量的请求通过

### 滑动窗口

框架使用滑动时间窗口统计请求数据：

- **窗口大小**: 可配置，默认10个桶
- **桶时长**: 可配置，默认1秒
- **统计指标**: 成功数、失败数、超时数

示例：窗口大小=10，桶时长=1秒 → 统计最近10秒的数据

### 降级策略

内置降级函数：

1. **DefaultFallback**: 返回503 Service Unavailable
2. **TimeoutFallback**: 返回504 Gateway Timeout
3. **CacheFallback**: 返回缓存数据
4. **ErrorFallback**: 返回自定义错误响应

自定义降级函数：
```go
func myFallback(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(http.StatusOK)
    json.NewEncoder(w).Encode(map[string]string{
        "message": "Service is currently degraded",
    })
}
```

## 使用指南

### 1. 创建熔断器中间件

```go
cbMiddleware := NewCircuitBreakerMiddleware()
```

### 2. 设置事件日志

```go
cbMiddleware.SetEventLogger(func(event CircuitEvent) {
    log.Printf("[%s] %s → %s: %s",
        event.Name, event.From, event.To, event.Reason)
})
```

### 3. 为路由配置熔断器

```go
// 创建熔断器
usersCB := NewCircuitBreaker(CircuitBreakerConfig{
    Name:             "users-api",
    WindowSize:       10,           // 10个桶
    BucketDuration:   time.Second,  // 每个桶1秒
    OpenTimeout:      30 * time.Second,  // 熔断30秒后进入半开
    HalfOpenMaxCalls: 5,            // 半开状态最多5个请求
    ErrorThreshold:   0.5,          // 错误率50%触发熔断
})

// 注册路由
cbMiddleware.RegisterRoute("GET", "/api/users", RouteConfig{
    CircuitBreaker: usersCB,
    Fallback:       CacheFallback(cachedData),
    Timeout:        2 * time.Second,
})
```

### 4. 应用中间件

```go
mux := http.NewServeMux()
// ... 注册路由 ...
finalHandler := cbMiddleware.Handler(mux)
http.ListenAndServe(":8080", finalHandler)
```

## 配置参数说明

### CircuitBreakerConfig

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| Name | string | - | 熔断器名称（唯一标识） |
| WindowSize | int | 10 | 滑动窗口桶数量 |
| BucketDuration | time.Duration | 1s | 每个桶的时间跨度 |
| OpenTimeout | time.Duration | 30s | 熔断状态持续时间 |
| HalfOpenMaxCalls | int64 | 5 | 半开状态允许的请求数 |
| ErrorThreshold | float64 | 0.5 | 触发熔断的错误率阈值 |

### RouteConfig

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| CircuitBreaker | *CircuitBreaker | - | 关联的熔断器实例 |
| Fallback | FallbackFunc | DefaultFallback | 降级处理函数 |
| Timeout | time.Duration | 5s | 请求超时时间 |

## 触发熔断条件

熔断器从 Closed 状态转换到 Open 状态需要同时满足：

1. 窗口内总请求数 ≥ 10
2. 错误率（失败+超时）≥ 配置的 ErrorThreshold

## 文件结构

```
.
├── main.go           # 主入口，示例服务
├── circuitbreaker.go # 熔断器核心实现
├── middleware.go     # HTTP中间件和降级策略
├── admin.go          # 管理接口处理器
├── go.mod            # Go模块文件
└── README.md         # 本文档
```

## 测试建议

1. 使用 curl 或 ab 工具并发请求，观察熔断器状态变化
2. 查看控制台日志，观察状态转换事件输出
3. 通过 `/circuit-breakers` 接口监控实时指标
4. 测试手动控制接口验证运维场景

## 注意事项

- 本框架适用于Go 1.22+（使用了新的路由匹配语法）
- 每个路由需要独立配置熔断器实例
- 降级函数应快速返回，避免阻塞
- 滑动窗口统计有一定延迟（最多一个桶时长）
