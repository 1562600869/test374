# CDC 数据变更订阅与推送服务

一个基于 Go 标准库实现的简化版 CDC (Change Data Capture) 服务，支持资源订阅、变更发布、SSE 实时推送、事件持久化和幂等性保证。

## 功能特性

- **资源订阅**: 支持精确路径、参数路径 (`:id`) 和通配符 (`*`) 前缀匹配
- **变更发布**: 发布资源变更事件（create/update/delete）
- **SSE 实时推送**: 通过 Server-Sent Events 实时推送匹配的事件
- **事件过滤**: 订阅时可指定只接收特定变更类型
- **事件顺序**: 同一资源的事件按发布顺序推送，不同资源并行处理互不阻塞
- **流式持久化**: 事件以 NDJSON 格式（每行一个事件）存储在本地文件，历史回放流式读取不占用大量内存
- **幂等性**: 相同 event_id 重复发布不会重复处理

## 启动服务

```bash
go run main.go
```

服务默认监听 `:8080` 端口。

## API 接口

### 1. 创建订阅 - POST /subscriptions

订阅指定资源路径的变更事件。

**请求体:**
```json
{
  "resource": "/users/:id",
  "event_types": ["create", "update", "delete"],
  "since": "event_001"
}
```

**字段说明:**
- `resource` (必填): 订阅的资源路径，支持以下格式:
  - 精确匹配: `/users/123`
  - 参数匹配: `/users/:id` (匹配任意单段路径)
  - 通配符匹配: `/users/*` (匹配所有以 `/users/` 开头的路径)
- `event_types` (可选): 只接收指定类型的事件，可选值: `create`, `update`, `delete`
- `since` (可选): 从指定 event_id 之后开始接收事件

**响应:**
```json
{
  "id": "sub_1234567890",
  "resource": "/users/:id",
  "event_types": ["create", "update", "delete"],
  "since": "event_001",
  "created_at": 1716000000000
}
```

**示例:**
```bash
curl -X POST http://localhost:8080/subscriptions \
  -H "Content-Type: application/json" \
  -d '{"resource": "/users/*", "event_types": ["delete"]}'
```

### 2. 列出所有订阅 - GET /subscriptions/list

查看当前所有活跃的订阅。

**响应:**
```json
[
  {
    "id": "sub_1234567890",
    "resource": "/users/*",
    "event_types": ["delete"],
    "created_at": 1716000000000
  }
]
```

**示例:**
```bash
curl http://localhost:8080/subscriptions/list
```

### 3. 发布变更事件 - POST /changes

发布资源变更事件。

**请求体:**
```json
{
  "event_id": "user_update_001",
  "resource": "/users/123",
  "type": "update",
  "version": 2,
  "data": {
    "id": 123,
    "name": "Alice",
    "email": "alice@example.com"
  }
}
```

**字段说明:**
- `event_id` (必填): 事件唯一ID，用于幂等性检查
- `resource` (必填): 变更的资源路径
- `type` (必填): 变更类型，可选值: `create`, `update`, `delete`
- `version` (可选): 资源版本号
- `data` (可选): 变更内容

**响应 (成功):**
```json
{
  "status": "accepted",
  "event_id": "user_update_001"
}
```

**响应 (重复):**
```json
{
  "status": "duplicate",
  "message": "Event with this ID already exists"
}
```

**示例:**
```bash
curl -X POST http://localhost:8080/changes \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_001",
    "resource": "/users/123",
    "type": "create",
    "version": 1,
    "data": {"id": 123, "name": "Alice"}
  }'
```

### 4. SSE 事件流 - GET /events

通过 Server-Sent Events 接收实时变更推送。

**查询参数:**
- `subscription_id` (必填): 订阅ID
- `since` (可选): 从指定 event_id 之后开始回放

**响应格式 (SSE):**
```
id: user_update_001
event: update
data: {"event_id":"user_update_001","resource":"/users/123","type":"update","version":2,"data":{"id":123,"name":"Alice"},"timestamp":1716000000000}

```

**示例 (curl):**
```bash
curl "http://localhost:8080/events?subscription_id=sub_1234567890&since=evt_001"
```

**示例 (JavaScript):**
```javascript
const eventSource = new EventSource(
  'http://localhost:8080/events?subscription_id=sub_1234567890'
);

eventSource.onmessage = function(event) {
  console.log('Received event:', JSON.parse(event.data));
};

eventSource.addEventListener('create', function(event) {
  console.log('Create event:', JSON.parse(event.data));
});

eventSource.addEventListener('update', function(event) {
  console.log('Update event:', JSON.parse(event.data));
});

eventSource.addEventListener('delete', function(event) {
  console.log('Delete event:', JSON.parse(event.data));
});
```

### 5. 列出近期事件 - GET /events/list

查看近期发布的事件（用于调试）。

**查询参数:**
- `limit` (可选): 返回的最大数量，默认 100

**响应:**
```json
[
  {
    "event_id": "evt_001",
    "resource": "/users/123",
    "type": "create",
    "version": 1,
    "data": {"id": 123, "name": "Alice"},
    "timestamp": 1716000000000
  }
]
```

**示例:**
```bash
curl "http://localhost:8080/events/list?limit=10"
```

## 资源路径匹配规则

| 订阅模式          | 匹配资源             | 是否匹配 |
|-------------------|----------------------|----------|
| `/users/123`      | `/users/123`         | ✅ 是    |
| `/users/123`      | `/users/456`         | ❌ 否    |
| `/users/:id`      | `/users/123`         | ✅ 是    |
| `/users/:id`      | `/users/123/profile` | ❌ 否    |
| `/users/*`        | `/users/123`         | ✅ 是    |
| `/users/*`        | `/users/123/profile` | ✅ 是    |
| `/orders/:id/items` | `/orders/789/items` | ✅ 是    |

## 完整使用示例

```bash
# 1. 启动服务
go run main.go &

# 2. 创建订阅（关注所有用户的删除事件）
curl -X POST http://localhost:8080/subscriptions \
  -H "Content-Type: application/json" \
  -d '{"resource": "/users/*", "event_types": ["delete"]}'
# 返回: {"id":"sub_xxx", ...}

# 3. 在另一个终端监听事件
curl "http://localhost:8080/events?subscription_id=sub_xxx"

# 4. 发布一个删除事件
curl -X POST http://localhost:8080/changes \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "user_delete_001",
    "resource": "/users/123",
    "type": "delete",
    "version": 3,
    "data": {"id": 123, "name": "Alice"}
  }'

# 5. 监听终端将收到删除事件
```

## 数据存储

事件持久化在 `events.json` 文件中，位于服务运行目录。服务重启后会自动加载历史事件，新连接的客户端可以通过 `since` 参数回放历史。

## 注意事项

1. 所有事件按发布顺序存储在内存中，大量事件会占用较多内存
2. SSE 连接断开后需要客户端自行重连
3. 事件推送不保证送达，建议客户端结合 `since` 参数做断点续传
