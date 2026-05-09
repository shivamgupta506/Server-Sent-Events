# 🚀 Spring Boot SSE — Server-Sent Events Demo

[![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk)](https://openjdk.org/projects/jdk/17/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2.3-brightgreen?logo=springboot)](https://spring.io/projects/spring-boot)
[![Maven](https://img.shields.io/badge/Maven-3.8+-red?logo=apachemaven)](https://maven.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A **production-grade Server-Sent Events (SSE)** implementation built with Spring Boot 3.x. Features real-time stock market simulation, live system log streaming, topic-based pub/sub, broadcast messaging, and an interactive live dashboard UI — all in a single runnable project.

---

## 📸 Preview

```
┌────────────────────────────────┬────────────────────────────────┐
│  📈 Stock Market   ● LIVE      │  🖥 System Logs      ⟶ STREAM  │
│  AAPL  GOOGL  TSLA  MSFT  AMZN│  [INFO]  Cache hit: 94%        │
│ $185.5 $141.2 $245.8 ...       │  [WARN]  High memory: 78%      │
├────────────────────────────────┼────────────────────────────────┤
│  🔔 Notifications              │  ⚡ Controls                   │
│  ✓ Connected! Client: a1b2c3d4 │  [Broadcast Message .......]   │
│  ℹ  Heartbeat received         │  [📢 Broadcast] [✉ Send to Me] │
└────────────────────────────────┴────────────────────────────────┘
│  Active: 3  │  Total: 12  │  Stocks: 47  Logs: 23  │  Events: 70 │
```

---

## 📋 Table of Contents

- [What is SSE?](#-what-is-sse)
- [Features](#-features)
- [Architecture](#-architecture)
- [Project Structure](#-project-structure)
- [Prerequisites](#-prerequisites)
- [Getting Started](#-getting-started)
- [API Reference](#-api-reference)
- [SSE Event Types](#-sse-event-types)
- [How It Works — Core Concepts](#-how-it-works--core-concepts)
- [Configuration](#-configuration)
- [Frontend (Live Dashboard)](#-frontend-live-dashboard)
- [Production Considerations](#-production-considerations)
- [SSE vs WebSocket vs Polling](#-sse-vs-websocket-vs-polling)
- [Contributing](#-contributing)

---

## 💡 What is SSE?

**Server-Sent Events (SSE)** is a W3C standard that allows a server to push real-time updates to a browser over a **single, long-lived HTTP connection**. Unlike WebSockets (bidirectional), SSE is **unidirectional** — the server streams events to the client.

```
Client                        Server
  │──── GET /sse/subscribe ────▶│
  │◀──── text/event-stream ─────│
  │                             │
  │◀── data: {"type":"stock"} ──│  (real-time push)
  │◀── data: {"type":"log"}  ───│
  │◀── data: {"type":"ping"} ───│
  │                             │
  │  [browser auto-reconnects]  │
```

**When to use SSE:**
- Live dashboards, stock tickers, sports scores
- Log streaming, progress bars, notifications
- Any one-way server-to-client real-time data

---

## ✨ Features

| Feature | Description |
|---------|-------------|
| 🔌 **Multi-client registry** | Thread-safe `ConcurrentHashMap` tracking all active SSE connections |
| 📡 **Topic pub/sub** | Clients subscribe to topics (`stocks`, `logs`); publishers target topics |
| 📢 **Broadcast** | Send a message to every connected client in one API call |
| 💬 **Direct notify** | Push a notification to a single specific client by ID |
| 📈 **Stock simulation** | Real-time stock price ticks (AAPL, GOOGL, TSLA, MSFT, AMZN) every 1.5s |
| 🖥 **Log streaming** | Simulated system log events (INFO/WARN/ERROR/DEBUG) every 2s |
| 💓 **Heartbeat** | Keep-alive ping every 15s with live server stats (prevents proxy timeouts) |
| 🔁 **Auto-reconnect** | Frontend uses exponential backoff (1s → 2s → 4s → max 30s) |
| 🌐 **CORS configured** | Works with browsers out of the box |
| 🎛 **Async thread pool** | Configurable pool for concurrent SSE connections |
| 📊 **Stats endpoint** | Live active-client count, topic subscriber stats |
| 🖼 **Dashboard UI** | Full-featured terminal-aesthetic live dashboard (no frameworks needed) |

---

## 🏗 Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      Browser / Client                    │
│   EventSource("/sse/subscribe?topics=stocks,logs")       │
│   addEventListener("stock" | "log" | "heartbeat" | ...)  │
└─────────────────┬───────────────────────────────────────┘
                  │  HTTP GET (long-lived, text/event-stream)
                  ▼
┌─────────────────────────────────────────────────────────┐
│                    SseController                         │
│  GET  /sse/subscribe       → register + return emitter   │
│  POST /sse/publish/broadcast                             │
│  POST /sse/publish/notify/{clientId}                     │
│  POST /sse/publish/topic/{topic}                         │
│  GET  /sse/stats                                         │
└──────────────────────┬──────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────┐
│                  SseClientRegistry                       │
│                                                          │
│  clients:  ConcurrentHashMap<clientId, SseEmitter>       │
│  topics:   ConcurrentHashMap<topic, Set<clientId>>       │
│                                                          │
│  registerClient()  sendToClient()  broadcast()           │
│  subscribe()       publishToTopic()  removeClient()      │
└────────────┬──────────────────┬──────────────────────────┘
             │                  │
   ┌──────────────┐   ┌─────────────────┐   ┌──────────────┐
   │StockMarket   │   │ LogStream        │   │ Heartbeat    │
   │Service       │   │ Service          │   │ Service      │
   │@Scheduled    │   │ @Scheduled       │   │ @Scheduled   │
   │fixedDelay    │   │ fixedDelay       │   │ fixedDelay   │
   │1500ms        │   │ 2000ms           │   │ 15000ms      │
   │→ topic:stocks│   │ → topic:logs     │   │ → broadcast  │
   └──────────────┘   └─────────────────┘   └──────────────┘
```

---

## 📁 Project Structure

```
Server-Sent-Event/
├── pom.xml
└── src/
    └── main/
        ├── java/com/demo/sse/
        │   ├── SseDemoApplication.java          # Entry point, @EnableScheduling
        │   │
        │   ├── config/
        │   │   └── WebConfig.java               # CORS + async thread pool config
        │   │
        │   ├── controller/
        │   │   └── SseController.java           # All REST endpoints
        │   │
        │   ├── model/
        │   │   ├── SseEvent.java                # Unified event DTO
        │   │   └── StockTick.java               # Stock market payload
        │   │
        │   └── service/
        │       ├── SseClientRegistry.java       # ⭐ Core — manages all connections
        │       ├── StockMarketService.java      # Simulates stock ticks → topic: stocks
        │       ├── LogStreamService.java        # Simulates system logs → topic: logs
        │       └── HeartbeatService.java        # Keep-alive → broadcasts to all
        │
        └── resources/
            ├── application.properties
            └── static/
                └── index.html                   # Live dashboard UI (zero dependencies)
```

---

## 🔧 Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Java | 17+ | [adoptium.net](https://adoptium.net/) |
| Maven | 3.8+ | [maven.apache.org](https://maven.apache.org/download.cgi) |
| Git | any | [git-scm.com](https://git-scm.com/) |

> A modern browser (Chrome, Firefox, Edge, Safari) is all you need for the dashboard.

---

## 🚀 Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/shivamgupta506/Server-Sent-Events.git
cd Server-Sent-Event
```

### 2. Build the project

```bash
mvn clean install -DskipTests
```

### 3. Run the application

```bash
mvn spring-boot:run
```

You should see:

```
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
...
Started SseDemoApplication in 2.3 seconds
```

### 4. Open the dashboard

```
http://localhost:8080
```

The dashboard connects automatically and starts receiving live events.

### 5. Try the API (optional)

```bash
# Broadcast a message to all connected clients
curl -X POST http://localhost:8080/sse/publish/broadcast \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello from terminal!", "severity": "SUCCESS"}'

# Check server stats
curl http://localhost:8080/sse/stats
```

---

## 📡 API Reference

### `GET /sse/subscribe`

Opens a persistent SSE stream. Returns `text/event-stream`.

**Query Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `topics` | `string` | `stocks,logs` | Comma-separated list of topics to subscribe to |
| `timeout` | `long` | `1800000` | Connection timeout in milliseconds (0 = no timeout) |

**Example:**

```bash
curl -N -H "Accept: text/event-stream" \
  "http://localhost:8080/sse/subscribe?topics=stocks,logs"
```

**First event received (always):**

```
event: connected
data: {
  "type": "connected",
  "clientId": "a1b2c3d4",
  "message": "Connected to SSE stream. Topics: stocks,logs",
  "data": {
    "clientId": "a1b2c3d4",
    "topics": ["stocks", "logs"],
    "serverTime": "2024-03-15T10:30:00Z",
    "stockPrices": { "AAPL": 185.50, "GOOGL": 141.20, ... }
  },
  "timestamp": "2024-03-15T10:30:00Z"
}
```

---

### `POST /sse/publish/broadcast`

Sends a message to **all** connected clients.

**Request Body:**

```json
{
  "message": "System maintenance in 5 minutes",
  "severity": "WARN"
}
```

**Response:**

```json
{
  "broadcast": true,
  "activeClients": 5,
  "message": "System maintenance in 5 minutes"
}
```

---

### `POST /sse/publish/notify/{clientId}`

Sends a notification to **one specific client**.

**Path Variable:** `clientId` — the 8-character ID received in the `connected` event.

**Request Body:**

```json
{
  "message": "Your report is ready to download",
  "severity": "SUCCESS"
}
```

**Response:**

```json
{
  "sent": true,
  "clientId": "a1b2c3d4",
  "message": "Your report is ready to download"
}
```

---

### `POST /sse/publish/topic/{topic}`

Sends a message to all clients subscribed to a specific **topic**.

**Example topics:** `stocks`, `logs`, or any custom topic name.

**Request Body:**

```json
{
  "message": "New stock split announcement"
}
```

---

### `GET /sse/stats`

Returns real-time server statistics.

**Response:**

```json
{
  "activeClients": 3,
  "totalConnections": 12,
  "totalDisconnections": 9,
  "topics": {
    "stocks": 3,
    "logs": 2
  },
  "serverTime": "2024-03-15T10:30:00Z"
}
```

---

### `GET /sse/stocks/prices`

Returns the current simulated stock prices snapshot.

**Response:**

```json
{
  "AAPL": 185.73,
  "GOOGL": 140.91,
  "TSLA": 247.32,
  "MSFT": 416.05,
  "AMZN": 179.44
}
```

---

## 📨 SSE Event Types

Every event follows this envelope structure:

```json
{
  "id": "uuid-v4",
  "type": "stock | log | notification | broadcast | heartbeat | connected",
  "data": { },
  "message": "string (optional)",
  "severity": "INFO | WARN | ERROR | SUCCESS",
  "clientId": "string (optional)",
  "timestamp": "ISO-8601"
}
```

### Event Breakdown

#### `connected`
Sent immediately when a client subscribes. Contains the `clientId` and initial stock prices.

#### `stock`
Published every 1.5 seconds to the `stocks` topic.

```json
{
  "type": "stock",
  "data": {
    "symbol": "AAPL",
    "price": 185.73,
    "change": 0.23,
    "changePercent": 0.12,
    "volume": 482391,
    "timestamp": "2024-03-15T10:30:01Z"
  }
}
```

#### `log`
Published every 2 seconds to the `logs` topic. Simulates system log messages.

```json
{
  "type": "log",
  "message": "[WARN] High memory usage detected: 78% of heap allocated",
  "severity": "WARN",
  "timestamp": "2024-03-15T10:30:02Z"
}
```

#### `heartbeat`
Broadcast to all clients every 15 seconds. Keeps the connection alive through proxies and includes live server stats.

```json
{
  "type": "heartbeat",
  "data": {
    "activeClients": 3,
    "totalConnections": 12,
    "totalDisconnections": 9,
    "topics": { "stocks": 3, "logs": 2 },
    "serverTime": "2024-03-15T10:30:15Z"
  }
}
```

#### `notification` / `broadcast`
Triggered via the REST API. Delivered to a specific client or all clients respectively.

---

## 🔬 How It Works — Core Concepts

### SseClientRegistry — The Heart of It

The `SseClientRegistry` is the central component managing all SSE connections. It uses:

- **`ConcurrentHashMap<String, SseEmitter>`** — maps `clientId` to its emitter; safe for concurrent reads/writes
- **`ConcurrentHashMap<String, Set<String>>`** — maps `topic → Set<clientId>` for pub/sub
- **`CopyOnWriteArraySet`** — per-topic subscriber list; safe for concurrent iteration during publish

```java
// Every emitter gets three lifecycle callbacks:
emitter.onCompletion(() -> removeClient(clientId));  // Client closed connection
emitter.onTimeout(()   -> { emitter.complete(); removeClient(clientId); });
emitter.onError(ex     -> removeClient(clientId));  // Dead connection — auto-cleanup
```

Dead clients are **automatically removed** when a send fails with `IOException`, preventing memory leaks.

### SseEmitter Send Format

Each event is sent using Spring's structured event builder:

```java
emitter.send(
    SseEmitter.event()
        .id(eventId)            // Enables Last-Event-ID for resumability
        .name(event.getType())  // SSE event name → addEventListener("stock", handler)
        .data(jsonString)       // Payload
        .reconnectTime(3000)    // Tells browser to retry after 3s on disconnect
);
```

### Topic-Based Pub/Sub Flow

```
Client A subscribes to: stocks, logs
Client B subscribes to: stocks
Client C subscribes to: logs

StockMarketService calls:
    registry.publishToTopic("stocks", event)
    → delivers to Client A and Client B only

LogStreamService calls:
    registry.publishToTopic("logs", event)
    → delivers to Client A and Client C only
```

### Browser Auto-Reconnect (EventSource)

The browser's native `EventSource` API automatically reconnects if the connection drops. The `reconnectTime(3000)` hint tells it to wait 3 seconds before retrying.

The frontend also implements **custom exponential backoff** on the `onerror` handler:

```javascript
evtSource.onerror = () => {
    scheduleReconnect();  // 1s → 2s → 4s → 8s → ... → max 30s
};
```

---

## ⚙ Configuration

`src/main/resources/application.properties`

```properties
# Server port
server.port=8080

# SSE: don't let Spring kill async requests prematurely
spring.mvc.async.request-timeout=1800000   # 30 minutes

# Actuator health check
management.endpoints.web.exposure.include=health,info,metrics
management.endpoint.health.show-details=always

# Logging
logging.level.com.demo.sse=DEBUG
```

### Thread Pool (WebConfig.java)

```java
executor.setCorePoolSize(10);    // Always-on threads
executor.setMaxPoolSize(200);    // Max concurrent SSE connections
executor.setQueueCapacity(50);   // Queue when pool is full
```

Tune `maxPoolSize` based on your expected concurrent SSE connections. Each active connection holds one thread for its lifetime. For very high concurrency (1000+), consider switching to **Spring WebFlux** (reactive SSE with `Flux<ServerSentEvent>`).

### CORS

Currently open (`*`) for development. For production, restrict to your domain:

```java
// WebConfig.java
config.setAllowedOriginPatterns(List.of("https://yourdomain.com"));
```

---

## 🖼 Frontend (Live Dashboard)

The dashboard lives at `src/main/resources/static/index.html` and is served automatically by Spring Boot's static resource handler at `http://localhost:8080`.

**Zero external dependencies** — pure HTML, CSS, and vanilla JavaScript.

### Key frontend patterns:

**Connecting to SSE:**
```javascript
const evtSource = new EventSource('/sse/subscribe?topics=stocks,logs');
```

**Listening to typed events:**
```javascript
// Named event → use addEventListener
evtSource.addEventListener('stock', (e) => {
    const payload = JSON.parse(e.data);
    updateStockCard(payload.data);
});

// Generic fallback
evtSource.onmessage = (e) => console.log(e.data);
```

**Error handling & reconnect:**
```javascript
evtSource.onerror = () => {
    setStatus('error', 'Disconnected');
    scheduleReconnect();  // exponential backoff
};
```

---

## 🏭 Production Considerations

### 1. Proxy / Load Balancer Configuration

SSE requires the connection to stay alive. Configure your proxy to disable buffering:

**Nginx:**
```nginx
location /sse/ {
    proxy_pass          http://localhost:8080;
    proxy_http_version  1.1;
    proxy_set_header    Connection "";
    proxy_buffering     off;
    proxy_cache         off;
    proxy_read_timeout  1800s;
    proxy_send_timeout  1800s;
    chunked_transfer_encoding on;
}
```

**AWS ALB / API Gateway:** SSE is not well-supported. Use **AWS CloudFront** or a direct EC2/ECS setup with an NLB instead.

### 2. Horizontal Scaling

SSE connections are in-memory. If you run multiple instances, each client is tied to one instance. To broadcast across all instances, use a **message broker**:

- **Redis Pub/Sub** — lightweight, fast
- **Apache Kafka** — durable, replay-capable
- **RabbitMQ** — rich routing

Pattern: each instance subscribes to a Redis channel; when a broadcast is requested, it publishes to Redis; all instances receive it and forward to their local SSE clients.

### 3. Connection Limits

Each SSE connection holds one thread (with the default `ThreadPoolTaskExecutor`). For higher scale:

- Use **Spring WebFlux** with `Flux<ServerSentEvent>` (non-blocking, no thread-per-connection)
- Or increase the pool size + use virtual threads (Java 21+)

### 4. Authentication

Add a `BearerTokenFilter` or Spring Security to validate the SSE subscription request:

```java
// application.properties
spring.security.user.name=admin
spring.security.user.password=secret
```

Or validate a JWT in a `HandlerInterceptor` before the emitter is created.

### 5. Monitoring

The `/actuator/health` and `/sse/stats` endpoints give real-time observability. Connect to Prometheus + Grafana for dashboards:

```properties
management.endpoints.web.exposure.include=health,info,metrics,prometheus
```

---

## ⚖ SSE vs WebSocket vs Polling

| Feature | SSE | WebSocket | Long Polling |
|---------|-----|-----------|--------------|
| Direction | Server → Client only | Bidirectional | Server → Client |
| Protocol | HTTP/1.1 | ws:// (upgrade) | HTTP |
| Auto-reconnect | ✅ Built-in (browser) | ❌ Manual | ❌ Manual |
| Proxy-friendly | ✅ Standard HTTP | ⚠ Needs config | ✅ |
| Binary support | ❌ Text only | ✅ | ❌ |
| Browser support | ✅ All modern | ✅ All modern | ✅ All |
| Spring support | `SseEmitter` | `WebSocketHandler` | `DeferredResult` |
| Complexity | Low | Medium | Low |
| Ideal for | Feeds, logs, notifications | Chat, gaming, collab | Fallback only |

**Use SSE when:** You need to push updates from server to client and don't need the client to send messages back over the same connection.

**Use WebSocket when:** You need full bidirectional real-time communication (e.g., chat, multiplayer games).

---

## 🤝 Contributing

Contributions are welcome! Here's how:

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/my-feature`
3. Commit your changes: `git commit -m 'Add: my feature'`
4. Push to the branch: `git push origin feature/my-feature`
5. Open a Pull Request

**Ideas for contribution:**
- Redis pub/sub for multi-instance broadcasting
- WebFlux/reactive SSE variant
- JWT authentication for the subscribe endpoint
- Docker + docker-compose setup
- Unit and integration tests
- Metrics export to Prometheus

---

## 📄 License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

---

## 🙋 FAQ

**Q: The browser shows "ERR_INCOMPLETE_CHUNKED_ENCODING"**
A: Your proxy is buffering the response. See the Nginx config in [Production Considerations](#1-proxy--load-balancer-configuration).

**Q: Events stop after ~30 seconds**
A: A proxy is closing the idle connection. Either configure the proxy's `read_timeout` or lower the heartbeat interval (default 15s).

**Q: How do I test SSE from the terminal?**
```bash
curl -N -H "Accept: text/event-stream" http://localhost:8080/sse/subscribe
```
The `-N` flag disables buffering so you see events as they arrive.

**Q: Can I use SSE with HTTP/2?**
A: Yes — HTTP/2 multiplexes streams, so SSE works well and doesn't consume an extra TCP connection. Spring Boot supports HTTP/2 with `server.http2.enabled=true`.

**Q: What happens if the server restarts?**
A: The browser's `EventSource` automatically reconnects (using `retry: 3000` hint). The client gets a new `clientId` and re-subscribes to its topics.

---

<p align="center">Built with ☕ and Spring Boot · Star ⭐ if you found this useful</p>
