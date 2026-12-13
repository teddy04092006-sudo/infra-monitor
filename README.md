# Lightweight Infrastructure & API Health Monitor

*Công cụ giám sát tài nguyên server & cảnh báo tự động — một binary Go duy nhất, không cần CGO.*

A self-contained uptime monitor: concurrent HTTP/TLS health checks, time-series storage in SQLite,
anti-flapping alerts (console / Telegram / Discord), a real-time WebSocket dashboard and a public
status page — all embedded in one static Go binary (~15 MB Docker image).

## Features

- **Concurrent checker** — one scheduler goroutine per monitor, a bounded worker pool, channel pipeline.
- **Precise metrics** — latency (ms), HTTP status, **TLS certificate days remaining**.
- **Anomaly detection** — 24h uptime %, average and **P95** latency.
- **Anti-flapping alerts** — `CRITICAL` after N consecutive failures (default 2) or SSL < 15 days;
  `WARNING` when latency exceeds the 24h P95 (and 1.5× the mean, and ≥ 200 ms) for 2 samples in a row.
- **Real-time UI** — Tailwind + Chart.js, pushed over WebSocket (`/ws`), no refresh needed.
- **Zero-config demo** — 8 sample endpoints + 24h of history seeded on first start.
- **Pure-Go SQLite** (`modernc.org/sqlite`) — `CGO_ENABLED=0`, tiny image.

## Quick start

```bash
docker-compose up -d --build        # then open http://localhost:8080
```

Without Docker (Go 1.22+):

```bash
go mod tidy
go run ./cmd/monitor
```

> The first `go mod tidy` needs internet access to download dependencies and create `go.sum`.
> The demo includes real endpoints (GitHub API, Google, Cloudflare); if the machine is offline they
> will simply show as down — the simulated `/demo/*` services still work.

### Configuration (environment variables)

| Variable | Default | Description |
|---|---|---|
| `ADDR` | `:8080` | Listen address |
| `DB_PATH` | `monitor.db` (`/data/monitor.db` in Docker) | SQLite file |
| `SEED_DEMO` | `true` | Seed demo monitors/history when the DB is empty |
| `WORKERS` | `16` | Size of the checker worker pool |
| `RETENTION_DAYS` | `30` | Check logs older than this are purged hourly |
| `ADMIN_TOKEN` | *(empty)* | If set, `POST`/`DELETE` need `Authorization: Bearer <token>` (or `X-API-Key`) |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | | Telegram notifications |
| `DISCORD_WEBHOOK_URL` | | Discord notifications |
| `ALERT_CONSECUTIVE_FAILURES` | `2` | Failures in a row before `CRITICAL` |
| `ALERT_SLOW_CONSECUTIVE` | `2` | Slow samples in a row before `WARNING` |
| `ALERT_SSL_WARN_DAYS` | `15` | SSL expiry threshold |

Alerts are **always** printed to the console and stored in the DB, so everything works offline.

## REST API

| Method | Path | Description |
|---|---|---|
| GET | `/api/monitors` | Monitors with 24h stats, last check and last 30 samples |
| POST | `/api/monitors` | Create `{name,url,method,intervalSeconds,timeoutMs,expectedStatus}` |
| DELETE | `/api/monitors/{id}` | Delete a monitor and its history |
| GET | `/api/monitors/{id}/metrics?hours=1&points=300` | Down-sampled latency series + stats |
| POST | `/api/monitors/{id}/ping` | Run a check immediately |
| GET | `/api/incidents?limit=50` | Incident history (open first) |
| GET | `/ws` | WebSocket: `check`, `incident`, `monitors_changed` events |

## Architecture — worker pool & concurrency

```mermaid
flowchart LR
    subgraph Schedulers["1 goroutine per monitor"]
        S1[ticker: Auth 10s]
        S2[ticker: GitHub 30s]
        S3[ticker: ...]
    end
    S1 & S2 & S3 -- "jobs chan Monitor" --> P
    subgraph P["Worker pool (N goroutines)"]
        W1[worker] --- W2[worker] --- W3[worker]
    end
    P -- "results chan" --> C[Collector goroutine]
    C --> A[Alerter: streaks, P95, SSL]
    A -->|incident| N[Console / Telegram / Discord]
    C --> DB[(SQLite)]
    A --> DB
    C -- events --> H[WebSocket Hub]
    H --> B[Browser dashboard]
    API[REST API] --> DB
    API -- "ping / add / delete" --> C
```

- **Schedulers** (`Engine.loop`) tick per monitor interval and push jobs on a buffered channel.
- **Workers** (`Engine.worker`) pull jobs and run `Check()` with a per-request `context` timeout, so a
  hanging endpoint never blocks the others.
- A **single collector** persists results, runs the alerter and publishes events. Serialising writes
  matches SQLite's single-writer model and keeps alert state race-free.
- Everything is tied to one root `context.Context` and a `sync.WaitGroup`: `SIGTERM` cancels the
  context and `Engine.Wait()` drains all goroutines for a clean shutdown.

### Alert state machine

```mermaid
stateDiagram-v2
    [*] --> Healthy
    Healthy --> Suspect: 1st failure (ignored)
    Suspect --> Healthy: success
    Suspect --> Incident: 2nd consecutive failure → CRITICAL
    Incident --> Healthy: success → resolved
```

## Data model (ERD)

```mermaid
erDiagram
    Monitors ||--o{ CheckLogs : "has"
    Monitors ||--o{ IncidentAlerts : "raises"
    Monitors {
        int id PK
        text name
        text url
        text method
        int intervalSeconds
        int timeoutMs
        int expectedStatus
        bool isActive
        datetime createdAt
    }
    CheckLogs {
        int id PK
        int monitorId FK
        int statusCode
        int responseTimeMs
        bool isUp
        int sslDaysRemaining
        text errorMessage
        datetime checkedAt
    }
    IncidentAlerts {
        int id PK
        int monitorId FK
        text kind "DOWN | SLOW | SSL"
        text severity "WARNING | CRITICAL"
        text message
        bool isResolved
        datetime triggeredAt
        datetime resolvedAt
    }
```

`kind` is a small addition to the required columns so the alerter can open/resolve each condition
independently. Timestamps are stored as Unix milliseconds.

## Project layout

```
cmd/monitor/        entrypoint, wiring, graceful shutdown
internal/models/    shared types
internal/storage/   SQLite store, stats (uptime/avg/P95), demo seed
internal/checker/   HTTP+TLS probe, scheduler + worker pool
internal/alerter/   anti-flapping, anomaly detection, notifications
internal/api/       REST, WebSocket hub, simulated /demo/* services
web/                index.html embedded with //go:embed
```

## Notes & limitations

- Monitors can target any URL the host can reach (including private IPs). Set `ADMIN_TOKEN` and/or put
  the service behind a reverse proxy before exposing it publicly.
- The dashboard loads Tailwind and Chart.js from CDNs, so the browser needs internet access.
- P95 alerts need ≥ 20 samples in the last 24h before they are trusted.
- Alert streaks live in memory and reset on restart; open incidents persist in the DB.

---

## 🇻🇳 Chạy nhanh

```bash
docker-compose up -d --build
# mở http://localhost:8080
```

Lần đầu khởi động, hệ thống tự nạp 8 endpoint mẫu và dữ liệu 24 giờ gần nhất. Đặt `TELEGRAM_BOT_TOKEN` +
`TELEGRAM_CHAT_ID` hoặc `DISCORD_WEBHOOK_URL` để nhận cảnh báo; nếu không, cảnh báo vẫn được in ra console
và lưu vào CSDL. Chạy không Docker: `go mod tidy && go run ./cmd/monitor` (cần Go 1.22+ và internet cho lần
tải thư viện đầu tiên).

## Architecture Overview

`infra-monitor` is a single-binary **Go** uptime and TLS monitoring service:
- **Scheduler & Worker Pool (`cmd/`, `internal/`)**: Spawns bounded concurrent goroutines for HTTP/TLS health checks.
- **Storage & Anomaly Detection**: Persists time-series metrics in SQLite and computes 24h uptime, mean latency, and P95 latency with anti-flapping alert rules.
- **Real-Time UI (`web/`)**: Serves an embedded WebSocket dashboard and public status page.

## Local Setup & Verification

```bash
# Option 1: Docker Compose
docker-compose up -d --build

# Option 2: Go CLI
go mod download
go test ./...
go run ./cmd/...
```

[![CI](https://github.com/teddy04092006-sudo/infra-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/teddy04092006-sudo/infra-monitor/actions/workflows/ci.yml)
