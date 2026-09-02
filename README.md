# ⚡ Go Distributed Task Queue & Workflow Engine (v2)

A concurrent, high-throughput asynchronous task processing and DAG workflow engine built in Go. Demonstrates foundational distributed systems paradigms: priority queues using binary heaps (`container/heap`), **Directed Acyclic Graph (DAG) Pipeline Execution**, **Cron Recurring Scheduling**, **Dead-Letter Queue (DLQ)** with replay capabilities, exponential backoff retries, and graceful context-driven shutdown.

---

## ✨ Features & Go Paradigms

- **🌳 DAG Workflow Pipeline Engine (`pkg/dag`):**
  - Multi-step job graph execution where tasks declare prerequisites (`DependsOn: ["fetch-step"]`).
  - Executes independent parallel branches concurrently and fans into dependent downstream tasks upon completion.
- **⏰ Recurring Cron Scheduler (`pkg/cron`):**
  - Manages periodic and scheduled tasks on custom intervals (e.g. `@every 10s`, `@hourly`).
- **💀 Dead-Letter Queue (DLQ) & Replay Engine (`pkg/dlq`):**
  - Automatically isolates failed tasks that exceed `max_retries`.
  - Provides REST endpoints to inspect failure rationales and replay quarantined tasks back into the worker pool.
- **Thread-Safe Binary Heap Priority Queue (`container/heap`):**
  - $O(\log N)$ task insertion and extraction. Tasks with higher priority run first (`Critical > High > Standard > Low`).
- **Worker Pool Architecture:**
  - Buffered job dispatching via Go channels (`chan *Task`).
  - Worker goroutines scale horizontally without thread thrashing.
- **Resilience & Exponential Backoff:**
  - Automatic exponential backoff scheduling ($2^{\text{retry}} \times \text{base delay}$) for intermittent errors.
- **HTTP REST Management API:**
  - Tasks: `POST /tasks`, `POST /tasks/simulate`, `GET /tasks`, `GET /stats`
  - Workflows: `POST /workflows`, `GET /workflows`, `GET /workflows/{id}`
  - DLQ: `GET /dlq`, `POST /dlq/replay/{id}`
  - Cron: `GET /cron/jobs`

---

## 🏗️ System Architecture

```
                       +-------------------------------+
                       |      HTTP REST API Client     |
                       +---------------+---------------+
                                       |
                   +-------------------+-------------------+
                   |                   |                   |
                   v                   v                   v
         +-------------------+ +-------------------+ +-------------------+
         | Standard Priority | | DAG Workflow Graph| |  Cron Scheduler   |
         |       Queue       | |   Dependencies    | |  (Ticker Loop)    |
         +---------+---------+ +---------+---------+ +---------+---------+
                   \                   |                   /
                    \                  |                  /
                     v                 v                 v
                       +-------------------------------+
                       |      Dispatcher Goroutine     |
                       +---------------+---------------+
                                       |
                                (Job Channel)
                                       |
         +-----------------------------+-----------------------------+
         |                             |                             |
         v                             v                             v
+------------------+          +------------------+          +------------------+
|  Worker #1 (Go)  |          |  Worker #2 (Go)  |          |  Worker #3 (Go)  |
+--------+---------+          +--------+---------+          +--------+---------+
         |                             |                             |
         +-----------------------------+-----------------------------+
                                       |
                   +-------------------+-------------------+
                   |                                       |
                   v                                       v
         +-------------------+                   +-------------------+
         | Task Store (Done) |                   |  Dead-Letter DLQ  |
         |                   |                   | (Quarantine/Retry)|
         +-------------------+                   +-------------------+
```

---

## 🚀 Quick Start

### 1. Start the Engine

```bash
go run main.go --port=8081 --workers=4
```

### 2. Submit a Multi-Step DAG Workflow (ETL Pipeline)

```bash
curl -X POST http://localhost:8081/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Daily ETL Pipeline",
    "nodes": [
      { "id": "fetch", "type": "fetch-data", "depends_on": [] },
      { "id": "transform", "type": "transform-data", "depends_on": ["fetch"] },
      { "id": "pdf", "type": "generate-pdf", "depends_on": ["transform"] },
      { "id": "notify", "type": "send-email", "depends_on": ["pdf"] }
    ]
  }'
```

**Response:**
```json
{
  "message": "DAG Workflow submitted and executing",
  "workflow_id": "c8f1e902b4d18301",
  "nodes_count": 4
}
```

### 3. Check Workflow Progress

```bash
curl http://localhost:8081/workflows/c8f1e902b4d18301
```

### 4. Inspect Dead-Letter Queue (DLQ) & Replay

```bash
# List quarantined tasks
curl http://localhost:8081/dlq

# Replay a quarantined task
curl -X POST http://localhost:8081/dlq/replay/dead-1
```

---

## 🧪 Running Tests

```bash
go test -v ./...
go test -race ./...
```

---

## 📄 License
MIT License.
