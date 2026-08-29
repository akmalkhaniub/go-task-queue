# ⚡ Go Distributed Task Queue & Worker Engine

A concurrent, high-throughput asynchronous task processing engine built in Go. Demonstrates foundational distributed systems paradigms: priority queues using binary heaps (`container/heap`), exponential backoff retries, buffered channel worker pools, thread-safe state tracking, and graceful context-driven shutdown.

---

## ✨ Features & Go Paradigms

- **Thread-Safe Binary Heap Priority Queue (`container/heap`):**
  - O(log N) task insertion and extraction. Tasks with higher priority run first.
- **Worker Pool Architecture:**
  - Buffered job dispatching via Go channels (`chan *Task`).
  - Worker goroutines scale horizontally without thread thrashing.
- **Resilience & Retry Policy:**
  - Automatic exponential backoff scheduling ($2^{\text{retry}} \times \text{base delay}$) for intermittent errors.
  - Configurable `max_retries` with permanent failure state transitions.
- **HTTP REST Management API:**
  - `POST /tasks`: Enqueue individual tasks with custom payload and priority.
  - `POST /tasks/simulate`: Submit a multi-priority batch to watch the engine in action.
  - `GET /tasks`: Query execution statuses and results.
  - `GET /stats`: Real-time worker pool metrics (active workers, queue depth, completed counts).
- **Graceful Worker Drain:**
  - Leverages `context.Context` and `sync.WaitGroup` to allow running tasks to complete cleanly on `SIGINT`/`SIGTERM`.

---

## 🏗️ System Architecture

```
                       +-------------------------------+
                       |      HTTP REST API Client     |
                       +---------------+---------------+
                                       |
                                       v
                       +-------------------------------+
                       |  Priority Queue (Binary Heap) |
                       |  [Critical > High > Standard] |
                       +---------------+---------------+
                                       |
                                       v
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
                                       v
                       +-------------------------------+
                       |   Task Store & Retry Engine   |
                       |  (Exponential Backoff Requeue)|
                       +-------------------------------+
```

---

## 🚀 Quick Start

### 1. Start the Engine

```bash
go run main.go --port=8081 --workers=4
```

### 2. Submit a Task

```bash
curl -X POST http://localhost:8081/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "send-email",
    "priority": 10,
    "max_retries": 3,
    "payload": {
      "to": "user@example.com",
      "subject": "Welcome to Go Distributed Systems!"
    }
  }'
```

**Response:**
```json
{
  "message": "Task queued successfully",
  "task_id": "a9e145b204f128c7",
  "status": "PENDING"
}
```

### 3. Trigger Batch Simulation

```bash
curl -X POST http://localhost:8081/tasks/simulate
```

### 4. Check Engine Metrics

```bash
curl http://localhost:8081/stats
```

**Output:**
```json
{
  "total_workers": 4,
  "active_workers": 0,
  "queue_depth": 0,
  "completed_tasks": 10,
  "failed_tasks": 0,
  "retried_tasks": 1
}
```

---

## 🧪 Running Tests

```bash
# Run unit & concurrency tests
go test -v ./...

# Run with race detector
go test -race ./...
```

---

## 📄 License
MIT License.
