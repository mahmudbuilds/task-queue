# Task Queue

![Runtime: Bun](https://img.shields.io/badge/Runtime-Bun-f9f1e1?style=flat-square&logo=bun&logoColor=000000)
![Language: TypeScript](https://img.shields.io/badge/Language-TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white)
![Storage: SQLite WAL](https://img.shields.io/badge/Storage-SQLite%20(WAL)-003B57?style=flat-square&logo=sqlite&logoColor=white)
![Dependencies: Zero](https://img.shields.io/badge/Runtime%20Dependencies-0-2ea44f?style=flat-square)

A lightweight, persistent distributed task queue built from scratch in **TypeScript** with **Bun** and **SQLite**—with zero runtime dependencies.

Designed to demonstrate core distributed-systems reliability primitives: **atomic job claiming**, **visibility timeouts for crash recovery**, **exponential backoff**, **dead-letter queue (DLQ) semantics**, and **attempt fencing** to prevent stale workers from corrupting job state.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Producer"] -->|"POST /jobs, GET /jobs"| API
    subgraph Broker["HTTP Broker (src/broker.ts)"]
        API["Bun.serve HTTP API"]
        Sweeper["Background Sweeper (every 3s)"]
    end
    API <--> DB[("SQLite WAL (queue.db)")]
    Sweeper <--> DB
    Worker1["Worker 1 (src/worker.ts)"] -->|"claim / complete / fail"| API
    Worker2["Worker N (src/worker.ts)"] -->|"claim / complete / fail"| API
```

### Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /jobs
    PENDING --> RUNNING : POST /jobs/claim (attempts + 1, 10s lease)
    RUNNING --> COMPLETED : POST /jobs/:id/complete
    RUNNING --> PENDING : Failure or timeout (retries left, backoff)
    RUNNING --> DEAD : Failure or timeout (retries exhausted)
    COMPLETED --> [*]
    DEAD --> [*]
```

---

## Key Engineering Features

- **Atomic Job Claiming (`db.transaction`)**: Workers pull jobs via `POST /jobs/claim`, which selects the oldest eligible `PENDING` job (`run_at <= now`), transitions it to `RUNNING`, increments `attempts`, and sets a lease (`locked_until`) inside a single SQLite transaction—preventing double-delivery across concurrent workers.
- **Crash Recovery via Visibility Timeouts**: Every claimed job receives a `10s` visibility timeout (`VISIBILITY_TIMEOUT_MS`). A background sweeper runs every `3s` to detect `RUNNING` jobs whose lease has expired (`locked_until < now`) and either re-queues them with backoff or moves them to `DEAD`.
- **Exponential Backoff**: Failed and timed-out jobs are delayed using capped exponential backoff:
  `min(1000ms * 2^(attempts - 1), 30000ms)` (1s → 2s → 4s → 8s → 16s → 30s cap).
- **Dead-Letter Queue (DLQ) Handling**: Jobs that exceed `max_retries` (default `3`, meaning up to 4 total attempts) transition to `DEAD` with `last_error` preserved for inspection instead of retrying forever.
- **Stale-Worker Fencing (`409 Conflict`)**: Workers send their claimed `attempts` count when calling `/complete` or `/fail`. If a slow or partitioned worker finishes *after* the sweeper already reclaimed and re-dispatched the job, the broker rejects the stale update with `409 Conflict`.
- **SQLite Concurrency & Indexing**: Configured with `PRAGMA journal_mode = WAL` and `PRAGMA busy_timeout = 5000`, backed by composite indexes on `(status, run_at, created_at)` for claiming and `(status, locked_until)` for sweeping.

---

## Quick Start

### Prerequisites

- [Bun](https://bun.sh/) v1.x+

### 1. Install dependencies

```bash
bun install
```

### 2. Start the broker

```bash
bun run src/broker.ts
```

The broker starts on `http://localhost:3000`, initializes `queue.db` in WAL mode, and starts the 3-second background sweeper.

### 3. Start one or more workers

In a separate terminal (you can launch multiple instances to test concurrent claiming):

```bash
bun run src/worker.ts
```

### 4. Enqueue jobs and observe behavior

**Normal job (`send_email`)** — completes after ~2 seconds:

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "send_email", "payload": {"to": "alice@example.com"}}'
```

**Retry + Dead-Letter Queue demo (`always_fails`)** — retries with 1s → 2s backoff, then transitions to `DEAD`:

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "always_fails", "payload": {}, "max_retries": 2}'
```

**Crash recovery demo (`slow_task`)** — enqueue a 6-second task, terminate the worker mid-execution (`Ctrl+C`), and watch the sweeper reclaim and re-queue the job once the 10-second lease expires:

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "slow_task", "payload": {}}'
```

**Inspect queue state:**

```bash
curl http://localhost:3000/jobs
```

---

## HTTP API Reference

Base URL: `http://localhost:3000`

| Method | Endpoint | Description | Success Status |
| :--- | :--- | :--- | :--- |
| `POST` | `/jobs` | Enqueue a new job | `201 Created` |
| `GET` | `/jobs` | List all jobs (newest first) | `200 OK` |
| `POST` | `/jobs/claim` | Atomically claim the next ready job | `200 OK` |
| `POST` | `/jobs/:id/complete` | Mark a `RUNNING` job as `COMPLETED` | `200 OK` |
| `POST` | `/jobs/:id/fail` | Report failure; schedules retry or marks `DEAD` | `200 OK` |

### `POST /jobs`

```json
// Request
{
  "type": "send_email",
  "payload": { "to": "alice@example.com" },
  "max_retries": 3
}

// Response (201 Created)
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "type": "send_email",
  "status": "PENDING",
  "max_retries": 3
}
```

- `type` *(required, string)*: Handler name registered on the worker.
- `payload` *(optional, JSON)*: Job input serialized as JSON (defaults to `{}`).
- `max_retries` *(optional, non-negative integer)*: Retry budget after the initial attempt (defaults to `3`).

### `POST /jobs/claim`

Returns `{ "job": { ... } }` with `status: "RUNNING"`, incremented `attempts`, and `locked_until` set, or `{ "job": null }` if no jobs are ready.

### `POST /jobs/:id/complete`

```json
// Optional Request Body (enables stale-attempt fencing)
{
  "attempts": 1
}

// Response (200 OK)
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "COMPLETED"
}
```

Returns `404 Not Found` if the job does not exist, or `409 Conflict` if the job is no longer `RUNNING` or `attempts` does not match the current attempt.

### `POST /jobs/:id/fail`

```json
// Optional Request Body
{
  "error": "Database connection refused",
  "attempts": 1
}

// Response (200 OK)
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "PENDING",
  "attempts": 1,
  "last_error": "Database connection refused"
}
```

Returns `status: "PENDING"` when retries remain, `status: "DEAD"` once retries are exhausted, `404 Not Found` for unknown IDs, or `409 Conflict` on stale/non-running jobs.

---

## Database Schema

Stored in `queue.db` (SQLite, WAL mode) via `bun:sqlite`:

| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `TEXT PRIMARY KEY` | UUID v4 job identifier |
| `type` | `TEXT NOT NULL` | Job handler type |
| `payload` | `TEXT NOT NULL` | JSON-encoded job arguments |
| `status` | `TEXT NOT NULL` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, or `DEAD` |
| `attempts` | `INTEGER NOT NULL` | Number of times the job has been claimed |
| `max_retries` | `INTEGER NOT NULL` | Maximum retry attempts after the initial run |
| `run_at` | `INTEGER NOT NULL` | Unix timestamp (ms) when the job becomes eligible |
| `locked_until` | `INTEGER` | Lease expiration timestamp (ms) while `RUNNING` |
| `last_error` | `TEXT` | Most recent failure or timeout reason |
| `created_at` | `INTEGER NOT NULL` | Unix timestamp (ms) of enqueue |

**Indexes:**
- `idx_jobs_pending (status, run_at, created_at)` — accelerates FIFO job claiming.
- `idx_jobs_locked (status, locked_until)` — accelerates timed-out job sweeping.

---

## Project Structure

```text
task-queue/
├── src/
│   ├── db.ts        # SQLite initialization (WAL, busy_timeout), schema, indexes, Job type
│   ├── broker.ts    # HTTP API, transactional claim/complete/fail logic, backoff & sweeper
│   └── worker.ts    # Polling worker loop, task handler registry, fenced result reporting
├── package.json
└── tsconfig.json
```

---

## Type Checking

```bash
bun run typecheck
```

---

## Design Tradeoffs & Roadmap

- **Single-node persistence**: SQLite in WAL mode keeps operational overhead at zero while supporting atomic transactions and multiple concurrent HTTP workers; scaling to multi-broker deployments would replace `bun:sqlite` with PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED`) or Redis Streams.
- **Planned improvements**:
  - Lease heartbeats (`POST /jobs/:id/heartbeat`) for long-running jobs that legitimately exceed the visibility timeout.
  - Automated integration test suite covering concurrent claiming, crash recovery, backoff timing, and `409` fencing.
  - Priority queues, delayed scheduling (`run_at` parameter on `POST /jobs`), and DLQ replay endpoint.
  - Graceful shutdown (`SIGINT`/`SIGTERM`) so workers finish in-flight jobs before exiting.
