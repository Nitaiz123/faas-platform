# faas-platform — Serverless Function-as-a-Service Platform

A **production-grade serverless FaaS platform** built from scratch in Go, implementing the core architecture of AWS Lambda / Google Cloud Functions. Features process-based isolation, a concurrent work scheduler with retry logic, and a full HTTP gateway API.

[![CI](https://github.com/Nitaiz123/faas-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Nitaiz123/faas-platform/actions)
[![Go](https://img.shields.io/badge/go-1.22+-00ADD8)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Architecture

```
                         ┌─────────────────────────────────────────┐
HTTP Client              │           FaaS Gateway                   │
    │                    │                                          │
    │ POST /functions     │  ┌──────────┐    ┌───────────────────┐  │
    │─────────────────────▶  │ Registry │    │    Scheduler      │  │
    │                    │  │ (metadata│    │                   │  │
    │ POST /:id/invoke    │  │  store)  │    │  Worker Pool (N)  │  │
    │─────────────────────▶  └──────────┘    │  ┌─────────────┐  │  │
    │                    │       │           │  │  Work Queue │  │  │
    │◀────────────────────│       │           │  └─────────────┘  │  │
    │  JSON response      │       ▼           │  Retry + Backoff  │  │
                         │  ┌──────────┐    │  Concurrency Sem. │  │
                         │  │ Sandbox  │◀───│                   │  │
                         │  │          │    └───────────────────┘  │
                         │  │ Process  │                           │
                         │  │ Isolation│                           │
                         │  │ Timeout  │                           │
                         │  │ Env Vars │                           │
                         │  └──────────┘                           │
                         └─────────────────────────────────────────┘
```

---

## Key Technical Features

| Feature | Implementation |
|---------|---------------|
| **Process Isolation** | Each invocation runs in a separate subprocess with its own PID namespace and process group |
| **Multi-Runtime** | Go (compile + run), Python3, Node.js, built-in handlers |
| **Resource Limits** | Memory (MB), CPU (millicores), execution timeout via `context.WithTimeout` |
| **Retry Logic** | Exponential backoff: 100ms → 200ms → 400ms per retry |
| **Concurrency Control** | Per-function semaphore limits max concurrent invocations |
| **Async Invocations** | Fire-and-forget mode returns 202 Accepted immediately |
| **Scale-to-Zero** | Functions consume no resources when not invoked |
| **Metrics** | Prometheus-compatible: submitted, completed, failed, retried, latency |
| **Function Versioning** | Re-deploying same name increments version atomically |

---

## API Reference

### Deploy a Function

```bash
curl -X POST http://localhost:8080/functions \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hello-world",
    "runtime": "go",
    "handler": "hello",
    "limits": {"memory_mb": 128, "timeout_sec": 30}
  }'
```

### Invoke a Function (Sync)

```bash
curl -X POST http://localhost:8080/functions/hello-world/invoke \
  -H "Content-Type: application/json" \
  -d '{"name": "Alice"}'
```

### Invoke Asynchronously

```bash
curl -X POST http://localhost:8080/functions/hello-world/invoke-async \
  -d '{"name": "Bob"}'
# Returns 202 Accepted immediately
```

### List Functions

```bash
curl http://localhost:8080/functions
```

### Platform Metrics

```bash
curl http://localhost:8080/metrics
```

---

## Supported Runtimes

| Runtime | Value | Description |
|---------|-------|-------------|
| Go | `"go"` | Compiled binary, fastest cold start |
| Python | `"python"` | Python 3.x interpreter |
| Node.js | `"node"` | Node.js runtime |
| Built-in | `"go"` + known handler | Platform-managed handlers (echo, hello, etc.) |

---

## Running Locally

```bash
git clone https://github.com/Nitaiz123/faas-platform.git
cd faas-platform
go build -o faas-gateway ./cmd/gateway
./faas-gateway --addr :8080 --workers 10
```

## Running Tests

```bash
go test ./tests/... -v
```

---

## Project Structure

```
faas-platform/
├── cmd/gateway/
│   └── main.go                  # Entry point
├── internal/
│   ├── registry/
│   │   └── registry.go          # Function metadata store
│   ├── sandbox/
│   │   └── sandbox.go           # Process isolation + code generation
│   ├── scheduler/
│   │   └── scheduler.go         # Work queue + worker pool + retry
│   └── runtime/
│       └── gateway.go           # HTTP API gateway
├── pkg/types/
│   └── types.go                 # Shared data types
└── tests/
    └── faas_test.go             # 19 unit + integration tests
```

---

## How It Compares to AWS Lambda

| Concept | AWS Lambda | This Project |
|---------|-----------|--------------|
| Function isolation | Firecracker MicroVM | OS process + process group |
| Cold start | Container init | Process spawn + optional compile |
| Concurrency | Reserved concurrency | Per-function semaphore |
| Retry | Dead letter queues | Exponential backoff |
| Runtimes | Managed containers | Go/Python/Node subprocess |
| Scaling | Auto-scaling groups | Worker pool (configurable) |

---

## License

MIT — see [LICENSE](LICENSE)
