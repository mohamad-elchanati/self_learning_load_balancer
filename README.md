# Self-Learning Load Balancer (Go)

A reverse proxy that monitors backend response times and adapts its routing strategy automatically using an epsilon-greedy selector over multiple strategies:

- Least latency
- Least connections
- Predictive (latency trend + success rate)

The balancer continuously learns which strategy performs best and gradually shifts traffic to the best strategy while still exploring alternatives.

## Features

- Adaptive strategy selection (epsilon-greedy with decay)
- Health checks with configurable path and automatic backend availability tracking
- Circuit breaker per backend (failure threshold, cooldown, half-open)
- Sliding-window metrics with p95 latency and error rate, plus EMA latency/trend/success
- Built-in JSON metrics endpoint at `/_metrics`
- Optional Prometheus metrics at `/metrics`
- Optional periodic metrics snapshot export to JSON file
- Demo backend to simulate latency and failure rates
- Unit and end-to-end tests

---

## How it works (code walkthrough)

Key files and concepts:

- `cmd/self_learning_load_balancer/main.go`
  - Loads YAML config, creates `LoadBalancer`, starts HTTP server.
  - Handles graceful shutdown on SIGINT/SIGTERM.

- `internal/config/config.go`
  - Parses YAML config. Fields:
    - `listen_address`: the balancer listen address (e.g. `:8080`).
    - `health_check_interval`: how often to probe backends.
    - `request_timeout`: client timeout for health checks/proxying.
    - `strategies`: epsilon-greedy parameters (`epsilon`, `min_epsilon`, `decay`).
    - `backends`: list of `{id, url}` backends.
  - Applies sane defaults where values aren’t set.

- `internal/balancer/backend.go`
  - Defines a `Backend` with:
    - Reverse proxy to upstream
    - HTTP client & transport
    - Health bit, active connections counter
    - Metrics (EMA latency, latency trend, success rate)
  - `RecordObservation(latency, success)` updates EMAs after each request.
  - `Snapshot()` returns a thread-safe copy of the metrics.

- `internal/balancer/strategy.go`
  - `Strategy` interface: `Name()`, `SelectBackend(...)`.
  - Three strategies:
    - `LeastLatencyStrategy`: pick lowest EMA latency.
    - `LeastConnectionsStrategy`: pick fewest active connections (ties by latency).
    - `PredictiveStrategy`: combine latency, trend, and success rate.
  - `EpsilonGreedySelector`: chooses which strategy to use per request.
    - With probability `epsilon` explore (random strategy), otherwise exploit the best.
    - `Update(name, reward)` updates the running value of a strategy.
    - `SetExplorationRate(eps, minEps)` lets tests pin exploration (e.g. 0 for deterministic).

- `internal/balancer/balancer.go`
  - `LoadBalancer` owns backends and the selector.
  - Background health checks mark backends healthy/unhealthy.
  - `ServeHTTP` flow:
    1) `/_metrics`? return JSON metrics.
    2) Choose a healthy backend via the current strategy.
    3) Proxy request, measure latency, record success, compute reward.
    4) Update selector with observed reward.
  - `computeReward(latency, success)` favors faster, successful responses.

- `internal/balancer/recorder.go`
  - Wraps the `http.ResponseWriter` to capture response status codes.

---

## Requirements

- Go 1.21+ (tested with Go 1.22)

### Ubuntu install (if needed)

- Install Go:
  - `sudo apt update && sudo apt install -y golang-go`
- Verify: `go version`

### macOS (ARM/M-series) install

- Recommended via Homebrew:
  - `brew install go`
- Verify: `go version`

---

## Configuration

See `configs/backends.example.yaml`:

```yaml
listen_address: ":8080"
health_check_interval: 10s
health_check_path: "/"
request_timeout: 5s

strategies:
  epsilon: 0.2
  min_epsilon: 0.05
  decay: 0.995

circuit_breaker:
  failure_threshold: 5
  cooldown: 30s

metrics_window: 200

reward_weights:
  latency: 1.0
  success: 0.5
  trend: 0.0

prometheus:
  enabled: true
  path: /metrics

metrics_export:
  path: ""
  interval: 0s

backends:
  - id: backend-a
    url: http://localhost:9001
  - id: backend-b
    url: http://localhost:9002
```

- Set your own upstream backend URLs.
- Times accept Go duration strings (e.g. `200ms`, `2s`, `1m`).

---

## Running the demo locally

We provide a demo backend to simulate latency and failure rates.

1) Start two demo backends in separate terminals:

```bash
# Terminal 1 (fast and reliable)
go run ./cmd/demo_backend -port 9001 -delay 20ms -jitter 10ms -fail-rate 0.0

# Terminal 2 (slower and flaky)
go run ./cmd/demo_backend -port 9002 -delay 100ms -jitter 40ms -fail-rate 0.2
```

2) Start the load balancer:

```bash
go run ./cmd/self_learning_load_balancer -config configs/backends.example.yaml
```

3) Send traffic and watch adaptation:

```bash
# Generate some load
for i in $(seq 1 50); do curl -s http://localhost:8080/ > /dev/null; done

# Inspect metrics
curl -s http://localhost:8080/_metrics | jq .

# If Prometheus is enabled, scrape the Prom endpoint
curl -s http://localhost:8080/metrics | head
```

You should see the latency EMA for the faster backend shrink and the selector reward shifting to favor the strategy that routes more traffic to it.

---

## Running tests

```bash
# Ensure dependencies are synced
go mod tidy

# Run all tests from repo root (recommended)
go test ./...

# Run with race detector
go test -race ./...
```

Notes:
- If you run `go test` directly in the repo root and see `no Go files in .`, use `go test ./...` to test all packages recursively, or `cd` into a package directory (e.g., `internal/balancer/`) and run `go test` there.
- Tests cover strategies, selector learning behavior, configuration parsing, and an end-to-end proxy test using `httptest` servers.

---

## Troubleshooting

- Port already in use: change `listen_address` or demo backend ports.
- No healthy backends: ensure upstreams respond 2xx-3xx on the configured `health_check_path`.
- YAML parse error: validate indentation and strings.
- Prometheus not scraping: ensure `prometheus.enabled` is true and `prometheus.path` matches your scrape config.

---

## About the Go import paths in this repo

This project uses a local module path. You’ll see imports like:

```go
import (
    "self_learning_load_balancer/internal/balancer"
    "self_learning_load_balancer/internal/config"
)
```

These resolve locally within this repository because `go.mod` declares:

```go
module self_learning_load_balancer
```

Nothing is fetched from a Git host for these internal imports during local builds/tests. If you later publish the repo under a Git host (e.g., GitHub), you can change the module path accordingly and update imports if desired.

---

## Roadmap ideas

- Pluggable reward functions and strategy weights
- P95 latency tracking, error rate windows
- Circuit breaker per backend
- Persistent metrics snapshot/export
- Prometheus metrics
