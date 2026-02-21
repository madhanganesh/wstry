# wstry - WebSocket Tick Streaming Server

A WebSocket server that receives real-time stock ticks from an upstream Polygon simulator and fans them out to subscribed clients. Implemented in both **Go** and **Rust** for comparative benchmarking.

## Performance Comparison

### Docker (1 CPU, 256 MB memory limit)

#### 10K connections

| Metric | Go (`gotry`) | Rust (`rutry`) |
|---|---|---|
| CPU | 13.31% | 12.50% |
| Memory | 253.2 MiB (98.9%) | 172 MiB (67.2%) |
| Net I/O (rx / tx) | 52.1 MB / 317 MB | 51 MB / 309 MB |
| Block I/O | 312 MB / 418 MB | 0 B / 0 B |
| Stale ticks | Occasional | Occasional |

#### 20K connections

| Metric | Go (`gotry`) | Rust (`rutry`) |
|---|---|---|
| CPU | OOM crash | 43.18% |
| Memory | OOM crash | 234.6 MiB (91.7%) |
| Net I/O (rx / tx) | -- | 104 MB / 636 MB |
| Block I/O | -- | 2.25 MB / 118 MB |

### Native macOS (no container limits) — 20K connections

| Metric | Go (`gotry`) | Rust (`rutry`) |
|---|---|---|
| CPU | 21.5% | 25% |
| Memory | 758.3 MB | 280 MB |

### Analysis

**Memory is the decisive difference.** At 10K connections in a 256 MB container, Go consumes 98.9% of the limit while Rust uses only 67%. At 20K, Go OOM-crashes; Rust fits with room to spare (91.7%). Running natively at 20K confirms this: Go uses **758 MB** vs Rust's **280 MB** — a **2.7x** difference.

The gap comes from per-connection overhead:
- **Go**: each goroutine carries a stack (starting at 2-8 KB, growing as needed) plus GC metadata. With one read goroutine per connection, 20K connections = 20K stacks + GC heap pressure. Under memory pressure the GC thrashes, triggering the block I/O seen in the 10K Docker run (312 MB / 418 MB of swap).
- **Rust**: no GC, no per-connection stack. Each client is a small heap struct (~200 bytes of state + the OS socket). Memory grows linearly with connection count at a much lower slope.

**CPU is comparable.** At 10K in Docker, Rust edges out Go (12.5% vs 13.3%). At 20K natively, Go is slightly better (21.5% vs 25%). The difference is within noise for this workload — both spend most CPU time in kernel syscalls (`write`, `epoll`/`kqueue`), not in user code. Go's synchronous write loop has near-zero scheduler overhead; Rust's async `buffer_unordered` has modest overhead from the futures state machine and waker notifications, but avoids the GC pauses that occasionally spike Go's CPU.

**Block I/O tells the OOM story.** Go's 10K Docker run shows 312 MB read / 418 MB written to disk — that's the kernel swapping under memory pressure. Rust shows zero block I/O at 10K and only 2.25 MB at 20K. No swap pressure means predictable latency.

**Bottom line**: for connection-dense workloads under tight memory budgets, Rust's lack of GC and goroutine stacks gives it a structural advantage. Go is simpler to write and performs well when memory is abundant, but hits a wall earlier when constrained.

## Architecture

```
polygon-simulator ──ws──> gotry  OR  rutry ──ws──> testclient (N connections)
     :9090                  :8080
```

- **polygon-simulator** — Generates ticks for 100 symbols every second and broadcasts them over WebSocket.
- **gotry** — Go server. Connects to the simulator, accumulates ticks, and flushes them every second to subscribed clients.
- **rutry** — Rust server. Identical protocol and design, built with Axum + tokio-tungstenite.
- **testclient** — Opens N concurrent WebSocket connections, subscribes each to 5 random symbols, and monitors for stale data.

## Prerequisites

- Go 1.25+ (simulator, test client, Go server)
- Rust 1.83+ (Rust server)
- Docker

## Running

Open three terminals and run the steps in order.

### Terminal 1: Start the Polygon simulator

```bash
cd polygon-simulator
go run main.go
```

Runs on `ws://localhost:9090/ws`. Sends all 100 symbols every second.

### Terminal 2: Build and run a server (pick one)

**Go:**
```bash
cd gotry
bash build.sh
bash run-server.sh
```

**Rust:**
```bash
cd rutry
bash build.sh
bash run-server.sh
```

Both scripts build a Docker image and start the container with 1 CPU / 256 MB. The server connects to the simulator at `ws://host.docker.internal:9090/ws`.

For native (no Docker) runs on macOS, set fd limits first:
```bash
sudo sysctl -w kern.ipc.somaxconn=8192
ulimit -n 65536
```

### Terminal 3: Run the test client

```bash
cd testclient
go run main.go -n 20000
```

Monitors active vs stale connections every second. Example output:

```
2026/02/19 11:25:33 [monitor] 10000/10000 active
```

## Project Structure

```
wstry/
  polygon-simulator/   Upstream tick simulator (ws://localhost:9090/ws)
    main.go
  gotry/               Go server  — gorilla/websocket (ws://localhost:8080/ws)
    main.go
    Dockerfile
    extra-ca.pem       Internal CA cert for wss:// endpoints
    build.sh           Stop + docker build
    run-server.sh      Start container + docker stats
  rutry/               Rust server — axum + tokio-tungstenite (ws://localhost:8080/ws)
    src/main.rs
    Cargo.toml
    Dockerfile
    build.sh           Stop + docker build
    run-server.sh      Start container + docker stats
  testclient/          Load test client
    main.go
```
