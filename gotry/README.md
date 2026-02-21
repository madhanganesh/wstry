# gotry - WebSocket Tick Server

A Go WebSocket server that fans out real-time stock ticks from a single upstream Polygon simulator to up to 10K concurrent client connections. Below are the design decisions that make this possible.

## Architecture Overview

```
                         1 connection
  [Polygon Simulator] <──────────────── [gotry server] ──────────────> [10K clients]
       (upstream)          read ticks      Hub + flush     fan-out via direct write
```

One goroutine reads from the upstream. A 1-second ticker flushes accumulated ticks to all subscribed clients. Each client has its own read goroutine (from the HTTP handler) but **no dedicated write goroutine**.

## Design Decisions

### 1. No Per-Client Write Goroutine

```go
type Client struct {
    conn    *websocket.Conn
    writeMu sync.Mutex
    closed  bool
}
```

Most WebSocket servers spawn a write-pump goroutine per connection (often with a buffered channel). That would mean 10K extra goroutines and 10K channels. Instead, each `Client` protects writes with a `sync.Mutex` and the flush loop writes directly. This cuts goroutine count in half: ~10K (one read goroutine per client) instead of ~20K.

### 2. One-Second Tick Coalescing

```go
ticker := time.NewTicker(1 * time.Second)
```

The upstream may produce ticks at high frequency, but clients only receive updates once per second. The receiver goroutine accumulates incoming ticks into a `latestTicks` map (latest-tick-wins per symbol). On each flush, the map is swapped out atomically and only the most recent price per symbol is sent. This bounds the write volume to **at most 1 write per client per second**, regardless of upstream rate.

### 3. Single Shared Upstream Connection

Only one goroutine dials the Polygon simulator. All 10K clients share this single upstream connection. There is no per-client upstream fan-out. This means the server's upstream load is constant regardless of client count.

### 4. Pre-Marshal Once, Send to Many

```go
marshaled := make(map[string][]byte, len(pending))
for sym, tick := range pending {
    data, _ := json.Marshal(tick)
    marshaled[sym] = data
}
```

Each tick is JSON-marshaled exactly once per flush cycle. The resulting `[]byte` is reused across all subscribers of that symbol. With 10K clients subscribing to overlapping symbols, this avoids up to 10K redundant `json.Marshal` calls per tick per second.

### 5. RWMutex: Read-Heavy Lock Strategy

```go
type Hub struct {
    mu        sync.RWMutex
    symbolMap map[string]map[*Client]bool
    connSyms  map[*Client]map[string]bool
}
```

The hub uses a `sync.RWMutex`. The hot path (`BuildWork`, called once per second) acquires only an **RLock**, allowing it to run concurrently with other readers. The exclusive write lock is only taken during subscribe/unsubscribe, which are infrequent per-client events. This prevents the flush loop from blocking on client churn.

### 6. Build Work Under Lock, Write Outside Lock

```go
work := hub.BuildWork(marshaled)   // RLock held inside
for _, w := range work {
    w.client.writeMsg(w.payload)   // no hub lock held
}
```

`BuildWork` collects `(client, payload)` pairs under `RLock`, then returns them. The actual network I/O (writing to 10K sockets) happens **outside** the lock. This keeps the critical section short (map iteration only) and avoids holding the hub lock during potentially slow writes.

### 7. Per-Client Payload Assembly via Byte Concatenation

```go
buf := make([]byte, 0, 512)
buf = append(buf, '[')
// append pre-marshaled JSON for each subscribed symbol
buf = append(buf, ']')
```

Instead of building a `[]Tick` slice and calling `json.Marshal` per client, the code concatenates already-marshaled byte slices directly into a JSON array. This avoids reflection-based serialization on the hot path entirely.

### 8. Small WebSocket Buffers + Buffer Pool

```go
var upgrader = websocket.Upgrader{
    ReadBufferSize:  256,
    WriteBufferSize: 256,
    WriteBufferPool: &sync.Pool{},
}
```

The default gorilla/websocket buffer sizes are 4KB each (8KB per connection = 80MB for 10K). By reducing to 256 bytes each and using a `sync.Pool` for write buffers, the per-connection memory overhead drops to **~512 bytes** (5MB for 10K). The pool means write buffers are recycled across connections rather than allocated per-write.

### 9. O(1) Symbol Validation

```go
var validSymbols map[string]bool

func init() {
    validSymbols = make(map[string]bool, len(symbols))
    for _, s := range symbols { validSymbols[s] = true }
}
```

A pre-built hash map provides constant-time symbol validation. With 100 symbols and 10K clients subscribing, this avoids repeated linear scans.

### 10. Write Deadline of 500ms

```go
const writeWait = 500 * time.Millisecond
c.conn.SetWriteDeadline(time.Now().Add(writeWait))
```

A tight 500ms write deadline ensures that a slow or stalled client cannot block the flush loop. If a write doesn't complete in time, the client is treated as failed and skipped. This is critical because the flush loop iterates over all 10K clients sequentially -- one stuck client without a deadline would stall everyone behind it.

### 11. Automatic Reconnection to Upstream

```go
func startPolygonReceiver(hub *Hub) {
    for {
        if err := connectAndReceive(hub); err != nil {
            log.Printf("... reconnecting in 5s...")
            time.Sleep(5 * time.Second)
        }
    }
}
```

The upstream connection auto-reconnects on failure. The 10K client connections remain intact during upstream reconnection -- clients simply stop receiving ticks temporarily rather than being disconnected.

### 12. Minimal Container Footprint

```
docker run ... --cpus=1 --memory=256m
```

The server is compiled as a static binary (`CGO_ENABLED=0`) and runs in a minimal Alpine container with just **1 CPU and 256MB RAM**. The design is efficient enough that 10K connections fit within these tight constraints.

## Resource Budget at 10K Connections

| Resource | Estimate |
|---|---|
| Goroutines | ~10K (1 read goroutine per client) + 2 (main + upstream reader) |
| WS buffers | ~5MB (256+256 bytes x 10K) |
| Hub maps | ~2-3MB (pointers + map overhead) |
| Write buffer pool | Shared via `sync.Pool`, near-zero steady-state allocation |
| Network writes | 10K writes/sec max (1 flush/sec x 10K clients) |
| JSON marshaling | 100/sec max (once per symbol per flush, not per client) |

## Running

```bash
# Build Docker image
./build.sh

# Run with 1 CPU / 256MB (connects to Polygon simulator on host port 9090)
./run-server.sh
```

The server listens on `:8080` at the `/ws` endpoint. Clients send a subscribe message:

```json
{"action": "subscribe", "symbols": ["AAPL", "MSFT", "GOOGL", "AMZN", "META"]}
```

And receive batched tick arrays once per second:

```json
[{"symbol":"AAPL","price":178.52,"timestamp":"2025-01-15T10:30:00.123Z"}, ...]
```
