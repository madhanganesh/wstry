# rutry - WebSocket Tick Server (Rust)

A Rust WebSocket server built with Axum + tokio-tungstenite that fans out real-time stock ticks from a single upstream Polygon simulator to 20K+ concurrent client connections. This is the Rust equivalent of `gotry`, with an identical protocol, for comparative benchmarking.

## Architecture Overview

```
                         1 connection
  [Polygon Simulator] <──────────────── [rutry server] ──────────────> [20K clients]
       (upstream)          read ticks      Hub + flush    fan-out via buffer_unordered
```

One tokio task reads from the upstream. A 1-second interval flushes accumulated ticks to all subscribed clients. Each client has its own read task (from the axum handler) but **no dedicated write task** — the flush loop writes directly through a mutex-protected sink.

## Design Decisions

The design mirrors the Go server's architecture, then adapts where Rust's async model demands different trade-offs.

### 1. No Per-Client Write Task

```rust
struct Client {
    id: u64,
    sink: tokio::sync::Mutex<WsSink>,
    closed: AtomicBool,
}
```

Most async WebSocket servers spawn a write task per connection with an `mpsc` channel. That would mean 20K tasks and 20K channels. Instead, each `Client` protects its write-half with a `tokio::sync::Mutex` and the flush loop writes directly. This halves the task count: ~20K (one read task per client from axum) instead of ~40K.

### 2. One-Second Tick Coalescing

```rust
let start = tokio::time::Instant::now() + Duration::from_secs(1);
let mut interval = tokio::time::interval_at(start, Duration::from_secs(1));
```

The upstream may produce ticks at high frequency, but clients receive updates at most once per second. Incoming ticks accumulate in a `HashMap<String, Tick>` (latest-tick-wins per symbol). On each flush the map is swapped out with `std::mem::take` and only the most recent price per symbol is sent.

`interval_at` with a 1-second offset matches Go's `time.NewTicker` behavior — the first tick fires after 1 second, not immediately.

### 3. Single Shared Upstream Connection

Only one tokio task dials the Polygon simulator. All 20K clients share this single upstream connection. The server's upstream load is constant regardless of client count.

### 4. Pre-Serialize Once, Send to Many

```rust
let mut marshaled = HashMap::with_capacity(pending.len());
for (sym, tick) in &pending {
    if let Ok(data) = serde_json::to_vec(tick) {
        marshaled.insert(sym.clone(), data);
    }
}
```

Each tick is serialized to `Vec<u8>` exactly once per flush cycle. The same bytes are reused across all subscribers of that symbol. At 20K clients with overlapping subscriptions, this avoids up to 20K redundant `serde_json::to_vec` calls per tick per second.

### 5. RwLock: Read-Heavy Lock Strategy

```rust
struct Hub {
    inner: RwLock<HubInner>,
    valid_symbols: HashSet<&'static str>,
}
```

The hub uses `tokio::sync::RwLock`. The hot path (`build_work`, called once per second) acquires only a **read lock**, allowing it to run concurrently with other readers. The exclusive write lock is only taken during subscribe/unsubscribe — infrequent per-client events.

### 6. Build Work Under Lock, Write Outside Lock

```rust
let work = hub.build_work(&marshaled).await;   // read lock held inside
// lock dropped — all network I/O happens here
for w in work {
    w.client.write_msg(w.payload).await;
}
```

`build_work` collects `(Arc<Client>, payload)` pairs under the read lock, then returns them. Network I/O (writing to 20K sockets) happens **outside** the lock. The critical section is pure map iteration — no I/O, no allocation contention.

### 7. Per-Client Payload Assembly via Byte Concatenation

```rust
let mut buf = Vec::with_capacity(512);
buf.push(b'[');
for sym in syms {
    if let Some(data) = marshaled.get(sym) {
        if n > 0 { buf.push(b','); }
        buf.extend_from_slice(data);
        n += 1;
    }
}
buf.push(b']');
```

Instead of building a `Vec<Tick>` and calling `serde_json::to_vec` per client, pre-serialized byte slices are concatenated directly into a JSON array. This avoids serde's reflection-based serialization on the hot path entirely.

### 8. Zero-Copy Write via Owned Vec

```rust
async fn write_msg(&self, data: Vec<u8>) -> bool {
    let text = match String::from_utf8(data) {
        Ok(s) => s,       // reuses the Vec's buffer — no allocation
        Err(_) => return false,
    };
    // ...
    sink.send(Message::Text(text)).await
}
```

`write_msg` takes `Vec<u8>` **by value**. `String::from_utf8` reuses the Vec's heap buffer (it's a zero-cost type conversion when the bytes are valid UTF-8). An earlier version took `&[u8]` and called `str::from_utf8(...).to_owned()`, which allocated a new String for every write — 20K unnecessary allocations per flush cycle.

### 9. std::sync::Mutex for the Tick Accumulator

```rust
let latest_ticks = Arc::new(std::sync::Mutex::new(HashMap::<String, Tick>::new()));
```

The tick accumulator is protected by `std::sync::Mutex` (not `tokio::sync::Mutex`). The critical section is pure CPU work (map insert during reads, `std::mem::take` during flush) with **no `.await` points**. `std::sync::Mutex` avoids the async waker machinery overhead of `tokio::sync::Mutex`, which matters when the upstream sends ticks at high frequency.

### 10. O(1) Symbol Validation

```rust
valid_symbols: HashSet<&'static str>,
```

A pre-built `HashSet` with `&'static str` keys provides constant-time symbol lookup. The keys are static string slices — no heap allocation for the symbols themselves.

### 11. Dual-Stack Listener (IPv6 + IPv4)

```rust
let socket = socket2::Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
socket.set_only_v6(false)?;   // dual-stack
socket.listen(8192)?;
```

Go's `http.ListenAndServe(":8080")` creates a dual-stack socket that accepts both IPv4 and IPv6 connections. macOS has only ~16K IPv4 ephemeral ports (49152-65535). With 20K clients, the test client exhausts IPv4 ports and falls back to `[::1]:8080`. An IPv4-only server would refuse those connections.

The listen backlog is set to 8192 (vs the default 128) to absorb connection bursts.

## Rust-Specific Optimizations

These are adaptations required because Rust's async model has different performance characteristics than Go's goroutine model.

### Concurrent Flush via `buffer_unordered(4096)`

```rust
let flush = async {
    futures::stream::iter(work)
        .map(|w| async move {
            u32::from(w.client.write_msg(w.payload).await)
        })
        .buffer_unordered(4096)
        .fold(0u32, |acc, ok| async move { acc + ok })
        .await
};
tokio::time::timeout(Duration::from_millis(900), flush).await;
```

**The problem**: In Go, `WriteMessage` is a synchronous syscall (~1-5 us). Writing to 20K clients sequentially takes ~100ms. In Rust, each async `sink.send()` involves scheduler yields, frame serialization, and `poll_write` — ~10-20 us per write. A sequential loop would take ~200-400ms, and any slow clients push it past 1 second.

**The solution**: `buffer_unordered(4096)` polls up to 4096 write futures concurrently on a single task. It uses `FuturesUnordered` internally, which is waker-based: O(1) per completion notification instead of O(n) polling. Fast writes complete immediately while slow writes sit waiting in the background.

**Why not `tokio::spawn` per write?** We tried it. Spawning 20K tasks/second distributes across worker threads (true parallelism), but the scheduling overhead — task allocation, cross-thread waker notification, cache-line bouncing — doubled CPU usage (41% vs 21% for Go). `buffer_unordered` runs cooperatively on a single thread with near-zero scheduling overhead.

**Why 4096?** With 20K clients and 100ms per-write timeout: ceil(20K/4096) = 5 rounds. Worst case (one slow write per round): 5 x 100ms = 500ms. Well within the 900ms flush deadline.

### 100ms Write Timeout (vs Go's 500ms)

```rust
const WRITE_WAIT: Duration = Duration::from_millis(100);
```

Go sets a 500ms write deadline, but its synchronous writes never actually hit it — they complete in microseconds. The timeout is a safety net for truly stuck connections.

In Rust, the timeout interacts with the flush pipeline: with `buffer_unordered`, the `fold` at the end waits for the **slowest** write. A 500ms timeout means the entire flush takes at least 500ms whenever any client is slow. Reducing to 100ms keeps the worst-case flush under 600ms. This is still 100x longer than a healthy localhost write (~1ms).

### 900ms Flush-Level Safety Timeout

```rust
tokio::time::timeout(Duration::from_millis(900), flush).await;
```

A global deadline on the entire flush prevents pathological cases (many slow clients, kernel buffer pressure) from causing the flush to overrun into the next 1-second tick. If the 900ms fires, the flush is abandoned and the next cycle starts fresh with new data. The 100ms gap leaves room for the `select!` loop overhead.

### `tokio::select!` for Upstream Disconnect Detection

```rust
tokio::select! {
    _ = interval.tick() => { /* flush */ }
    result = &mut read_handle => { /* reconnect */ }
}
```

Go's equivalent uses a channel `select` between the ticker and a read-error channel. Rust's `tokio::select!` serves the same purpose: if the upstream disconnects between ticks, the server detects it immediately and reconnects, rather than waiting for the next flush to discover the error.

## Resource Budget at 20K Connections

| Resource | Estimate |
|---|---|
| Tokio tasks | ~20K (1 read task per client) + 2 (main + upstream reader) |
| Per-client state | ~200 bytes (Client struct + Arc + sink state) |
| Hub maps | ~3-5 MB (HashMaps with Arc pointers) |
| Network writes | 20K writes/sec max (1 flush/sec x 20K clients) |
| JSON serialization | 100/sec max (once per symbol per flush, not per client) |
| Task spawns | 0/sec during flush (cooperative `buffer_unordered`, no spawning) |
| Timers | 1 interval + 1 flush timeout + 20K per-write timeouts |
| Total memory (native) | ~280 MB at 20K connections |

## Comparison with Go (`gotry`)

| Aspect | Go (`gotry`) | Rust (`rutry`) |
|---|---|---|
| Flush strategy | Sequential loop, sync syscalls | `buffer_unordered(4096)`, async I/O |
| Per-write cost | ~1-5 us (direct syscall) | ~10-20 us (async poll + frame) |
| Write timeout | 500ms (never hit in practice) | 100ms (bounds flush pipeline) |
| Per-connection memory | ~10-30 KB (goroutine stack + GC) | ~200 bytes (no stack, no GC) |
| Memory at 20K (native) | 758 MB | 280 MB |
| CPU at 20K (native) | 21.5% | 25% |
| 20K in 256MB Docker | OOM crash | 234.6 MiB (91.7%) |
| Listener | Dual-stack (automatic in Go) | Dual-stack (explicit via socket2) |

## Running

```bash
# Build Docker image
./build.sh

# Run with 1 CPU / 256MB (connects to Polygon simulator on host port 9090)
./run-server.sh
```

For native macOS runs at 20K+:
```bash
sudo sysctl -w kern.ipc.somaxconn=8192
ulimit -n 65536
cargo build --release
./target/release/rutry
```

The server listens on `:8080` at the `/ws` endpoint. Clients send a subscribe message:

```json
{"action": "subscribe", "symbols": ["AAPL", "MSFT", "GOOGL", "AMZN", "META"]}
```

And receive batched tick arrays once per second:

```json
[{"symbol":"AAPL","price":178.52,"timestamp":"2025-01-15T10:30:00.123Z"}, ...]
```
