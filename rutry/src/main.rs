use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

// --- Constants ---

const WRITE_WAIT: Duration = Duration::from_millis(100);

// All available symbols — identical to the Go server.
const SYMBOLS: &[&str] = &[
    "AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "NVDA", "JPM", "V", "JNJ",
    "WMT", "PG", "MA", "UNH", "HD", "DIS", "BAC", "ADBE", "CRM", "NFLX",
    "CMCSA", "XOM", "VZ", "KO", "PFE", "TMO", "CSCO", "PEP", "ABT", "AVGO",
    "ACN", "NKE", "MRK", "COST", "CVX", "MCD", "DHR", "LLY", "WFC", "TXN",
    "NEE", "BMY", "UNP", "PM", "ORCL", "HON", "QCOM", "AMD", "LOW", "INTC",
    "LDQN", "FVQ", "TNGH", "THL", "FBP", "DTXT", "IZQI", "HBCG", "QXXK", "WKFK",
    "FZHQ", "OVW", "KQUT", "OUNU", "SWYK", "KLS", "JXUC", "VBVC", "ULNX", "ELY",
    "BZU", "AJU", "LVWC", "DQPR", "JYOG", "XKFU", "ETSZ", "WUZ", "NWUY", "ESOK",
    "GGXN", "CRW", "IER", "UKCF", "TQY", "BDWP", "BBZH", "VOYP", "QHNC", "BXL",
    "JONT", "UIP", "PFR", "NIAT", "QNA", "EIQ", "VFNI", "XWYF", "MGQH", "IHWW",
];

// --- Messages ---

#[derive(Deserialize)]
struct SubscribeRequest {
    action: String,
    symbols: Vec<String>,
}

#[derive(Serialize)]
struct SubscribeResponse {
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    symbols: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize, Clone)]
struct Tick {
    symbol: String,
    price: f64,
    timestamp: String,
}

// Polygon simulator tick (only fields we need; serde ignores the rest).
#[derive(Deserialize)]
struct PolygonTick {
    #[serde(default)]
    sym: String,
    #[serde(default)]
    p: f64,
}

// --- Client: direct-write (no write-pump task) ---

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

type WsSink = futures::stream::SplitSink<WebSocket, Message>;

struct Client {
    id: u64,
    sink: tokio::sync::Mutex<WsSink>,
    closed: AtomicBool,
}

impl Client {
    fn new(sink: WsSink) -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            sink: tokio::sync::Mutex::new(sink),
            closed: AtomicBool::new(false),
        })
    }

    /// Write a text message with a 500 ms deadline. Returns false on failure.
    /// Takes Vec<u8> by value to avoid an extra allocation (reuses the buffer).
    async fn write_msg(&self, data: Vec<u8>) -> bool {
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        let text = match String::from_utf8(data) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let mut sink = self.sink.lock().await;
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        match tokio::time::timeout(WRITE_WAIT, sink.send(Message::Text(text))).await {
            Ok(Ok(())) => true,
            _ => false,
        }
    }

    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }
}

// --- Hub: manages subscriptions ---

struct HubInner {
    // symbol → set of (client_id → Arc<Client>)
    symbol_map: HashMap<String, HashMap<u64, Arc<Client>>>,
    // client_id → (Arc<Client>, set of subscribed symbols)
    conn_syms: HashMap<u64, (Arc<Client>, HashSet<String>)>,
}

struct Hub {
    inner: RwLock<HubInner>,
    valid_symbols: HashSet<&'static str>,
}

struct WorkItem {
    client: Arc<Client>,
    payload: Vec<u8>,
}

impl Hub {
    fn new() -> Self {
        Self {
            inner: RwLock::new(HubInner {
                symbol_map: HashMap::new(),
                conn_syms: HashMap::new(),
            }),
            valid_symbols: SYMBOLS.iter().copied().collect(),
        }
    }

    fn is_valid_symbol(&self, s: &str) -> bool {
        self.valid_symbols.contains(s)
    }

    async fn subscribe(&self, client: &Arc<Client>, syms: &[String]) {
        let mut inner = self.inner.write().await;

        // Remove old subscriptions for this client.
        if let Some((_, old_syms)) = inner.conn_syms.get(&client.id) {
            let old_syms = old_syms.clone();
            for s in &old_syms {
                if let Some(clients) = inner.symbol_map.get_mut(s.as_str()) {
                    clients.remove(&client.id);
                }
            }
        }

        // Add new subscriptions.
        let mut new_set = HashSet::with_capacity(syms.len());
        for s in syms {
            new_set.insert(s.clone());
            inner
                .symbol_map
                .entry(s.clone())
                .or_default()
                .insert(client.id, Arc::clone(client));
        }
        inner
            .conn_syms
            .insert(client.id, (Arc::clone(client), new_set));
    }

    async fn unsubscribe(&self, client_id: u64) {
        let mut inner = self.inner.write().await;
        if let Some((_, syms)) = inner.conn_syms.remove(&client_id) {
            for s in &syms {
                if let Some(clients) = inner.symbol_map.get_mut(s.as_str()) {
                    clients.remove(&client_id);
                }
            }
        }
    }

    /// Collect (client, payload) pairs under read-lock; caller writes outside the lock.
    async fn build_work(&self, marshaled: &HashMap<String, Vec<u8>>) -> Vec<WorkItem> {
        let inner = self.inner.read().await;
        let mut work = Vec::with_capacity(inner.conn_syms.len());

        for (_, (client, syms)) in &inner.conn_syms {
            let mut buf = Vec::with_capacity(512);
            buf.push(b'[');
            let mut n = 0usize;
            for sym in syms {
                if let Some(data) = marshaled.get(sym.as_str()) {
                    if n > 0 {
                        buf.push(b',');
                    }
                    buf.extend_from_slice(data);
                    n += 1;
                }
            }
            buf.push(b']');
            if n > 0 {
                work.push(WorkItem {
                    client: Arc::clone(client),
                    payload: buf,
                });
            }
        }
        work
    }
}

// --- Polygon simulator receiver ---

async fn start_polygon_receiver(hub: Arc<Hub>) {
    let url = env::var("POLYGON_URL").unwrap_or_else(|_| "ws://localhost:9090/ws".into());
    loop {
        if let Err(e) = connect_and_receive(&hub, &url).await {
            eprintln!("Polygon connection error: {e}, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

async fn connect_and_receive(
    hub: &Arc<Hub>,
    url: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (ws, _) = tokio_tungstenite::connect_async(url).await?;
    eprintln!("Connected to Polygon simulator at {url}");

    let (_, mut read) = ws.split();

    // Accumulate latest tick per symbol from the upstream.
    // std::sync::Mutex is intentional: the critical section is short CPU-bound work
    // (map insert/swap) with no .await, so async Mutex overhead is unnecessary.
    let latest_ticks = Arc::new(std::sync::Mutex::new(HashMap::<String, Tick>::new()));

    let valid: HashSet<String> = hub.valid_symbols.iter().map(|s| s.to_string()).collect();
    let lt = Arc::clone(&latest_ticks);

    // Read upstream messages in a separate task.
    let mut read_handle = tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            let msg = match msg {
                Ok(m) => m,
                Err(e) => return Err(format!("read polygon: {e}")),
            };

            let data = msg.into_data();
            if data.is_empty() {
                continue;
            }

            // Try array of ticks first, then single object.
            let ticks: Vec<PolygonTick> = if let Ok(arr) = serde_json::from_slice(&data) {
                arr
            } else if let Ok(single) = serde_json::from_slice::<PolygonTick>(&data) {
                vec![single]
            } else {
                eprintln!("unparseable polygon message");
                continue;
            };

            let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);

            let mut map = lt.lock().unwrap();
            for pt in ticks {
                if pt.sym.is_empty() || !valid.contains(&pt.sym) {
                    continue;
                }
                map.insert(
                    pt.sym.clone(),
                    Tick {
                        symbol: pt.sym,
                        price: pt.p,
                        timestamp: now.clone(),
                    },
                );
            }
        }
        Ok(())
    });

    // Every second, flush accumulated ticks to subscribed clients.
    let start = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut interval = tokio::time::interval_at(start, Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = interval.tick() => {
                // Swap out pending ticks.
                let pending = {
                    let mut map = latest_ticks.lock().unwrap();
                    std::mem::take(&mut *map)
                };

                if pending.is_empty() {
                    eprintln!("[flush] no ticks from polygon this cycle");
                    continue;
                }

                // Pre-marshal each tick once (not once per subscriber).
                let mut marshaled = HashMap::with_capacity(pending.len());
                for (sym, tick) in &pending {
                    if let Ok(data) = serde_json::to_vec(tick) {
                        marshaled.insert(sym.clone(), data);
                    }
                }

                // Build work under read-lock, write outside.
                let work = hub.build_work(&marshaled).await;
                let total = work.len();

                // Fan out writes cooperatively on a single task.
                // buffer_unordered uses FuturesUnordered internally:
                // O(1) per completion (waker-based), no cross-thread
                // scheduling — far cheaper than 20K tokio::spawn.
                // 4096 concurrent slots + 100ms per-write timeout means
                // worst-case ~5 rounds × 100ms = 500ms, well within 1s.
                // The 900ms outer timeout is a safety net.
                let flush = async {
                    futures::stream::iter(work)
                        .map(|w| async move {
                            u32::from(w.client.write_msg(w.payload).await)
                        })
                        .buffer_unordered(4096)
                        .fold(0u32, |acc, ok| async move { acc + ok })
                        .await
                };

                let (wrote, errors) = match tokio::time::timeout(
                    Duration::from_millis(900),
                    flush,
                )
                .await
                {
                    Ok(w) => (w, total as u32 - w),
                    Err(_) => (0, total as u32),
                };
                eprintln!(
                    "[flush] {} symbols, work={} wrote={} errors={}",
                    pending.len(),
                    total,
                    wrote,
                    errors,
                );
            }
            result = &mut read_handle => {
                match result {
                    Ok(Ok(())) => return Err("upstream closed cleanly".into()),
                    Ok(Err(e)) => return Err(e.into()),
                    Err(e) => return Err(format!("read task panicked: {e}").into()),
                }
            }
        }
    }
}

// --- WebSocket handler ---

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(hub): State<Arc<Hub>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, hub))
}

async fn handle_ws(socket: WebSocket, hub: Arc<Hub>) {
    let (sink, mut stream) = socket.split();
    let client = Client::new(sink);
    let client_id = client.id;

    eprintln!("Client connected: {client_id}");

    while let Some(msg) = stream.next().await {
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                eprintln!("Client disconnected: {client_id} ({e})");
                break;
            }
        };

        let data = match msg {
            Message::Text(t) => t.into_bytes(),
            Message::Binary(b) => b,
            Message::Close(_) => break,
            _ => continue,
        };

        let req: SubscribeRequest = match serde_json::from_slice(&data) {
            Ok(r) => r,
            Err(_) => {
                send_json(
                    &client,
                    &SubscribeResponse {
                        status: "error".into(),
                        symbols: None,
                        error: Some("invalid JSON".into()),
                    },
                )
                .await;
                continue;
            }
        };

        if req.action != "subscribe" {
            send_json(
                &client,
                &SubscribeResponse {
                    status: "error".into(),
                    symbols: None,
                    error: Some(format!("unknown action: {}", req.action)),
                },
            )
            .await;
            continue;
        }

        if req.symbols.len() != 5 {
            send_json(
                &client,
                &SubscribeResponse {
                    status: "error".into(),
                    symbols: None,
                    error: Some("must subscribe to exactly 5 symbols".into()),
                },
            )
            .await;
            continue;
        }

        // Validate symbols.
        let mut invalid = false;
        for s in &req.symbols {
            if !hub.is_valid_symbol(s) {
                send_json(
                    &client,
                    &SubscribeResponse {
                        status: "error".into(),
                        symbols: None,
                        error: Some(format!("unknown symbol: {s}")),
                    },
                )
                .await;
                invalid = true;
                break;
            }
        }
        if invalid {
            continue;
        }

        hub.subscribe(&client, &req.symbols).await;
        send_json(
            &client,
            &SubscribeResponse {
                status: "ok".into(),
                symbols: Some(req.symbols.clone()),
                error: None,
            },
        )
        .await;
        eprintln!("Client {client_id} subscribed to {:?}", req.symbols);
    }

    hub.unsubscribe(client_id).await;
    client.mark_closed();
    eprintln!("Client disconnected: {client_id}");
}

async fn send_json(client: &Arc<Client>, v: &SubscribeResponse) {
    if let Ok(data) = serde_json::to_vec(v) {
        client.write_msg(data).await;
    }
}

// --- Main ---

#[tokio::main]
async fn main() {
    let hub = Arc::new(Hub::new());

    // Start polygon receiver in background.
    let hub_clone = Arc::clone(&hub);
    tokio::spawn(start_polygon_receiver(hub_clone));

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(Arc::clone(&hub));

    // Listen dual-stack (IPv6 + IPv4) just like Go's http.ListenAndServe(":8080").
    // macOS has ~16K IPv4 ephemeral ports (49152-65535). With 20K clients the
    // Go test-client exhausts IPv4 ports and falls back to [::1]:8080 (IPv6).
    // An IPv4-only server refuses those connections.
    //
    // Prereqs:  sudo sysctl -w kern.ipc.somaxconn=8192
    //           ulimit -n 65536   (both server and client shells)
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    socket.set_only_v6(false).unwrap(); // dual-stack: accept IPv4 + IPv6
    socket.set_reuse_address(true).unwrap();
    socket.set_nonblocking(true).unwrap();
    let addr: std::net::SocketAddr = "[::]:8080".parse().unwrap();
    socket.bind(&addr.into()).unwrap();
    socket.listen(8192).unwrap();
    let listener =
        tokio::net::TcpListener::from_std(socket.into()).unwrap();

    eprintln!("WebSocket server starting on {addr}");
    axum::serve(listener, app).await.unwrap();
}
