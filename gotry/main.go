package main

import (
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

//go:embed extra-ca.pem
var extraCACert []byte

var polygonURL = getEnv("POLYGON_URL", "ws://localhost:9090/ws")

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// All available symbols.
var symbols = []string{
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
}

// Lookup set for O(1) validation.
var validSymbols map[string]bool

func init() {
	validSymbols = make(map[string]bool, len(symbols))
	for _, s := range symbols {
		validSymbols[s] = true
	}
}

// --- Messages ---

type SubscribeRequest struct {
	Action  string   `json:"action"`
	Symbols []string `json:"symbols"`
}

type SubscribeResponse struct {
	Status  string   `json:"status"`
	Symbols []string `json:"symbols,omitempty"`
	Error   string   `json:"error,omitempty"`
}

type Tick struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp string  `json:"timestamp"`
}

// --- Client: direct-write (no writePump goroutine) ---

const writeWait = 500 * time.Millisecond

type Client struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
	closed  bool
}

func newClient(conn *websocket.Conn) *Client {
	return &Client{conn: conn}
}

// writeMsg acquires the write lock and sends data. Returns false if closed or error.
func (c *Client) writeMsg(data []byte) bool {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return false
	}
	c.conn.SetWriteDeadline(time.Now().Add(writeWait))
	if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		return false
	}
	return true
}

// close marks the client as closed and closes the underlying connection.
func (c *Client) close() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.closed {
		c.closed = true
		c.conn.Close()
	}
}

// --- Hub: manages subscriptions ---

type Hub struct {
	mu        sync.RWMutex
	symbolMap map[string]map[*Client]bool // symbol -> set of clients
	connSyms  map[*Client]map[string]bool // client -> set of symbols (for cleanup)
}

func NewHub() *Hub {
	return &Hub{
		symbolMap: make(map[string]map[*Client]bool),
		connSyms:  make(map[*Client]map[string]bool),
	}
}

func (h *Hub) Subscribe(c *Client, syms []string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Remove old subscriptions for this client.
	if old, ok := h.connSyms[c]; ok {
		for s := range old {
			delete(h.symbolMap[s], c)
		}
	}

	// Add new subscriptions.
	newSet := make(map[string]bool, len(syms))
	for _, s := range syms {
		newSet[s] = true
		if h.symbolMap[s] == nil {
			h.symbolMap[s] = make(map[*Client]bool)
		}
		h.symbolMap[s][c] = true
	}
	h.connSyms[c] = newSet
}

func (h *Hub) Unsubscribe(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if syms, ok := h.connSyms[c]; ok {
		for s := range syms {
			delete(h.symbolMap[s], c)
		}
		delete(h.connSyms, c)
	}
}

// workItem pairs a client with its payload for writing outside the lock.
type workItem struct {
	client  *Client
	payload []byte
}

// BuildWork collects (client, payload) pairs under RLock and returns them.
// Caller writes to clients outside the lock.
func (h *Hub) BuildWork(marshaled map[string][]byte) []workItem {
	h.mu.RLock()
	defer h.mu.RUnlock()

	work := make([]workItem, 0, len(h.connSyms))
	for c, syms := range h.connSyms {
		buf := make([]byte, 0, 512)
		buf = append(buf, '[')
		n := 0
		for sym := range syms {
			if data, ok := marshaled[sym]; ok {
				if n > 0 {
					buf = append(buf, ',')
				}
				buf = append(buf, data...)
				n++
			}
		}
		buf = append(buf, ']')
		if n > 0 {
			work = append(work, workItem{client: c, payload: buf})
		}
	}
	return work
}

// --- Polygon simulator receiver ---

// PolygonTick represents a tick event from the Polygon simulator.
type PolygonTick struct {
	Ev  string  `json:"ev"`
	Sym string  `json:"sym"`
	P   float64 `json:"p"`
	T   int64   `json:"t"`
}

// startPolygonReceiver connects to the Polygon simulator and forwards ticks
// to subscribed clients. It reconnects automatically on failure.
func startPolygonReceiver(hub *Hub) {
	for {
		if err := connectAndReceive(hub); err != nil {
			log.Printf("Polygon connection error: %v, reconnecting in 5s...", err)
			time.Sleep(5 * time.Second)
		}
	}
}

func connectAndReceive(hub *Hub) error {
	dialer := websocket.Dialer{}

	// Use embedded CA cert only for wss:// endpoints.
	if strings.HasPrefix(polygonURL, "wss://") {
		certPool, err := x509.SystemCertPool()
		if err != nil {
			certPool = x509.NewCertPool()
		}
		certPool.AppendCertsFromPEM(extraCACert)
		dialer.TLSClientConfig = &tls.Config{
			RootCAs: certPool,
		}
	}

	conn, _, err := dialer.Dial(polygonURL, nil)
	if err != nil {
		return fmt.Errorf("dial polygon: %w", err)
	}
	defer conn.Close()
	log.Printf("Connected to Polygon simulator at %s", polygonURL)

	// Accumulate latest tick per symbol from the upstream.
	var mu sync.Mutex
	latestTicks := make(map[string]Tick)

	// Read upstream messages in a separate goroutine.
	readErr := make(chan error, 1)
	go func() {
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				readErr <- err
				return
			}

			// Try array of ticks first, then single object.
			var polygonTicks []PolygonTick
			if err := json.Unmarshal(msg, &polygonTicks); err != nil {
				var single PolygonTick
				if err := json.Unmarshal(msg, &single); err != nil {
					log.Printf("unparseable polygon message: %s", msg)
					continue
				}
				polygonTicks = []PolygonTick{single}
			}

			mu.Lock()
			for _, pt := range polygonTicks {
				if pt.Sym == "" || !validSymbols[pt.Sym] {
					continue
				}
				latestTicks[pt.Sym] = Tick{
					Symbol:    pt.Sym,
					Price:     pt.P,
					Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
				}
			}
			mu.Unlock()
		}
	}()

	// Every second, flush the accumulated ticks to subscribed clients.
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case err := <-readErr:
			return fmt.Errorf("read polygon: %w", err)
		case <-ticker.C:
			mu.Lock()
			pending := latestTicks
			latestTicks = make(map[string]Tick)
			mu.Unlock()

			if len(pending) == 0 {
				log.Println("[flush] no ticks from polygon this cycle")
				continue
			}

			// Pre-marshal each tick once (not once per subscriber).
			marshaled := make(map[string][]byte, len(pending))
			for sym, tick := range pending {
				data, err := json.Marshal(tick)
				if err != nil {
					continue
				}
				marshaled[sym] = data
			}

			// Build work under RLock, write outside.
			work := hub.BuildWork(marshaled)
			wrote, errors := 0, 0
			for _, w := range work {
				if w.client.writeMsg(w.payload) {
					wrote++
				} else {
					errors++
				}
			}
			log.Printf("[flush] %d symbols, work=%d wrote=%d errors=%d", len(pending), len(work), wrote, errors)
		}
	}
}

// --- WebSocket handler ---

var upgrader = websocket.Upgrader{
	ReadBufferSize:  256,
	WriteBufferSize: 256,
	WriteBufferPool: &sync.Pool{},
	CheckOrigin:     func(r *http.Request) bool { return true },
}

func handleWS(hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("upgrade error: %v", err)
			return
		}

		client := newClient(conn)

		defer func() {
			hub.Unsubscribe(client)
			client.close()
		}()

		log.Printf("Client connected: %s", conn.RemoteAddr())

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				log.Printf("Client disconnected: %s (%v)", conn.RemoteAddr(), err)
				return
			}

			var req SubscribeRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				sendJSON(client, SubscribeResponse{Status: "error", Error: "invalid JSON"})
				continue
			}

			if req.Action != "subscribe" {
				sendJSON(client, SubscribeResponse{Status: "error", Error: fmt.Sprintf("unknown action: %s", req.Action)})
				continue
			}

			if len(req.Symbols) != 5 {
				sendJSON(client, SubscribeResponse{Status: "error", Error: "must subscribe to exactly 5 symbols"})
				continue
			}

			// Validate symbols.
			invalid := false
			for _, s := range req.Symbols {
				if !validSymbols[s] {
					sendJSON(client, SubscribeResponse{Status: "error", Error: fmt.Sprintf("unknown symbol: %s", s)})
					invalid = true
					break
				}
			}
			if invalid {
				continue
			}

			hub.Subscribe(client, req.Symbols)
			sendJSON(client, SubscribeResponse{Status: "ok", Symbols: req.Symbols})
			log.Printf("Client %s subscribed to %v", conn.RemoteAddr(), req.Symbols)
		}
	}
}

func sendJSON(c *Client, v any) {
	data, _ := json.Marshal(v)
	c.writeMsg(data)
}

// --- Main ---

func main() {
	hub := NewHub()

	go startPolygonReceiver(hub)

	http.HandleFunc("/ws", handleWS(hub))

	addr := ":8080"
	log.Printf("WebSocket server starting on %s", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatal("ListenAndServe:", err)
	}
}
