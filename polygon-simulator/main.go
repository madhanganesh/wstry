package main

import (
	"encoding/json"
	"log"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Same 100 symbols as the server.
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

type PolygonTick struct {
	Ev  string  `json:"ev"`
	Sym string  `json:"sym"`
	P   float64 `json:"p"`
	T   int64   `json:"t"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type client struct {
	conn *websocket.Conn
	send chan []byte
	done chan struct{}
}

var (
	mu      sync.Mutex
	clients = make(map[*client]bool)
)

func broadcast(data []byte) {
	mu.Lock()
	defer mu.Unlock()
	for c := range clients {
		select {
		case c.send <- data:
		default:
			// slow client, skip
		}
	}
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	c := &client{
		conn: conn,
		send: make(chan []byte, 16),
		done: make(chan struct{}),
	}

	mu.Lock()
	clients[c] = true
	mu.Unlock()
	log.Printf("Client connected: %s", conn.RemoteAddr())

	// Read pump — detect disconnect.
	go func() {
		defer close(c.done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// Write pump.
	defer func() {
		mu.Lock()
		delete(clients, c)
		mu.Unlock()
		conn.Close()
		log.Printf("Client disconnected: %s", conn.RemoteAddr())
	}()

	for {
		select {
		case msg := <-c.send:
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-c.done:
			return
		}
	}
}

func main() {
	// Initialize base prices.
	prices := make(map[string]float64, len(symbols))
	for _, s := range symbols {
		prices[s] = 50 + rand.Float64()*450 // 50–500
	}

	// Every second, send ALL 100 symbols as a single JSON array.
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			now := time.Now().UnixMilli()
			ticks := make([]PolygonTick, 0, len(symbols))
			for _, sym := range symbols {
				delta := (rand.Float64() - 0.5) * 2
				prices[sym] += delta
				if prices[sym] < 1 {
					prices[sym] = 1
				}
				ticks = append(ticks, PolygonTick{
					Ev:  "T",
					Sym: sym,
					P:   math.Round(prices[sym]*100) / 100,
					T:   now,
				})
			}
			data, err := json.Marshal(ticks)
			if err != nil {
				log.Printf("marshal error: %v", err)
				continue
			}
			broadcast(data)
			log.Printf("Sent %d ticks (%d bytes)", len(ticks), len(data))
		}
	}()

	http.HandleFunc("/ws", handleWS)

	addr := ":9090"
	log.Printf("Polygon simulator starting on %s (sending all %d symbols every second)", addr, len(symbols))
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatal(err)
	}
}
