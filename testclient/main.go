package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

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

type Tick struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp string  `json:"timestamp"`
}

// pickRandom picks n unique random symbols.
func pickRandom(n int) []string {
	perm := rand.Perm(len(symbols))
	picked := make([]string, n)
	for i := 0; i < n; i++ {
		picked[i] = symbols[perm[i]]
	}
	return picked
}

func runClient(id int, url string, totalTicks *atomic.Int64, lastTick []atomic.Int64, quiet bool, wg *sync.WaitGroup, done <-chan struct{}) {
	defer wg.Done()

	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		log.Printf("[client %d] dial error: %v", id, err)
		return
	}
	defer conn.Close()

	// Subscribe to 5 random symbols.
	syms := pickRandom(5)
	sub := map[string]any{
		"action":  "subscribe",
		"symbols": syms,
	}
	data, _ := json.Marshal(sub)
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		log.Printf("[client %d] subscribe write error: %v", id, err)
		return
	}

	if !quiet {
		log.Printf("[client %d] subscribed to %v", id, syms)
	}

	// Read loop.
	go func() {
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				select {
				case <-done:
				default:
					log.Printf("[client %d] read error: %v", id, err)
				}
				return
			}
			now := time.Now().UnixNano()

			// Try single tick first, then array of ticks.
			var tick Tick
			if err := json.Unmarshal(msg, &tick); err == nil && tick.Symbol != "" {
				totalTicks.Add(1)
				lastTick[id].Store(now)
				if !quiet {
					fmt.Printf("[client %3d] %s  $%.2f  %s\n", id, tick.Symbol, tick.Price, tick.Timestamp)
				}
			} else {
				var ticks []Tick
				if err := json.Unmarshal(msg, &ticks); err == nil && len(ticks) > 0 {
					totalTicks.Add(int64(len(ticks)))
					lastTick[id].Store(now)
					if !quiet {
						for _, t := range ticks {
							fmt.Printf("[client %3d] %s  $%.2f  %s\n", id, t.Symbol, t.Price, t.Timestamp)
						}
					}
				}
			}
		}
	}()

	// Block until shutdown.
	<-done
	conn.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
	)
}

func startMonitor(lastTick []atomic.Int64, numConns int, done <-chan struct{}) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			now := time.Now().UnixNano()
			var stale []int
			active := 0

			for i := 1; i <= numConns; i++ {
				last := lastTick[i].Load()
				if last == 0 {
					// Never received a tick yet.
					stale = append(stale, i)
					continue
				}
				if now-last > int64(time.Second) {
					stale = append(stale, i)
				} else {
					active++
				}
			}

			if len(stale) == 0 {
				log.Printf("[monitor] %d/%d active", active, numConns)
			} else {
				display := stale
				if len(display) > 10 {
					display = display[:10]
				}
				suffix := ""
				if len(stale) > 10 {
					suffix = fmt.Sprintf(" ... and %d more", len(stale)-10)
				}
				log.Printf("[monitor] %d/%d active | %d stale: %v%s", active, numConns, len(stale), display, suffix)
			}
		}
	}
}

func main() {
	numConns := flag.Int("n", 100, "number of concurrent WebSocket connections to open")
	serverURL := flag.String("url", "ws://localhost:8080/ws", "WebSocket server URL")
	quiet := flag.Bool("quiet", true, "suppress per-tick output, show only monitor summary")
	flag.Parse()

	if *numConns < 1 {
		fmt.Fprintln(os.Stderr, "number of connections must be >= 1")
		os.Exit(1)
	}

	log.Printf("Opening %d connections to %s (quiet=%v)", *numConns, *serverURL, *quiet)

	done := make(chan struct{})
	var totalTicks atomic.Int64
	var wg sync.WaitGroup

	// Index 0 unused; clients are 1-indexed.
	lastTick := make([]atomic.Int64, *numConns+1)

	for i := 1; i <= *numConns; i++ {
		wg.Add(1)
		go runClient(i, *serverURL, &totalTicks, lastTick, *quiet, &wg, done)
		// Small stagger to avoid thundering herd on the server.
		time.Sleep(5 * time.Millisecond)
	}

	go startMonitor(lastTick, *numConns, done)

	// Wait for Ctrl+C.
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)
	<-interrupt

	log.Printf("Shutting down... Total ticks received: %d", totalTicks.Load())
	close(done)
	wg.Wait()
	log.Println("All connections closed.")
}
