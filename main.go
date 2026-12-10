// go-life runs a shared Conway's Game of Life simulation on the server and
// streams every generation to all connected browsers via Server-Sent Events.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

//go:embed static
var staticFiles embed.FS

type config struct {
	port    string
	width   int
	height  int
	tick    time.Duration
	density float64
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

func loadConfig() config {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	return config{
		port:    port,
		width:   envInt("WIDTH", 80),
		height:  envInt("HEIGHT", 50),
		tick:    time.Duration(envInt("TICK_MS", 120)) * time.Millisecond,
		density: float64(envInt("DENSITY_PERCENT", 30)) / 100,
	}
}

type world struct {
	w, h  int
	cells []bool
	gen   int
}

func newWorld(w, h int, density float64) *world {
	wd := &world{w: w, h: h, cells: make([]bool, w*h)}
	for i := range wd.cells {
		wd.cells[i] = rand.Float64() < density
	}
	return wd
}

func (wd *world) alive(x, y int) bool {
	// The grid wraps around at the edges (torus), so gliders never hit a wall.
	x = (x + wd.w) % wd.w
	y = (y + wd.h) % wd.h
	return wd.cells[y*wd.w+x]
}

func (wd *world) step() {
	next := make([]bool, len(wd.cells))
	for y := 0; y < wd.h; y++ {
		for x := 0; x < wd.w; x++ {
			n := 0
			for dy := -1; dy <= 1; dy++ {
				for dx := -1; dx <= 1; dx++ {
					if (dx != 0 || dy != 0) && wd.alive(x+dx, y+dy) {
						n++
					}
				}
			}
			on := wd.cells[y*wd.w+x]
			next[y*wd.w+x] = n == 3 || (on && n == 2)
		}
	}
	wd.cells = next
	wd.gen++
}

func (wd *world) encode() string {
	b := make([]byte, len(wd.cells))
	for i, c := range wd.cells {
		b[i] = '0'
		if c {
			b[i] = '1'
		}
	}
	return string(b)
}

type frame struct {
	Gen     int    `json:"gen"`
	Width   int    `json:"width"`
	Height  int    `json:"height"`
	Cells   string `json:"cells"`
	Viewers int    `json:"viewers"`
}

type hub struct {
	mu      sync.Mutex
	clients map[chan []byte]struct{}
	last    []byte
}

func (h *hub) subscribe() chan []byte {
	ch := make(chan []byte, 4)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	if h.last != nil {
		ch <- h.last
	}
	h.mu.Unlock()
	return ch
}

func (h *hub) unsubscribe(ch chan []byte) {
	h.mu.Lock()
	delete(h.clients, ch)
	h.mu.Unlock()
}

func (h *hub) viewers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func (h *hub) broadcast(msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = msg
	for ch := range h.clients {
		select {
		case ch <- msg:
		default: // slow client: skip this frame rather than block the simulation
		}
	}
}

func simulate(ctx context.Context, cfg config, h *hub, reset <-chan struct{}) {
	wd := newWorld(cfg.width, cfg.height, cfg.density)
	// Keep the last two states so still lifes and period-2 oscillators
	// (the usual end state of a random soup) trigger a reseed.
	var prev1, prev2 string
	ticker := time.NewTicker(cfg.tick)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-reset:
			wd = newWorld(cfg.width, cfg.height, cfg.density)
			prev1, prev2 = "", ""
		case <-ticker.C:
			wd.step()
		}

		state := wd.encode()
		if state == prev1 || state == prev2 {
			log.Printf("world stabilised after %d generations, reseeding", wd.gen)
			wd = newWorld(cfg.width, cfg.height, cfg.density)
			state = wd.encode()
		}
		prev2, prev1 = prev1, state

		msg, _ := json.Marshal(frame{Gen: wd.gen, Width: wd.w, Height: wd.h, Cells: state, Viewers: h.viewers()})
		h.broadcast(msg)
	}
}

func eventsHandler(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")

		ch := h.subscribe()
		defer h.unsubscribe(ch)
		for {
			select {
			case <-r.Context().Done():
				return
			case msg := <-ch:
				fmt.Fprintf(w, "data: %s\n\n", msg)
				flusher.Flush()
			}
		}
	}
}

func main() {
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	h := &hub{clients: map[chan []byte]struct{}{}}
	reset := make(chan struct{}, 1)
	go simulate(ctx, cfg, h, reset)

	static, _ := fs.Sub(staticFiles, "static")
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /events", eventsHandler(h))
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		select {
		case reset <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})

	srv := &http.Server{Addr: ":" + cfg.port, Handler: mux}
	go func() {
		log.Printf("listening on :%s (%dx%d grid, tick %s)", cfg.port, cfg.width, cfg.height, cfg.tick)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down")
	// Open SSE streams never finish on their own, so don't wait long for them.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx)
}
