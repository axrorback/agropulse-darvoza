package main

import (
	"context"
	_ "embed"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
)

//go:embed web/index.html
var indexHTML []byte

func routes(hub *Hub) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Frame-Options", "DENY")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("GET /ws", hub.ServeWS)
	return mux
}

func main() {
	// Lokal ishlatganda .env o'qiladi; production'da env var yetarli
	_ = godotenv.Load()

	cfg, err := LoadConfig()
	if err != nil {
		log.Fatalf("Sozlama xatosi: %v", err)
	}

	hub := NewHub(cfg)
	hub.gate.Connect()
	go hub.Heartbeat()

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: routes(hub), ReadHeaderTimeout: 10 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("Darvoza serveri: %s (qurilma: %s, broker: %s)", cfg.HTTPAddr, cfg.DeviceID, cfg.brokerHost())
	if cfg.TLSCertFile != "" {
		err = srv.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile)
	} else {
		err = srv.ListenAndServe()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("HTTP server xatosi: %v", err)
	}
	hub.gate.Close()
}
