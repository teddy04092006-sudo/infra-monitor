package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/example/infra-monitor/internal/alerter"
	"github.com/example/infra-monitor/internal/api"
	"github.com/example/infra-monitor/internal/checker"
	"github.com/example/infra-monitor/internal/storage"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return d
}

func main() {
	addr := env("ADDR", ":8080")
	dbPath := env("DB_PATH", "monitor.db")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := storage.Open(dbPath)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer store.Close()

	if env("SEED_DEMO", "true") == "true" {
		_, port, err := net.SplitHostPort(addr)
		if err != nil || port == "" {
			port = "8080"
		}
		if err := store.SeedDemo("http://127.0.0.1:" + port); err != nil {
			log.Fatalf("seed demo data: %v", err)
		}
	}

	hub := api.NewHub()
	al := alerter.New(store, alerter.ConfigFromEnv())
	engine := checker.NewEngine(store, al, hub.Broadcast, envInt("WORKERS", 16))
	if err := engine.Start(ctx); err != nil {
		log.Fatalf("start engine: %v", err)
	}

	// Retention: drop old samples once an hour.
	retention := envInt("RETENTION_DAYS", 30)
	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if n, err := store.PurgeBefore(time.Now().AddDate(0, 0, -retention)); err != nil {
					log.Printf("purge: %v", err)
				} else if n > 0 {
					log.Printf("purged %d old check logs", n)
				}
			}
		}
	}()

	srv := &http.Server{
		Addr:              addr,
		Handler:           api.NewServer(store, engine, hub, os.Getenv("ADMIN_TOKEN")).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("dashboard on http://localhost%s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	engine.Wait()
}
