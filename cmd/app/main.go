package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"postgres-go-consistency-lab/internal/db"
	"postgres-go-consistency-lab/internal/router"
)

func main() {
	cfg := db.Config{
		PrimaryDSN:  getEnv("PRIMARY_DSN", "postgres://appuser:apppass@localhost:5437/appdb?sslmode=disable"),
		Replica1DSN: getEnv("REPLICA1_DSN", "postgres://appuser:apppass@localhost:5438/appdb?sslmode=disable"),
		Replica2DSN: getEnv("REPLICA2_DSN", "postgres://appuser:apppass@localhost:5439/appdb?sslmode=disable"),
	}

	store, err := db.NewStore(context.Background(), cfg)
	if err != nil {
		log.Fatalf("failed to connect to databases: %v", err)
	}
	defer store.Close()

	r := router.New(store)

	srv := &http.Server{
		Addr:              getEnv("HTTP_ADDR", ":8080"),
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("HTTP server listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
