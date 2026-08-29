package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/api"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

func main() {
	port := flag.Int("port", 8081, "Port for the task queue REST API")
	numWorkers := flag.Int("workers", 4, "Number of concurrent worker goroutines")
	flag.Parse()

	// Logger setup
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	slog.Info("Initializing Go Task Queue Engine", "port", *port, "workers", *numWorkers)

	pool := worker.NewPool(*numWorkers, 1000)

	// Register Task Handlers
	pool.RegisterHandler("send-email", func(ctx context.Context, payload []byte) (string, error) {
		// Simulate network latency
		time.Sleep(150 * time.Millisecond)
		return "Email dispatched successfully", nil
	})

	pool.RegisterHandler("process-image", func(ctx context.Context, payload []byte) (string, error) {
		// Simulate CPU-bound work
		time.Sleep(300 * time.Millisecond)
		return "Image thumbnails generated at 100x100 and 300x300", nil
	})

	pool.RegisterHandler("compute-report", func(ctx context.Context, payload []byte) (string, error) {
		time.Sleep(200 * time.Millisecond)
		// Occasionally simulate intermittent transient failure to showcase retry logic
		if rand.Float32() < 0.15 {
			return "", fmt.Errorf("transient database connection timeout")
		}
		return "Weekly analytics report computed: 14,200 records processed", nil
	})

	pool.Start()

	// Setup API Server
	apiServer := api.NewServer(pool)
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: apiServer.Handler(),
	}

	// Listen in background
	go func() {
		slog.Info("Task Queue REST API listening", "addr", fmt.Sprintf("http://localhost:%d", *port))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "err", err)
		}
	}()

	// Graceful shutdown handling
	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, os.Interrupt, syscall.SIGTERM)

	<-stopChan
	slog.Info("Shutdown signal received. Gracefully draining workers...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)

	pool.Stop()
	slog.Info("Task Queue Engine stopped successfully")
}
