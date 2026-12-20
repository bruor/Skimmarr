package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	log.Println("[Main] Initializing Skimmarr VOD Caching Proxy...")

	app, err := InitApp()
	if err != nil {
		log.Fatalf("[Main] Failed to initialize storage backend: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := app.ServeWithContext(ctx, defaultHTTPShutdownTimeout); err != nil {
		log.Printf("[Main] Failed to start or serve HTTP server: %v", err)
		app.Shutdown(defaultCommitShutdownTimeout)
		os.Exit(1)
	}

	app.Shutdown(defaultCommitShutdownTimeout)
}
