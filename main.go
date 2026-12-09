package main

import (
	"log"
)

func main() {
	log.Println("[Main] Initializing Skimmarr VOD Caching Proxy...")

	// 1. Load configuration from environment variables
	LoadConfig()

	// 2. Initialize HTTP Client with cookies and custom redirect handler
	InitHTTPClient()

	// 3. Initialize Log Broker (redirects standard logs to console and SSE listeners)
	InitLogBroker()

	// 3b. Initialize persistent grace-gap, dead-zone, and cache lifecycle analytics
	InitGraceTelemetry()
	InitDeadZoneTelemetry()
	InitCacheAnalytics()

	// 4. Initialize Storage Backend (Local filesystem or S3)
	if err := InitStorage(); err != nil {
		log.Fatalf("[Main] Failed to initialize storage backend: %v", err)
	}

	// 5. Initialize Cache Registry (scans directory, calculates cache size, sets bounds)
	InitRegistry()

	// 6. Initialize Prehydration Manager (Dispatcharr capacity awareness & next episode prehydration)
	InitPrehydrationManager()

	// 7. Start HTTP Servers (Media streams and Dashboard UI)
	StartServer()
}
