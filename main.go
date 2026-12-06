package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"message-broker/broker"
	"message-broker/fault"
	"message-broker/routing"
)

const (
	traceIDHeader  = "X-Trace-Id"
	defaultTraceID = "default-trace-xyz"
)

var agentHTTPClient = &http.Client{Timeout: 5 * time.Second}

// main loads configuration, wires routing and optional fault injection, and serves the API.
func main() {
	cfg, err := loadConfig(os.LookupEnv)
	if err != nil {
		log.Fatalf("Config: %v", err)
	}
	resolver, err := newResolver(cfg)
	if err != nil {
		log.Fatalf("Routing: %v", err)
	}

	deliver := webhookDelivery{resolver: resolver, client: agentHTTPClient}.deliver
	var injector *fault.Injector
	if cfg.FaultInjection {
		injector = fault.New(nil)
		deliver = injector.Wrap(deliver)
		log.Printf("Fault injection ENABLED: configure it with PUT /admin/fault")
	}

	var store broker.MessageStore = broker.NewMemoryStore()
	var postgresStore *broker.PostgresStore
	if cfg.StorageBackend == "postgres" {
		openCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		postgresStore, err = broker.OpenPostgresStore(openCtx, cfg.DatabaseURL)
		cancel()
		if err != nil {
			log.Fatalf("PostgreSQL: %v", err)
		}
		defer func() {
			if err := postgresStore.Close(); err != nil {
				log.Printf("Close PostgreSQL connection: %v", err)
			}
		}()
		store = postgresStore
		log.Printf("Storage: PostgreSQL")
	} else {
		log.Printf("WARNING: using process-local memory storage; queued messages are lost on restart")
	}

	messageBroker, err := broker.NewWithStore(deliver, cfg.RetryInterval, store)
	if err != nil {
		log.Fatal(err)
	}
	var pullAgents []string
	for agentID, route := range cfg.AgentRoutes {
		if routing.IsPullRoute(route) {
			pullAgents = append(pullAgents, agentID)
		}
	}
	messageBroker.MarkPullAgents(pullAgents...)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		messageBroker.RunWorker(ctx)
	}()

	log.Printf("Routing: static routes for %d agent(s) (%d pull-only), registry lookup %q",
		len(cfg.AgentRoutes), len(pullAgents), cfg.RegistryLookupURL)
	server := &apiServer{
		broker:         messageBroker,
		faultInjector:  injector,
		checkRecipient: recipientChecker(resolver, messageBroker),
	}
	if postgresStore != nil {
		server.ready = postgresStore.Ready
	}
	fmt.Printf("Broker đang khởi động tại %s...\n", cfg.ListenAddr)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           server.handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		serverErrors <- httpServer.ListenAndServe()
	}()
	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server: %v", err)
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("Shut down HTTP server: %v", err)
		}
		cancel()
	}
	stop()
	<-workerDone
}

// recipientChecker reports routing.ErrAgentNotFound for an agent that is neither
// routed (AGENT_ROUTES or the Service Registry) nor currently polling GET /receive.
func recipientChecker(resolver routing.Resolver, messageBroker *broker.Broker) func(context.Context, string) error {
	return func(ctx context.Context, agentID string) error {
		if messageBroker.IsPulling(agentID) {
			return nil
		}
		if _, err := resolver.Resolve(ctx, agentID); err != nil && !errors.Is(err, routing.ErrPullOnly) {
			return err
		}
		return nil
	}
}
