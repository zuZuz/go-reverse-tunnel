package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"reverseproxy/sdk"
)

func main() {
	endpoint := flag.String("endpoint", "127.0.0.1:9000", "gateway agent address")
	flag.Parse()
	token := os.Getenv("PROXY_TOKEN")
	if token == "" {
		slog.Error("PROXY_TOKEN is required")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	agent := sdk.NewAgent()
	done := make(chan error, 1)
	go func() { done <- agent.Start(token, *endpoint) }()
	select {
	case err := <-done:
		stop()
		if err != nil {
			slog.Error("agent stopped", "err", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		agent.Stop()
		stop()
	}
}
