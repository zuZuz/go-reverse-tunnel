package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"reverseproxy/internal/gateway"
)

func main() {
	proxy := flag.String("proxy", "127.0.0.1:8080", "HTTP CONNECT listen address")
	agents := flag.String("agents", "127.0.0.1:9000", "agent listen address")
	flag.Parse()
	g, err := gateway.Listen(*proxy, *agents, os.Getenv("PROXY_TOKEN"))
	if err != nil {
		slog.Error("start gateway (check addresses and PROXY_TOKEN)", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	slog.Info("gateway listening", "proxy", g.ProxyAddr(), "agents", g.AgentAddr())
	err = g.Serve(ctx)
	stop()
	if err != nil {
		slog.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}
