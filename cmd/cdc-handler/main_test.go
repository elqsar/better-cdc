package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"better-cdc/internal/config"
	"better-cdc/internal/publisher"

	"go.uber.org/zap"
)

func TestBuildPublisher_RequiresNATSByDefault(t *testing.T) {
	_, err := buildPublisher(config.Config{}, zap.NewNop())
	if err == nil {
		t.Fatal("expected error when no NATS URLs are configured")
	}
}

func TestBuildPublisher_AllowsExplicitNoopPublisher(t *testing.T) {
	pub, err := buildPublisher(config.Config{
		AllowNoopPublisher: true,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := pub.(*publisher.NoopPublisher); !ok {
		t.Fatalf("expected noop publisher, got %T", pub)
	}
}

func TestBuildPublisher_NoopPublisherIsNotReady(t *testing.T) {
	pub, err := buildPublisher(config.Config{
		AllowNoopPublisher: true,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ready, ok := pub.(interface {
		Ready(context.Context) error
	})
	if !ok {
		t.Fatalf("expected readiness-capable publisher, got %T", pub)
	}
	if err := ready.Ready(context.Background()); err == nil {
		t.Fatal("expected noop publisher to report not ready")
	}
}

func TestBuildPublisher_TrimsConfiguredNATSURLs(t *testing.T) {
	pub, err := buildPublisher(config.Config{
		NATSURLs:    []string{" nats://localhost:4222 ", "", "  nats://localhost:4223"},
		NATSTimeout: 5 * time.Second,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := pub.(*publisher.JetStreamPublisher); !ok {
		t.Fatalf("expected jetstream publisher, got %T", pub)
	}
}

func TestParseRedriveSkips(t *testing.T) {
	skip, err := parseRedriveSkips([]string{"--skip", "a", "--skip", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(skip) != 2 || !skip["a"] || !skip["b"] {
		t.Fatalf("unexpected skips: %v", skip)
	}
	if skip, err = parseRedriveSkips(nil); err != nil || len(skip) != 0 {
		t.Fatalf("empty args: %v %v", skip, err)
	}
	for _, bad := range [][]string{{"--skip"}, {"--skip", ""}, {"a"}, {"--force", "a"}} {
		if _, err := parseRedriveSkips(bad); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}

func TestRunDLQ_ValidatesDLQConfigBeforeConnect(t *testing.T) {
	cfg := config.DefaultConfig()
	// Default policy is "crash", so main's Validate() skips DLQ checks.
	// runDLQ must still enforce DLQ validation before attempting to connect.
	cfg.DLQSubjectPrefix = "cdc.overlap"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected crash config to pass base Validate, got %v", err)
	}

	var out bytes.Buffer
	err := runDLQ(context.Background(), cfg, zap.NewNop(), []string{"list"}, &out)
	if err == nil || !strings.Contains(err.Error(), "invalid DLQ configuration") {
		t.Fatalf("expected invalid DLQ configuration error, got %v", err)
	}
}

func TestLoadAndBuildPublisher_NoopWithEmptyNATSURL(t *testing.T) {
	t.Setenv("NATS_URL", "")
	t.Setenv("ALLOW_NOOP_PUBLISHER", "true")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	pub, err := buildPublisher(cfg, zap.NewNop())
	if err != nil {
		t.Fatalf("buildPublisher: %v", err)
	}
	if _, ok := pub.(*publisher.NoopPublisher); !ok {
		t.Fatalf("expected *publisher.NoopPublisher, got %T", pub)
	}
}
