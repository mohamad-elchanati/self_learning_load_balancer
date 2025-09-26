package balancer

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"self_learning_load_balancer/internal/config"
)

func mustBackend(t *testing.T, id, rawURL string) *Backend {
	t.Helper()
	backend, err := newBackend(id, rawURL, 2*time.Second)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	return backend
}

func TestLoadBalancerEndToEnd(t *testing.T) {
	// Slow server (80ms)
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(80 * time.Millisecond)
		fmt.Fprint(w, "slow")
	}))
	defer slowServer.Close()

	// Fast server (10ms)
	fastServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		fmt.Fprint(w, "fast")
	}))
	defer fastServer.Close()

	cfg := &config.Config{
		ListenAddress:       ":0",
		HealthCheckInterval: 100 * time.Millisecond,
		RequestTimeout:      2 * time.Second,
		Strategies:          config.StrategyConfig{Epsilon: 0.1, MinEpsilon: 0.1, Decay: 1.0},
		Backends: []config.Backend{
			{ID: "slow", URL: slowServer.URL},
			{ID: "fast", URL: fastServer.URL},
		},
	}

	lb, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Pin exploration to zero so the selector exploits the best strategy.
	lb.selector.SetExplorationRate(0, 0)

	// Start health checks.
	lb.Start()
	defer lb.Stop()

	// Seed the fast backend with a low latency observation so strategies that rely
	// on EMA latency will prefer it deterministically even with no exploration.
	for _, b := range lb.backends {
		switch b.ID {
		case "fast":
			b.RecordObservation(10*time.Millisecond, true)
		case "slow":
			b.RecordObservation(80*time.Millisecond, true)
		}
	}

	// Serve requests using ServeHTTP directly.
	req := httptest.NewRequest(http.MethodGet, "http://lb/", nil)
	for i := 0; i < 10; i++ {
		w := httptest.NewRecorder()
		lb.ServeHTTP(w, req)
		if w.Result().StatusCode != http.StatusOK {
			t.Fatalf("unexpected status: %d", w.Result().StatusCode)
		}
	}

	// Verify fast backend handled more requests and has a positive EMA.
	var fastB, slowB *Backend
	for _, b := range lb.backends {
		if b.ID == "fast" {
			fastB = b
		}
		if b.ID == "slow" {
			slowB = b
		}
	}
	if fastB == nil || slowB == nil {
		t.Fatalf("backends not found")
	}

	fastSnap := fastB.Snapshot()
	slowSnap := slowB.Snapshot()
	if !(fastSnap.LatencyEMA > 0) {
		t.Fatalf("expected fast EMA > 0, got %f", fastSnap.LatencyEMA)
	}
	if !(fastSnap.Requests > slowSnap.Requests) {
		t.Fatalf("expected fast to handle more requests, got fast=%d slow=%d", fastSnap.Requests, slowSnap.Requests)
	}
}
