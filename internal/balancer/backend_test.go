package balancer

import (
	"testing"
	"time"

	"self_learning_load_balancer/internal/config"
)

func TestCircuitBreakerOpensAndHalfOpen(t *testing.T) {
	b, err := newBackend("bad", "http://example.com", 2*time.Second)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	// Configure small threshold and cooldown
	b.ApplyConfig(config.CircuitBreakerConfig{FailureThreshold: 2, Cooldown: 100 * time.Millisecond}, 20)

	// Two failures -> open circuit
	b.RecordObservation(50*time.Millisecond, false)
	b.RecordObservation(50*time.Millisecond, false)
	if b.Available() {
		t.Fatalf("expected circuit open, backend should be unavailable")
	}

	// After cooldown it should be half-open (available for a probe)
	time.Sleep(120 * time.Millisecond)
	if !b.Available() {
		t.Fatalf("expected half-open (available) after cooldown")
	}

	// Failure again should re-open circuit
	b.RecordObservation(50*time.Millisecond, false)
	if b.Available() {
		t.Fatalf("expected circuit open again after failure in half-open state")
	}
}

func TestSlidingWindowP95AndErrorRate(t *testing.T) {
	b, err := newBackend("win", "http://example.com", 2*time.Second)
	if err != nil {
		t.Fatalf("newBackend: %v", err)
	}
	b.ApplyConfig(config.CircuitBreakerConfig{}, 20)

	// 20 observations, latencies from 10ms..200ms, success alternating
	for i := 1; i <= 20; i++ {
		lat := time.Duration(i*10) * time.Millisecond
		success := i%2 == 0
		b.RecordObservation(lat, success)
	}
	snap := b.Snapshot()
	if snap.P95 <= 0 {
		t.Fatalf("expected p95 > 0, got %f", snap.P95)
	}
	// With alternating success every other request, error rate ~= 0.5
	if snap.ErrorRate < 0.4 || snap.ErrorRate > 0.6 {
		t.Fatalf("expected error rate around 0.5, got %f", snap.ErrorRate)
	}
}
