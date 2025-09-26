package balancer

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"self_learning_load_balancer/internal/config"
)

func TestLeastLatencyStrategy(t *testing.T) {
	fastServ := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	slowServ := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(func() {
		fastServ.Close()
		slowServ.Close()
	})

	fast := mustBackend(t, "fast", fastServ.URL)
	slow := mustBackend(t, "slow", slowServ.URL)

	slow.RecordObservation(150*time.Millisecond, true)
	fast.RecordObservation(20*time.Millisecond, true)

	strategy := &LeastLatencyStrategy{}
	backend, err := strategy.SelectBackend([]*Backend{slow, fast})
	if err != nil {
		t.Fatalf("SelectBackend: %v", err)
	}
	if backend.ID != "fast" {
		t.Fatalf("expected fast backend, got %s", backend.ID)
	}
}

func TestLeastConnectionsStrategy(t *testing.T) {
	a := mustBackend(t, "a", "http://example.com")
	b := mustBackend(t, "b", "http://example.org")

	a.incrementConnections()
	a.incrementConnections()
	b.incrementConnections()

	a.RecordObservation(50*time.Millisecond, true)
	b.RecordObservation(60*time.Millisecond, true)

	strategy := &LeastConnectionsStrategy{}
	backend, err := strategy.SelectBackend([]*Backend{a, b})
	if err != nil {
		t.Fatalf("SelectBackend: %v", err)
	}
	if backend.ID != "b" {
		t.Fatalf("expected backend b, got %s", backend.ID)
	}
}

func TestPredictiveStrategy(t *testing.T) {
	a := mustBackend(t, "a", "http://example.com")
	b := mustBackend(t, "b", "http://example.org")

	// Backend A improving latency trend and high success.
	a.RecordObservation(120*time.Millisecond, true)
	a.RecordObservation(90*time.Millisecond, true)
	a.RecordObservation(70*time.Millisecond, true)

	// Backend B degrading latency trend with lower success.
	b.RecordObservation(60*time.Millisecond, true)
	b.RecordObservation(80*time.Millisecond, false)
	b.RecordObservation(100*time.Millisecond, true)

	strategy := &PredictiveStrategy{}
	backend, err := strategy.SelectBackend([]*Backend{a, b})
	if err != nil {
		t.Fatalf("SelectBackend: %v", err)
	}
	if backend.ID != "a" {
		t.Fatalf("expected backend a, got %s", backend.ID)
	}
}

type stubStrategy struct{ name string }

func (s *stubStrategy) Name() string { return s.name }
func (s *stubStrategy) SelectBackend(backends []*Backend) (*Backend, error) {
	return backends[0], nil
}

func TestEpsilonGreedySelectorPrefersHigherReward(t *testing.T) {
	backend := mustBackend(t, "a", "http://example.com")

	s1 := &stubStrategy{name: "s1"}
	s2 := &stubStrategy{name: "s2"}

	selector := NewEpsilonGreedySelector([]Strategy{s1, s2}, config.StrategyConfig{Epsilon: 0.2, MinEpsilon: 0.05, Decay: 0.9})
	selector.SetRand(rand.New(rand.NewSource(42)))

	// Teach the selector that s2 is better.
	selector.Update("s1", 0.1)
	selector.Update("s2", 0.9)

	// Force exploitation deterministically.
	selector.SetExplorationRate(0, 0)

	strategy, _, err := selector.Select([]*Backend{backend})
	if err != nil {
		t.Fatalf("Select: %v", err)
	}
	if strategy.Name() != "s2" {
		t.Fatalf("expected strategy s2 after rewards, got %s", strategy.Name())
	}
}
