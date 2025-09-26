package balancer

import (
	"errors"
	"math"
	"math/rand"
	"sync"
	"time"

	"self_learning_load_balancer/internal/config"
)

// Strategy defines the behaviour for selecting the next backend.
// Implementations use aggregated metrics exposed by `Backend.Snapshot()` to
// decide which backend should handle the current request.
type Strategy interface {
	// Name is a stable identifier used to track reward over time.
	Name() string
	// SelectBackend chooses one backend from the provided slice. Implementations
	// should be deterministic for the same input to make learning stable.
	SelectBackend(backends []*Backend) (*Backend, error)
}

type strategyStats struct {
	value float64
	plays int
}

// EpsilonGreedySelector chooses a routing strategy using an epsilon-greedy policy.
type EpsilonGreedySelector struct {
	mu         sync.Mutex
	strategies []Strategy
	stats      map[string]*strategyStats

	rand       *rand.Rand
	epsilon    float64
	minEps     float64
	decay      float64
}

// NewEpsilonGreedySelector constructs a selector over the supplied strategies.
func NewEpsilonGreedySelector(strategies []Strategy, cfg config.StrategyConfig) *EpsilonGreedySelector {
	s := &EpsilonGreedySelector{
		strategies: strategies,
		stats:      make(map[string]*strategyStats, len(strategies)),
		rand:       rand.New(rand.NewSource(time.Now().UnixNano())),
		epsilon:    cfg.Epsilon,
		minEps:     cfg.MinEpsilon,
		decay:      cfg.Decay,
	}
	if s.epsilon <= 0 {
		s.epsilon = 0.2
	}
	if s.minEps <= 0 {
		s.minEps = 0.05
	}
	if s.decay <= 0 || s.decay >= 1 {
		s.decay = 0.995
	}

	for _, strategy := range strategies {
		s.stats[strategy.Name()] = &strategyStats{}
	}

	return s
}

// Select returns the strategy to use and the backend it recommends.
func (s *EpsilonGreedySelector) Select(backends []*Backend) (Strategy, *Backend, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(backends) == 0 {
		return nil, nil, errors.New("no healthy backends available")
	}

	// Determine strategy using epsilon-greedy selection.
	var chosen Strategy
	if s.rand.Float64() < s.epsilon {
		// Exploration: choose a random strategy.
		chosen = s.strategies[s.rand.Intn(len(s.strategies))]
	} else {
		// Exploitation: choose the strategy with the highest reward.
		var best float64 = math.Inf(-1)
		for _, strategy := range s.strategies {
			stat := s.stats[strategy.Name()]
			if stat.plays == 0 {
				// Encourage trying strategies that have not been sampled yet.
				chosen = strategy
				best = math.Inf(1)
				break
			}
			if stat.value > best {
				best = stat.value
				chosen = strategy
			}
		}
		if chosen == nil {
			chosen = s.strategies[0]
		}
	}

	backend, err := chosen.SelectBackend(backends)
	if err != nil {
		return nil, nil, err
	}

	// Decay epsilon after each selection.
	s.epsilon *= s.decay
	if s.epsilon < s.minEps {
		s.epsilon = s.minEps
	}

	return chosen, backend, nil
}

// Update notifies the selector of the reward observed for the given strategy.
func (s *EpsilonGreedySelector) Update(strategyName string, reward float64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stat, ok := s.stats[strategyName]
	if !ok {
		return
	}

	stat.plays++
	if stat.plays == 1 {
		stat.value = reward
		return
	}

	learningRate := 1.0 / float64(stat.plays)
	stat.value = (1-learningRate)*stat.value + learningRate*reward
}

// SetRand allows tests to supply a deterministic RNG.
func (s *EpsilonGreedySelector) SetRand(r *rand.Rand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rand = r
}

// SetExplorationRate allows tests (and advanced users) to fix the exploration
// probability epsilon and the lower bound minEps. Use (0,0) to force pure
// exploitation of the currently best-known strategy.
func (s *EpsilonGreedySelector) SetExplorationRate(epsilon, minEpsilon float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epsilon = epsilon
	s.minEps = minEpsilon
}

// LeastLatencyStrategy picks the backend with the lowest exponential moving average latency.
type LeastLatencyStrategy struct{}

func (s *LeastLatencyStrategy) Name() string { return "least_latency" }

func (s *LeastLatencyStrategy) SelectBackend(backends []*Backend) (*Backend, error) {
	if len(backends) == 0 {
		return nil, errors.New("no backends available")
	}

	var selected *Backend
	best := math.Inf(1)
	for _, backend := range backends {
		snap := backend.Snapshot()
		latency := snap.LatencyEMA
		if latency <= 0 {
			// Treat unknown latency as worst to avoid biasing to first backend.
			latency = math.Inf(1)
		}
		if latency < best {
			best = latency
			selected = backend
		}
	}

	if selected == nil {
		selected = backends[0]
	}

	return selected, nil
}

// LeastConnectionsStrategy picks the backend with the fewest active connections.
type LeastConnectionsStrategy struct{}

func (s *LeastConnectionsStrategy) Name() string { return "least_connections" }

func (s *LeastConnectionsStrategy) SelectBackend(backends []*Backend) (*Backend, error) {
	if len(backends) == 0 {
		return nil, errors.New("no backends available")
	}

	var selected *Backend
	best := math.MaxInt64
	bestLatency := math.Inf(1)
	for _, backend := range backends {
		connections := backend.ActiveConnections()
		snap := backend.Snapshot()
		latency := snap.LatencyEMA
		if latency <= 0 {
			latency = bestLatency
		}
		if int(connections) < best || (int(connections) == best && latency < bestLatency) {
			best = int(connections)
			bestLatency = latency
			selected = backend
		}
	}

	if selected == nil {
		selected = backends[0]
	}

	return selected, nil
}

// PredictiveStrategy uses both latency trend and success rate to forecast the best backend.
type PredictiveStrategy struct{}

func (s *PredictiveStrategy) Name() string { return "predictive" }

func (s *PredictiveStrategy) SelectBackend(backends []*Backend) (*Backend, error) {
	if len(backends) == 0 {
		return nil, errors.New("no backends available")
	}

	var selected *Backend
	bestScore := math.Inf(1)
	for _, backend := range backends {
		snap := backend.Snapshot()
		latency := snap.LatencyEMA
		if latency <= 0 {
			latency = 0.5
		}
		trend := snap.LatencyTrend
		success := snap.SuccessEMA

		score := latency + 0.5*math.Max(0, trend) - 0.5*success
		if score < bestScore {
			bestScore = score
			selected = backend
		}
	}

	if selected == nil {
		selected = backends[0]
	}

	return selected, nil
}
