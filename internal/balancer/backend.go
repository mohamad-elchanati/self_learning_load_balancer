package balancer

import (
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"self_learning_load_balancer/internal/config"
)

const (
	latencyAlpha = 0.2
	successAlpha = 0.1
)

// Backend represents a single upstream service instance that can accept proxied traffic.
type Backend struct {
	ID     string
	URL    *url.URL
	Proxy  *httputil.ReverseProxy
	Client *http.Client

	healthy atomic.Bool

	metricsMu      sync.RWMutex
	latencyEMA     float64
	prevLatencyEMA float64
	latencyTrend   float64
	successEMA     float64
	requests       uint64
	successes      uint64

	activeConnections atomic.Int64

	// Sliding window metrics for p95 and error rate.
	metricsWindow int
	latWin        []float64
	succWin       []bool
	winIdx        int
	winCount      int

	// Circuit breaker state
	cbMu               sync.Mutex
	cbFailures         int
	cbOpen             bool
	cbOpenUntil        time.Time
	cbFailureThreshold int
	cbCooldown         time.Duration
}

// newBackend constructs a Backend from a configuration definition.
func newBackend(id string, rawURL string, timeout time.Duration) (*Backend, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}

	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = transport
	proxy.ErrorHandler = func(rw http.ResponseWriter, req *http.Request, err error) {
		http.Error(rw, err.Error(), http.StatusBadGateway)
	}

	backend := &Backend{
		ID:     id,
		URL:    u,
		Proxy:  proxy,
		Client: client,
		// Defaults for metrics window and circuit breaker; may be overridden by LB config.
		metricsWindow:       200,
		cbFailureThreshold:  5,
		cbCooldown:          30 * time.Second,
	}
	backend.healthy.Store(true) // optimistic default

	// Initialize sliding window buffers with default size.
	backend.latWin = make([]float64, backend.metricsWindow)
	backend.succWin = make([]bool, backend.metricsWindow)

	return backend, nil
}

// ApplyConfig allows the load balancer to supply circuit breaker settings
// and metrics window size from configuration.
func (b *Backend) ApplyConfig(cbCfg config.CircuitBreakerConfig, window int) {
	b.metricsMu.Lock()
	defer b.metricsMu.Unlock()
	if cbCfg.FailureThreshold > 0 {
		b.cbFailureThreshold = cbCfg.FailureThreshold
	}
	if cbCfg.Cooldown > 0 {
		b.cbCooldown = cbCfg.Cooldown
	}
	if window > 0 && window != b.metricsWindow {
		b.metricsWindow = window
		b.latWin = make([]float64, b.metricsWindow)
		b.succWin = make([]bool, b.metricsWindow)
		b.winIdx = 0
		b.winCount = 0
	}
}

// MarkHealthy marks the backend as reachable and available.
func (b *Backend) MarkHealthy() {
	b.healthy.Store(true)
}

// MarkUnhealthy marks the backend as currently unavailable.
func (b *Backend) MarkUnhealthy() {
	b.healthy.Store(false)
}

// Healthy returns whether the backend is currently considered healthy.
func (b *Backend) Healthy() bool {
	return b.healthy.Load()
}

// Available returns whether the backend is considered routable, combining
// health status and circuit breaker state.
func (b *Backend) Available() bool {
	if !b.Healthy() {
		return false
	}
	b.cbMu.Lock()
	defer b.cbMu.Unlock()
	if b.cbOpen {
		// If cooldown elapsed, allow traffic (half-open). A subsequent success
		// will close the breaker; failures will open it again.
		if time.Now().After(b.cbOpenUntil) {
			return true
		}
		return false
	}
	return true
}

// ActiveConnections returns the number of in-flight requests for this backend.
func (b *Backend) ActiveConnections() int64 {
	return b.activeConnections.Load()
}

// incrementConnections increments the count of in-flight requests.
func (b *Backend) incrementConnections() {
	b.activeConnections.Add(1)
}

// decrementConnections decrements the count of in-flight requests.
func (b *Backend) decrementConnections() {
	b.activeConnections.Add(-1)
}

// RecordObservation updates the backend's internal metrics after serving a request.
func (b *Backend) RecordObservation(latency time.Duration, success bool) {
	latencySeconds := latency.Seconds()

	b.metricsMu.Lock()
	defer b.metricsMu.Unlock()

	b.requests++
	if success {
		b.successes++
	}

	if b.latencyEMA == 0 {
		b.latencyEMA = latencySeconds
		b.prevLatencyEMA = latencySeconds
	} else {
		b.latencyEMA = (1-latencyAlpha)*b.latencyEMA + latencyAlpha*latencySeconds
		b.latencyTrend = b.latencyEMA - b.prevLatencyEMA
		b.prevLatencyEMA = b.latencyEMA
	}

	value := 0.0
	if success {
		value = 1.0
	}
	if b.successEMA == 0 {
		b.successEMA = value
	} else {
		b.successEMA = (1-successAlpha)*b.successEMA + successAlpha*value
	}

	// Update sliding window
	if b.metricsWindow > 0 {
		idx := b.winIdx % b.metricsWindow
		b.latWin[idx] = latencySeconds
		b.succWin[idx] = success
		b.winIdx++
		if b.winCount < b.metricsWindow {
			b.winCount++
		}
	}

	// Update circuit breaker state
	b.notifyCircuit(success)
}

// MetricsSnapshot returns a point-in-time view of the backend's metrics for decision making.
type MetricsSnapshot struct {
	LatencyEMA   float64
	LatencyTrend float64
	SuccessEMA   float64
	Requests     uint64
	Successes    uint64
	P95          float64
	ErrorRate    float64
	CircuitOpen  bool
	CircuitUntil time.Time
	CircuitFails int
}

// Snapshot returns a copy of the backend metrics.
func (b *Backend) Snapshot() MetricsSnapshot {
	b.metricsMu.RLock()
	// Copy out local metrics
	ema := b.latencyEMA
	trend := b.latencyTrend
	succ := b.successEMA
	reqs := b.requests
	ok := b.successes
	n := b.winCount
	var p95 float64
	var errRate float64
	if n > 0 {
		lats := make([]float64, n)
		copy(lats, b.latWin[:n])
		var successes int
		for i := 0; i < n; i++ {
			if b.succWin[i] {
				successes++
			}
		}
		errRate = 1.0 - float64(successes)/float64(n)
		sort.Float64s(lats)
		rank := int(math.Ceil(0.95*float64(n))) - 1
		if rank < 0 {
			rank = 0
		}
		if rank >= len(lats) {
			rank = len(lats) - 1
		}
		if len(lats) > 0 {
			p95 = lats[rank]
		}
	}
	b.metricsMu.RUnlock()

	b.cbMu.Lock()
	cbOpen := b.cbOpen
	cbUntil := b.cbOpenUntil
	cbFails := b.cbFailures
	b.cbMu.Unlock()

	return MetricsSnapshot{
		LatencyEMA:   ema,
		LatencyTrend: trend,
		SuccessEMA:   succ,
		Requests:     reqs,
		Successes:    ok,
		P95:          p95,
		ErrorRate:    errRate,
		CircuitOpen:  cbOpen,
		CircuitUntil: cbUntil,
		CircuitFails: cbFails,
	}
}

// notifyCircuit updates circuit breaker counters and state based on outcome.
func (b *Backend) notifyCircuit(success bool) {
    b.cbMu.Lock()
    defer b.cbMu.Unlock()
    now := time.Now()
    if b.cbOpen {
        // We are in open state; if cooldown elapsed, we are effectively half-open.
        if now.After(b.cbOpenUntil) {
            if success {
                // Close breaker on success after half-open probe
                b.cbOpen = false
                b.cbOpenUntil = time.Time{}
                b.cbFailures = 0
            } else {
                // Immediate re-open on failure in half-open
                b.cbOpen = true
                b.cbOpenUntil = now.Add(b.cbCooldown)
                b.cbFailures = 0
            }
            return
        }
        // Still within cooldown; remain open regardless of outcome.
        return
    }
    if success {
        b.cbFailures = 0
        return
    }
    b.cbFailures++
    if b.cbFailures >= b.cbFailureThreshold {
        b.cbOpen = true
        b.cbOpenUntil = now.Add(b.cbCooldown)
        b.cbFailures = 0
    }
}
