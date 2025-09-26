package balancer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"self_learning_load_balancer/internal/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// LoadBalancer is responsible for dispatching requests to healthy backends and
// adapting strategy choices using runtime feedback.
type LoadBalancer struct {
	cfg        *config.Config
	backends   []*Backend
	strategies []Strategy
	selector   *EpsilonGreedySelector

	client *http.Client

	healthInterval time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	mu sync.RWMutex

	// Prometheus metrics
	promEnabled bool
	reqCounter  *prometheus.CounterVec
	reqLatency  *prometheus.HistogramVec
}

// statusClass normalizes HTTP status code into a class label for metrics.
func statusClass(code int) string {
    switch {
    case code >= 200 && code < 300:
        return "2xx"
    case code >= 300 && code < 400:
        return "3xx"
    case code >= 400 && code < 500:
        return "4xx"
    default:
        return "5xx"
    }
}

// New constructs a load balancer from the provided configuration.
func New(cfg *config.Config) (*LoadBalancer, error) {
	if cfg == nil {
		return nil, errors.New("config cannot be nil")
	}

	lb := &LoadBalancer{
		cfg:            cfg,
		healthInterval: cfg.HealthCheckInterval,
		client: &http.Client{
			Timeout: cfg.RequestTimeout,
		},
	}

	// Apply defaults if cfg was constructed programmatically (not via config.Load())
	if lb.cfg.HealthCheckPath == "" {
		lb.cfg.HealthCheckPath = "/"
	}
	if lb.cfg.RewardWeights.Latency == 0 && lb.cfg.RewardWeights.Success == 0 && lb.cfg.RewardWeights.Trend == 0 {
		lb.cfg.RewardWeights.Latency = 1.0
		lb.cfg.RewardWeights.Success = 0.5
		lb.cfg.RewardWeights.Trend = 0.0
	}
	if lb.cfg.Prometheus.Path == "" {
		lb.cfg.Prometheus.Path = "/metrics"
	}

	for _, b := range cfg.Backends {
		backend, err := newBackend(b.ID, b.URL, cfg.RequestTimeout)
		if err != nil {
			return nil, fmt.Errorf("init backend %s: %w", b.ID, err)
		}
		// Apply circuit breaker and metrics window settings.
		backend.ApplyConfig(cfg.CircuitBreaker, cfg.MetricsWindow)
		lb.backends = append(lb.backends, backend)
	}

	lb.strategies = []Strategy{
		&LeastLatencyStrategy{},
		&LeastConnectionsStrategy{},
		&PredictiveStrategy{},
	}
	lb.selector = NewEpsilonGreedySelector(lb.strategies, cfg.Strategies)

	lb.ctx, lb.cancel = context.WithCancel(context.Background())

	// Prometheus metrics
	if cfg.Prometheus.Enabled {
		lb.promEnabled = true
		lb.reqCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lb_requests_total",
			Help: "Total number of requests handled by the load balancer",
		}, []string{"backend", "status_class"})
		lb.reqLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lb_request_latency_seconds",
			Help:    "Observed request latency to backends",
			Buckets: prometheus.DefBuckets,
		}, []string{"backend"})
		prometheus.MustRegister(lb.reqCounter, lb.reqLatency)
	}

	return lb, nil
}

// Start launches background goroutines like health checking.
func (lb *LoadBalancer) Start() {
	go lb.healthCheckLoop()
	if lb.cfg.MetricsExport.Path != "" {
		go lb.metricsExportLoop(lb.cfg.MetricsExport.Path, lb.cfg.MetricsExport.Interval)
	}
}

// Stop gracefully stops background goroutines.
func (lb *LoadBalancer) Stop() {
	lb.cancel()
}

func (lb *LoadBalancer) healthCheckLoop() {
	ticker := time.NewTicker(lb.healthInterval)
	defer ticker.Stop()

	for {
		select {
		case <-lb.ctx.Done():
			return
		case <-ticker.C:
			lb.runHealthChecks()
		}
	}
}

func (lb *LoadBalancer) runHealthChecks() {
	var wg sync.WaitGroup

	lb.mu.RLock()
	backends := append([]*Backend(nil), lb.backends...)
	lb.mu.RUnlock()

	for _, backend := range backends {
		wg.Add(1)
		go func(b *Backend) {
			defer wg.Done()
			// Build health check URL using configured path.
			u := *b.URL
			u.Path = lb.cfg.HealthCheckPath
			url := u.String()
			ctx, cancel := context.WithTimeout(lb.ctx, lb.cfg.RequestTimeout)
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				log.Printf("healthcheck new request %s: %v", url, err)
				b.MarkUnhealthy()
				return
			}
			resp, err := lb.client.Do(req)
			if err != nil {
				b.MarkUnhealthy()
				return
			}
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 400 {
				b.MarkHealthy()
			} else {
				b.MarkUnhealthy()
			}
		}(backend)
	}

	wg.Wait()
}

// ServeHTTP implements http.Handler.
func (lb *LoadBalancer) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	// Built-in metrics endpoint for quick introspection without a separate server.
	if req.URL.Path == "/_metrics" {
		lb.serveMetrics(rw, req)
		return
	}
	// Prometheus metrics endpoint if enabled.
	if lb.promEnabled && req.URL.Path == lb.cfg.Prometheus.Path {
		promhttp.Handler().ServeHTTP(rw, req)
		return
	}

	backend, strategy, err := lb.selectBackend()
	if err != nil {
		http.Error(rw, "no backend available", http.StatusServiceUnavailable)
		return
	}

	backend.incrementConnections()
	start := time.Now()
	recorder := newResponseRecorder(rw)

	backend.Proxy.ServeHTTP(recorder, req)

	latency := time.Since(start)
	success := recorder.Status() >= 200 && recorder.Status() < 400
	backend.RecordObservation(latency, success)

	// Compute reward with configurable weights. Use backend trend from snapshot.
	snap := backend.Snapshot()
	reward := computeRewardWeighted(latency, success, snap.LatencyTrend, lb.cfg.RewardWeights)
	lb.selector.Update(strategy.Name(), reward)

	if lb.promEnabled {
		lb.reqLatency.WithLabelValues(backend.ID).Observe(latency.Seconds())
		lb.reqCounter.WithLabelValues(backend.ID, statusClass(recorder.Status())).Inc()
	}

	backend.decrementConnections()

	recorder.Flush()
}

// serveMetrics renders a lightweight JSON of the current backend metrics and selector state.
func (lb *LoadBalancer) serveMetrics(rw http.ResponseWriter, _ *http.Request) {
	type backendMetrics struct {
		ID            string  `json:"id"`
		URL           string  `json:"url"`
		Healthy       bool    `json:"healthy"`
		ActiveConns   int64   `json:"active_connections"`
		LatencyEMA    float64 `json:"latency_ema"`
		LatencyTrend  float64 `json:"latency_trend"`
		SuccessEMA    float64 `json:"success_ema"`
		Requests      uint64  `json:"requests"`
		Successes     uint64  `json:"successes"`
		P95           float64 `json:"p95"`
		ErrorRate     float64 `json:"error_rate"`
		CircuitOpen   bool    `json:"circuit_open"`
		CircuitUntil  string  `json:"circuit_until"`
		CircuitFails  int     `json:"circuit_failures"`
	}

	lb.mu.RLock()
	defer lb.mu.RUnlock()

	var out []backendMetrics
	for _, b := range lb.backends {
		snap := b.Snapshot()
		out = append(out, backendMetrics{
			ID:           b.ID,
			URL:          b.URL.String(),
			Healthy:      b.Healthy(),
			ActiveConns:  b.ActiveConnections(),
			LatencyEMA:   snap.LatencyEMA,
			LatencyTrend: snap.LatencyTrend,
			SuccessEMA:   snap.SuccessEMA,
			Requests:     snap.Requests,
			Successes:    snap.Successes,
			P95:          snap.P95,
			ErrorRate:    snap.ErrorRate,
			CircuitOpen:  snap.CircuitOpen,
			CircuitUntil: snap.CircuitUntil.Format(time.RFC3339),
			CircuitFails: snap.CircuitFails,
		})
	}

	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(out)
}

func (lb *LoadBalancer) selectBackend() (*Backend, Strategy, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	var healthy []*Backend
	for _, backend := range lb.backends {
		if backend.Available() {
			healthy = append(healthy, backend)
		}
	}

	if len(healthy) == 0 {
		return nil, nil, errors.New("no healthy backends")
	}

	strategy, backend, err := lb.selector.Select(healthy)
	if err != nil {
		return nil, nil, err
	}

	return backend, strategy, nil
}

// computeRewardWeighted composes a reward using configured weights.
// - Lower latency increases reward (inverse relation).
// - Success adds a bonus; failure subtracts.
// - Positive latency trend (getting slower) reduces reward depending on weight.
func computeRewardWeighted(latency time.Duration, success bool, trend float64, w config.RewardWeights) float64 {
	lat := latency.Seconds()
	if lat <= 0 {
		lat = 0.001
	}
	base := (1.0 / lat)
	succ := -1.0
	if success {
		succ = 1.0
	}
	// Only penalize positive trend (worsening latency)
	penTrend := 0.0
	if trend > 0 {
		penTrend = trend
	}
	return w.Latency*base + w.Success*succ - w.Trend*penTrend
}

// metricsExportLoop periodically writes the same JSON as /_metrics to a file.
func (lb *LoadBalancer) metricsExportLoop(path string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-lb.ctx.Done():
			return
		case <-ticker.C:
			data := lb.collectMetricsJSON()
			_ = os.WriteFile(path, data, 0o644)
		}
	}
}

func (lb *LoadBalancer) collectMetricsJSON() []byte {
	type backendMetrics struct {
		ID            string  `json:"id"`
		URL           string  `json:"url"`
		Healthy       bool    `json:"healthy"`
		ActiveConns   int64   `json:"active_connections"`
		LatencyEMA    float64 `json:"latency_ema"`
		LatencyTrend  float64 `json:"latency_trend"`
		SuccessEMA    float64 `json:"success_ema"`
		Requests      uint64  `json:"requests"`
		Successes     uint64  `json:"successes"`
		P95           float64 `json:"p95"`
		ErrorRate     float64 `json:"error_rate"`
		CircuitOpen   bool    `json:"circuit_open"`
		CircuitUntil  string  `json:"circuit_until"`
		CircuitFails  int     `json:"circuit_failures"`
	}
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	var out []backendMetrics
	for _, b := range lb.backends {
		snap := b.Snapshot()
		out = append(out, backendMetrics{
			ID:            b.ID,
			URL:           b.URL.String(),
			Healthy:       b.Healthy(),
			ActiveConns:   b.ActiveConnections(),
			LatencyEMA:    snap.LatencyEMA,
			LatencyTrend:  snap.LatencyTrend,
			SuccessEMA:    snap.SuccessEMA,
			Requests:      snap.Requests,
			Successes:     snap.Successes,
			P95:           snap.P95,
			ErrorRate:     snap.ErrorRate,
			CircuitOpen:   snap.CircuitOpen,
			CircuitUntil:  snap.CircuitUntil.Format(time.RFC3339),
			CircuitFails:  snap.CircuitFails,
		})
	}
	data, _ := json.MarshalIndent(out, "", "  ")
	return data
}
