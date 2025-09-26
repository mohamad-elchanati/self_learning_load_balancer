package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the runtime configuration for the self-learning load balancer.
type Config struct {
	ListenAddress       string         `yaml:"listen_address"`
	HealthCheckInterval time.Duration  `yaml:"health_check_interval"`
	HealthCheckPath     string         `yaml:"health_check_path"`
	RequestTimeout      time.Duration  `yaml:"request_timeout"`
	Strategies          StrategyConfig `yaml:"strategies"`
	CircuitBreaker      CircuitBreakerConfig `yaml:"circuit_breaker"`
	MetricsWindow       int            `yaml:"metrics_window"`
	RewardWeights       RewardWeights  `yaml:"reward_weights"`
	Prometheus          PrometheusConfig `yaml:"prometheus"`
	MetricsExport       MetricsExportConfig `yaml:"metrics_export"`
	Backends            []Backend      `yaml:"backends"`
}

// StrategyConfig tunes the adaptive strategy selector (an epsilon-greedy policy).
type StrategyConfig struct {
	Epsilon    float64 `yaml:"epsilon"`
	MinEpsilon float64 `yaml:"min_epsilon"`
	Decay      float64 `yaml:"decay"`
}

// CircuitBreakerConfig controls per-backend circuit breaker behavior.
type CircuitBreakerConfig struct {
	FailureThreshold int           `yaml:"failure_threshold"`
	Cooldown         time.Duration `yaml:"cooldown"`
}

// RewardWeights controls the relative influence of latency, success, and trend.
type RewardWeights struct {
	Latency float64 `yaml:"latency"`
	Success float64 `yaml:"success"`
	Trend   float64 `yaml:"trend"`
}

// PrometheusConfig toggles Prometheus metrics exposition.
type PrometheusConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

// MetricsExportConfig optionally writes periodic metrics snapshots to a JSON file.
type MetricsExportConfig struct {
	Path     string        `yaml:"path"`
	Interval time.Duration `yaml:"interval"`
}

// Backend describes an upstream that can receive proxied requests.
type Backend struct {
	ID  string `yaml:"id"`
	URL string `yaml:"url"`
}

// Load reads and parses the YAML configuration provided at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func (c *Config) validate() error {
	if c.ListenAddress == "" {
		return fmt.Errorf("listen_address must be provided")
	}
	if len(c.Backends) == 0 {
		return fmt.Errorf("at least one backend must be configured")
	}
	for i, b := range c.Backends {
		if b.ID == "" {
			return fmt.Errorf("backend[%d] missing id", i)
		}
		if b.URL == "" {
			return fmt.Errorf("backend[%d] missing url", i)
		}
	}

	if c.HealthCheckInterval <= 0 {
		c.HealthCheckInterval = 10 * time.Second
	}
	if c.HealthCheckPath == "" {
		c.HealthCheckPath = "/"
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 5 * time.Second
	}

	if c.Strategies.Epsilon <= 0 {
		c.Strategies.Epsilon = 0.2
	}
	if c.Strategies.MinEpsilon <= 0 {
		c.Strategies.MinEpsilon = 0.05
	}
	if c.Strategies.Decay <= 0 || c.Strategies.Decay >= 1 {
		c.Strategies.Decay = 0.995
	}

	if c.CircuitBreaker.FailureThreshold <= 0 {
		c.CircuitBreaker.FailureThreshold = 5
	}
	if c.CircuitBreaker.Cooldown <= 0 {
		c.CircuitBreaker.Cooldown = 30 * time.Second
	}

	if c.MetricsWindow <= 0 {
		c.MetricsWindow = 200
	}

	// Reward weights defaults roughly keep previous behavior.
	if c.RewardWeights.Latency == 0 && c.RewardWeights.Success == 0 && c.RewardWeights.Trend == 0 {
		c.RewardWeights.Latency = 1.0
		c.RewardWeights.Success = 0.5
		c.RewardWeights.Trend = 0.0
	}

	if c.Prometheus.Path == "" {
		c.Prometheus.Path = "/metrics"
	}

	return nil
}
