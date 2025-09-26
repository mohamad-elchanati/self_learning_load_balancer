package config

import (
	"os"
	"testing"
	"time"
)

func TestLoadConfigAndDefaults(t *testing.T) {
	content := []byte(`listen_address: ":8080"
health_check_interval: 0s
request_timeout: 0s
strategies:
  epsilon: 0
  min_epsilon: 0
  decay: 0
backends:
  - id: a
    url: http://localhost:9001
`)
	fn := writeTemp(t, content)

	cfg, err := Load(fn)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.HealthCheckInterval != 10*time.Second {
		t.Fatalf("expected default health interval 10s, got %s", cfg.HealthCheckInterval)
	}
	if cfg.RequestTimeout != 5*time.Second {
		t.Fatalf("expected default request timeout 5s, got %s", cfg.RequestTimeout)
	}
	if cfg.Strategies.Epsilon <= 0 {
		t.Fatalf("expected epsilon default > 0")
	}
	if cfg.Strategies.MinEpsilon <= 0 {
		t.Fatalf("expected min_epsilon default > 0")
	}
	if cfg.Strategies.Decay <= 0 || cfg.Strategies.Decay >= 1 {
		t.Fatalf("expected decay default in (0,1)")
	}
}

func TestValidateErrors(t *testing.T) {
	content := []byte(`listen_address: ""
backends: []
`)
	fn := writeTemp(t, content)
	if _, err := Load(fn); err == nil {
		t.Fatalf("expected error for invalid config")
	}
}

func writeTemp(t *testing.T, data []byte) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "cfg-*.yaml")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		t.Fatalf("write: %v", err)
	}
	f.Close()
	return f.Name()
}
