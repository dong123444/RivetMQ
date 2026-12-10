package client

import (
	"crypto/tls"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func testConfig() Config {
	return Config{Seeds: []Endpoint{{Admin: "127.0.0.1:1", Client: "127.0.0.1:2"}}, ClusterUID: "cluster-a", APIKey: "secret-api-key", TLS: &tls.Config{MinVersion: tls.VersionTLS13}, MaxInflight: 4, ClaimSlots: 2, ExecutionSlots: 2, RPCTimeout: time.Second, DiscoveryTimeout: time.Second, ResolveTimeout: time.Second, Tracer: trace.NewNoopTracerProvider().Tracer("test")}
}

func TestConfigFormattingAndJSONNeverExposeAPIKey(t *testing.T) {
	cfg := testConfig()
	for _, got := range []string{cfg.String(), cfg.GoString()} {
		if strings.Contains(got, cfg.APIKey) {
			t.Fatalf("API key leaked: %s", got)
		}
	}
	wire, err := cfg.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), cfg.APIKey) {
		t.Fatalf("API key leaked from JSON: %s", wire)
	}
}

func TestNewDoesNotDiscoverBeforeFirstUse(t *testing.T) {
	cfg := testConfig()
	cfg.Tracer = nil
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if c.config.Tracer == nil {
		t.Fatal("nil tracer must use the standard OpenTelemetry noop/default provider")
	}
	if _, ok := c.cache.Load(); ok {
		t.Fatal("New must not perform or synthesize discovery")
	}
}

func TestNewRejectsRPCTimeoutAboveTransportHardLimitLocally(t *testing.T) {
	cfg := testConfig()
	cfg.RPCTimeout = 2*time.Minute + time.Nanosecond
	if _, err := New(cfg); err == nil {
		t.Fatal("New must reject a timeout beyond rpcclient's two-minute limit")
	}
}
