package client

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// Endpoint 描述一个公开 Client/Admin 发现入口。
type Endpoint struct {
	Admin  string `json:"admin"`
	Client string `json:"client"`
}

// Config 保存 SDK 连接与并发预算。APIKey 不参与格式化输出。
type Config struct {
	Seeds            []Endpoint
	ClusterUID       string
	APIKey           string
	TLS              *tls.Config
	MaxInflight      int
	ClaimSlots       int
	ExecutionSlots   int
	RPCTimeout       time.Duration
	DiscoveryTimeout time.Duration
	ResolveTimeout   time.Duration
	Tracer           trace.Tracer
}

func (c Config) String() string   { return "client.Config{<redacted>}" }
func (c Config) GoString() string { return c.String() }
func (c Config) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Seeds            []Endpoint    `json:"seeds"`
		ClusterUID       string        `json:"cluster_uid"`
		MaxInflight      int           `json:"max_inflight"`
		ClaimSlots       int           `json:"claim_slots"`
		ExecutionSlots   int           `json:"execution_slots"`
		RPCTimeout       time.Duration `json:"rpc_timeout"`
		DiscoveryTimeout time.Duration `json:"discovery_timeout"`
		ResolveTimeout   time.Duration `json:"resolve_timeout"`
	}{c.Seeds, c.ClusterUID, c.MaxInflight, c.ClaimSlots, c.ExecutionSlots, c.RPCTimeout, c.DiscoveryTimeout, c.ResolveTimeout})
}

func (c Config) validate() error {
	if strings.TrimSpace(c.ClusterUID) == "" || len(c.ClusterUID) > 256 || strings.TrimSpace(c.APIKey) == "" || len(c.APIKey) > 8192 || len(c.Seeds) == 0 || c.TLS == nil || c.TLS.InsecureSkipVerify {
		return errors.New("invalid client configuration")
	}
	if len(c.Seeds) > 64 || c.MaxInflight > 64 || c.ClaimSlots > 64 || c.ExecutionSlots > 256 || c.TLS.MaxVersion != 0 && c.TLS.MaxVersion < tls.VersionTLS13 || c.RPCTimeout > 2*time.Minute || c.DiscoveryTimeout > time.Minute || c.ResolveTimeout > 5*time.Minute {
		return errors.New("client limits exceed supported bound")
	}
	for _, seed := range c.Seeds {
		if seed.Admin == "" || seed.Client == "" || len(seed.Admin) > 2048 || len(seed.Client) > 2048 {
			return errors.New("invalid discovery endpoint")
		}
		if _, err := normalizeEndpoint(seed.Admin); err != nil {
			return errors.New("invalid discovery endpoint")
		}
		if _, err := normalizeEndpoint(seed.Client); err != nil {
			return errors.New("invalid discovery endpoint")
		}
	}
	if c.MaxInflight < 1 || c.ClaimSlots < 1 || c.ExecutionSlots < 1 || c.RPCTimeout <= 0 || c.DiscoveryTimeout <= 0 || c.ResolveTimeout <= 0 {
		return errors.New("invalid client budget")
	}
	return nil
}
