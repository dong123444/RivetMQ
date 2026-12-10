package client

import (
	"context"
	"testing"
)

func TestNewInvalidConfigIsLocalNotSent(t *testing.T) {
	cfg := Config{}
	_, err := New(cfg)
	if err == nil {
		t.Fatal("invalid config must be rejected locally")
	}
}

func TestClientCloseHonorsCanceledContext(t *testing.T) {
	c := &Client{config: testConfig()}
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.closed = false
	c.mu.Unlock()
	cancel()
	if err := c.Close(ctx); err == nil {
		t.Fatal("Close must report the expired caller deadline")
	}
}
