package auth

import "testing"

func TestLimitsRejectExpansionAndAllowTightening(t *testing.T) {
	limits := DefaultLimits()
	if err := limits.Validate(); err != nil {
		t.Fatal(err)
	}
	limits.TTL--
	limits.AuthorityResources--
	if err := limits.Validate(); err != nil {
		t.Fatalf("收紧预算应被允许: %v", err)
	}
	limits.TTL = MaxTTL + 1
	if err := limits.Validate(); err == nil {
		t.Fatal("TTL 超过 5 秒必须拒绝")
	}
	limits = DefaultLimits()
	limits.AuthorityResources++
	if err := limits.Validate(); err == nil {
		t.Fatal("资源预算超过硬上限必须拒绝")
	}
}
