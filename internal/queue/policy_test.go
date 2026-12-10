package queue

import (
	"testing"
	"time"
)

func TestDefaultTaskPolicyCompleteSnapshot(t *testing.T) {
	want := TaskPolicySnapshot{
		PolicyVersion: 1, MaxDeliveryAttempts: 11, LeaseDuration: 30 * time.Second,
		RetryAlgorithm: "exponential_equal_jitter_v1", RetryBaseDelay: time.Second,
		RetryMultiplier: 2, RetryMaxDelay: 5 * time.Minute,
		TerminalResultRetention: 10 * time.Minute, RedriveCooldown: 5 * time.Minute,
		MaxMessageBytes: 256 * 1024,
	}
	got := DefaultTaskPolicy(1)
	if got != want {
		t.Fatalf("default policy = %+v, want %+v", got, want)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("default policy must validate: %v", err)
	}
	if got := DefaultTaskPolicy(42).PolicyVersion; got != 42 {
		t.Fatalf("requested frozen version = %d, want 42", got)
	}
}

func TestTaskPolicyValidateInclusiveBoundaries(t *testing.T) {
	base := DefaultTaskPolicy(1)
	cases := []struct {
		name string
		edit func(*TaskPolicySnapshot)
	}{
		{"minimum lease", func(p *TaskPolicySnapshot) { p.LeaseDuration = 5 * time.Second }},
		{"maximum lease", func(p *TaskPolicySnapshot) { p.LeaseDuration = time.Hour }},
		{"zero retry cooldown", func(p *TaskPolicySnapshot) { p.RedriveCooldown = 0 }},
		{"maximum retry cooldown", func(p *TaskPolicySnapshot) { p.RedriveCooldown = 24 * time.Hour }},
		{"minimum attempts", func(p *TaskPolicySnapshot) { p.MaxDeliveryAttempts = 1 }},
		{"equal retry bounds", func(p *TaskPolicySnapshot) { p.RetryMaxDelay = p.RetryBaseDelay }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := base
			tc.edit(&policy)
			if err := policy.Validate(); err != nil {
				t.Fatalf("boundary policy %+v rejected: %v", policy, err)
			}
		})
	}
}

func TestTaskPolicyValidateRejectsInvalidValues(t *testing.T) {
	base := DefaultTaskPolicy(1)
	cases := []struct {
		name string
		edit func(*TaskPolicySnapshot)
	}{
		{"version", func(p *TaskPolicySnapshot) { p.PolicyVersion = 0 }},
		{"attempt count", func(p *TaskPolicySnapshot) { p.MaxDeliveryAttempts = 0 }},
		{"lease below minimum", func(p *TaskPolicySnapshot) { p.LeaseDuration = 5*time.Second - 1 }},
		{"lease above maximum", func(p *TaskPolicySnapshot) { p.LeaseDuration = time.Hour + 1 }},
		{"unknown algorithm", func(p *TaskPolicySnapshot) { p.RetryAlgorithm = "other" }},
		{"multiplier", func(p *TaskPolicySnapshot) { p.RetryMultiplier = 0 }},
		{"nonpositive base", func(p *TaskPolicySnapshot) { p.RetryBaseDelay = 0 }},
		{"nonpositive max", func(p *TaskPolicySnapshot) { p.RetryMaxDelay = 0 }},
		{"max less than base", func(p *TaskPolicySnapshot) { p.RetryMaxDelay = p.RetryBaseDelay - 1 }},
		{"retention", func(p *TaskPolicySnapshot) { p.TerminalResultRetention = 0 }},
		{"negative cooldown", func(p *TaskPolicySnapshot) { p.RedriveCooldown = -1 }},
		{"cooldown over maximum", func(p *TaskPolicySnapshot) { p.RedriveCooldown = 24*time.Hour + 1 }},
		{"message size", func(p *TaskPolicySnapshot) { p.MaxMessageBytes = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := base
			tc.edit(&policy)
			if err := policy.Validate(); err == nil {
				t.Fatalf("invalid policy %+v accepted", policy)
			}
		})
	}
}
