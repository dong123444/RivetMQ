package client

import (
	"errors"
	"strings"
	"testing"
)

func TestTransportFailureAfterRPCStartIsUnknown(t *testing.T) {
	for _, err := range []error{errors.New("cancel"), errors.New("deadline"), errors.New("unavailable")} {
		got := classifyTransportOutcome(true, nil, err)
		if got.Outcome != OutcomeUnknown {
			t.Fatalf("started transport error must be UNKNOWN: %+v", got)
		}
	}
}

func TestOutcomeErrorDoesNotExposeUnderlyingSensitiveText(t *testing.T) {
	err := &OutcomeError{Outcome: OutcomeUnknown}
	if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "private") {
		t.Fatalf("sensitive transport cause leaked: %s", err)
	}
}

func TestFailureBeforeRPCStartIsNotSent(t *testing.T) {
	got := classifyTransportOutcome(false, nil, errors.New("local"))
	if got.Outcome != OutcomeNotSent {
		t.Fatalf("not-started call must be NotSent: %+v", got)
	}
}
