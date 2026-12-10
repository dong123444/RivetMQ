package publicapi

import "testing"

func TestNewRejectsUnboundedListenerBudgets(t *testing.T) {
	options, _ := testOptions(t, &testBackend{}, testLimits())
	options.Client.Limits.MaxHandlers = -1
	if _, err := New(options); err == nil {
		t.Fatal("New accepted a negative public handler limit")
	}
}
