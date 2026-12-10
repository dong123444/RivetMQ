package node

import (
	"context"
	"testing"
)

func TestEnforcementWorkerRequiresMetaOwner(t *testing.T) {
	if err := (&Runtime{}).reconcileSecurityEnforcements(context.Background()); err == nil {
		t.Fatal("缺少Meta owner时不应确认enforcement")
	}
}
