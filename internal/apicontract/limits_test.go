package apicontract

import (
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func TestLimitsAreFixed(t *testing.T) {
	if MaxBatchMessages != 32 || MaxClaimResponseBytes != 4<<20 || DefaultMaxMessageBytes != 256<<10 || MaxInternalCommandBytes != 1<<20 {
		t.Fatal("固定预算常量发生变化")
	}
}

func TestClaimResponseBudgetRejectsInvalidMaximum(t *testing.T) {
	for _, limit := range []uint32{0, MaxClaimResponseBytes + 1} {
		if err := ValidateClaimResponseBudget(&apiv1.ClaimResponse{}, limit); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("limit=%d: %v", limit, err)
		}
	}
}
