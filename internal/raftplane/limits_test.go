package raftplane

import "testing"

func TestLimitsCannotExceedFixedBudgets(t *testing.T) {
	limits := DefaultLimits()
	if _, err := normalizeLimits(limits); err != nil {
		t.Fatal(err)
	}
	limits.MaxConnections++
	if _, err := normalizeLimits(limits); err == nil {
		t.Fatal("connection hard cap was raised")
	}
}

func TestConnectionBudgetHardCapAndSharedOccupancy(t *testing.T) {
	if _, err := NewConnectionBudget(129); err == nil {
		t.Fatal("connection cap above 128 accepted")
	}
	b, err := NewConnectionBudget(1)
	if err != nil {
		t.Fatal(err)
	}
	if !b.tryAcquire() {
		t.Fatal("first connection not reserved")
	}
	if b.tryAcquire() {
		t.Fatal("shared slot exceeded")
	}
	b.release()
	if !b.tryAcquire() {
		t.Fatal("slot not released after close")
	}
	b.release()
}
