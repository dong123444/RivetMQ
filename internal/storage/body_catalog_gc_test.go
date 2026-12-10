package storage

import (
	"errors"
	"math"
	"testing"
)

func TestBodyCatalogGCRebuildAndFreeze(t *testing.T) {
	var zero BodyCatalog
	if err := zero.CompleteRebuild(); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if err := zero.BlockGC(); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	x := catalogRegister(t, c, 1)
	if _, err := c.BeginDelete(x); !errors.Is(err, ErrBodyCatalogGCBlocked) {
		t.Fatal(err)
	}
	h := catalogProtect(t, c, BodyPinBuild, x)
	if err := c.Freeze(h); err != nil {
		t.Fatal(err)
	}
	if err := c.CompleteRebuild(); !errors.Is(err, ErrBodyCatalogGCBlocked) {
		t.Fatal(err)
	}
	if _, err := c.BeginDelete(x); !errors.Is(err, ErrBodyCatalogGCBlocked) {
		t.Fatal(err)
	}
	if err := c.Release(h); !errors.Is(err, ErrBodyCatalogHeld) {
		t.Fatal(err)
	}
	fresh := catalogFixture(t, DefaultBodyCatalogLimits())
	catalogRegister(t, fresh, 1)
	if err := fresh.CompleteRebuild(); err != nil {
		t.Fatal(err)
	}
	if err := fresh.BlockGC(); err != nil {
		t.Fatal(err)
	}
	if err := fresh.CompleteRebuild(); !errors.Is(err, ErrBodyCatalogGCBlocked) {
		t.Fatal(err)
	}
}

func TestBodyCatalogGCReservations(t *testing.T) {
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	x := catalogRegister(t, c, 1)
	active := [16]byte{2}
	if err := c.RegisterActive(active); err != nil {
		t.Fatal(err)
	}
	if err := c.CompleteRebuild(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.BeginDelete(active); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	reader := catalogProtect(t, c, BodyPinReader, x)
	if _, err := c.BeginDelete(x); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if err := c.Release(reader); err != nil {
		t.Fatal(err)
	}
	ticket, err := c.BeginDelete(x)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyPinReader, [][16]byte{x}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if _, err := c.PinAllBuild(); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if err := c.RegisterSealed(catalogBody(1)); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal(err)
	}
	if _, err := c.BeginDelete(x); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if err := c.FinishDelete(ticket, BodyDeleteOutcome(99)); !errors.Is(err, ErrBodyCatalogArgument) {
		t.Fatal(err)
	}
	if err := c.FinishDelete(ticket, BodyDeleteSucceeded); err != nil {
		t.Fatal(err)
	}
	view, err := c.View(x)
	if err != nil || !view.Deleted || view.Deleting || view.DeleteOutcome != BodyDeleteSucceeded {
		t.Fatal(view, err)
	}
	if err := c.FinishDelete(ticket, BodyDeleteSucceeded); !errors.Is(err, ErrBodyCatalogHandle) {
		t.Fatal(err)
	}
	if err := c.RegisterActive(x); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal(err)
	}
	if err := c.RegisterSealed(catalogBody(1)); !errors.Is(err, ErrBodyCatalogConflict) {
		t.Fatal(err)
	}
	if _, err := c.Protect(BodyPinReader, [][16]byte{x}); !errors.Is(err, ErrBodyCatalogUnavailable) {
		t.Fatal(err)
	}
	if c.Stats().SegmentRecords != 2 || c.Stats().Deleted != 1 {
		t.Fatal("tombstone丢失")
	}
	t.Run("删除预约序号耗尽不留下deleting", func(t *testing.T) {
		c := catalogFixture(t, DefaultBodyCatalogLimits())
		x := catalogRegister(t, c, 1)
		if err := c.CompleteRebuild(); err != nil {
			t.Fatal(err)
		}
		c.next = math.MaxUint64
		before := c.Stats()
		viewBefore, err := c.View(x)
		if err != nil {
			t.Fatal(err)
		}
		ticket, err := c.BeginDelete(x)
		if !errors.Is(err, ErrBodyCatalogLimit) || ticket != (BodyDeleteTicket{}) {
			t.Fatal(ticket, err)
		}
		viewAfter, err := c.View(x)
		if err != nil || viewAfter != viewBefore || c.Stats() != before {
			t.Fatal("序号耗尽改变删除状态", viewAfter, err)
		}
	})
	t.Run("成功删除的tombstone仍占段预算", func(t *testing.T) {
		c := catalogFixture(t, BodyCatalogLimits{1, 1, 1, 1})
		x := catalogRegister(t, c, 1)
		if err := c.CompleteRebuild(); err != nil {
			t.Fatal(err)
		}
		ticket, err := c.BeginDelete(x)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.FinishDelete(ticket, BodyDeleteSucceeded); err != nil {
			t.Fatal(err)
		}
		before := c.Stats()
		if err := c.RegisterSealed(catalogBody(2)); !errors.Is(err, ErrBodyCatalogLimit) {
			t.Fatal("tombstone未计入段预算", err)
		}
		if c.Stats() != before || before.SegmentRecords != 1 || before.Deleted != 1 {
			t.Fatal("拒绝新增后tombstone或计数改变")
		}
	})
}

func TestBodyCatalogGCFailureAndTickets(t *testing.T) {
	for _, outcome := range []BodyDeleteOutcome{BodyDeleteFailed, BodyDeleteUnknown} {
		c := catalogFixture(t, DefaultBodyCatalogLimits())
		x := catalogRegister(t, c, 1)
		if err := c.CompleteRebuild(); err != nil {
			t.Fatal(err)
		}
		ticket, err := c.BeginDelete(x)
		if err != nil {
			t.Fatal(err)
		}
		other := catalogFixture(t, DefaultBodyCatalogLimits())
		if err := other.FinishDelete(ticket, outcome); !errors.Is(err, ErrBodyCatalogHandle) {
			t.Fatal(err)
		}
		if err := c.FinishDelete(BodyDeleteTicket{}, outcome); !errors.Is(err, ErrBodyCatalogHandle) {
			t.Fatal(err)
		}
		if err := c.FinishDelete(ticket, outcome); err != nil {
			t.Fatal(err)
		}
		view, err := c.View(x)
		if err != nil || !view.Deleting || view.Deleted || view.DeleteOutcome != outcome || !c.Stats().Blocked {
			t.Fatal(view, err)
		}
		if err := c.CompleteRebuild(); !errors.Is(err, ErrBodyCatalogGCBlocked) {
			t.Fatal(err)
		}
		if _, err := c.BeginDelete(x); !errors.Is(err, ErrBodyCatalogGCBlocked) {
			t.Fatal(err)
		}
		if err := c.FinishDelete(ticket, BodyDeleteSucceeded); !errors.Is(err, ErrBodyCatalogHandle) {
			t.Fatal(err)
		}
		if err := c.RegisterActive(x); !errors.Is(err, ErrBodyCatalogConflict) {
			t.Fatal(err)
		}
		if _, err := c.Protect(BodyPinReader, [][16]byte{x}); !errors.Is(err, ErrBodyCatalogUnavailable) {
			t.Fatal(err)
		}
	}

	// 已取得的预约即使随后阻止GC，仍可报告实际成功结果。
	c := catalogFixture(t, DefaultBodyCatalogLimits())
	x := catalogRegister(t, c, 1)
	if err := c.CompleteRebuild(); err != nil {
		t.Fatal(err)
	}
	ticket, err := c.BeginDelete(x)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.BlockGC(); err != nil {
		t.Fatal(err)
	}
	if err := c.FinishDelete(ticket, BodyDeleteSucceeded); err != nil {
		t.Fatal(err)
	}
	view, err := c.View(x)
	if err != nil || !view.Deleted || view.Deleting || view.DeleteOutcome != BodyDeleteSucceeded || !c.Stats().Blocked {
		t.Fatal(view, err)
	}
}
func TestBodyCatalogGCPinRace(t *testing.T) {
	for i := 0; i < 64; i++ {
		c := catalogFixture(t, DefaultBodyCatalogLimits())
		x := catalogRegister(t, c, 1)
		if err := c.CompleteRebuild(); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		type acquired struct {
			h   BodyProtection
			err error
		}
		type reserved struct {
			ticket BodyDeleteTicket
			err    error
		}
		pins := make(chan acquired, 1)
		deletes := make(chan reserved, 1)
		go func() { <-start; h, err := c.Protect(BodyPinReader, [][16]byte{x}); pins <- acquired{h, err} }()
		go func() { <-start; ticket, err := c.BeginDelete(x); deletes <- reserved{ticket, err} }()
		close(start)
		pin := <-pins
		deletion := <-deletes
		switch {
		case pin.err == nil:
			if !errors.Is(deletion.err, ErrBodyCatalogUnavailable) || catalogRefs(t, c, x) != 1 {
				t.Fatal("pin和删除同时取得资格")
			}
			if err := c.Release(pin.h); err != nil {
				t.Fatal(err)
			}
		case deletion.err == nil:
			if !errors.Is(pin.err, ErrBodyCatalogUnavailable) {
				t.Fatal("删除后新引用进入")
			}
			if err := c.FinishDelete(deletion.ticket, BodyDeleteSucceeded); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("没有任何线性化赢家: pin=%v delete=%v", pin.err, deletion.err)
		}
	}
}
