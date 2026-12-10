package partition

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestManagedProposeAcceptsCreationGateOption(t *testing.T) {
	options := reflect.TypeOf(Options{})
	field, ok := options.FieldByName("CreationGate")
	if !ok {
		t.Fatal("partition.Options缺少CreationGate；实际Propose当前无法在RawNode.Propose前原子执行managed创建门禁")
	}
	if field.Type.Kind() != reflect.Interface {
		t.Fatalf("CreationGate必须是接口类型，实际=%v", field.Type)
	}
}

type testCreationGate struct {
	entered chan struct{}
	release chan struct{}
	reject  error
	checks  atomic.Int32
	appends atomic.Int32
}

func (g *testCreationGate) Admit(_ CreationAdmission, appendProposal func() error) error {
	g.checks.Add(1)
	if g.entered != nil {
		select {
		case <-g.entered:
		default:
			close(g.entered)
		}
	}
	if g.release != nil {
		<-g.release
	}
	if g.reject != nil {
		return g.reject
	}
	g.appends.Add(1)
	return appendProposal()
}

func TestManagedProposeRunsCreationGateAtActualRawNodeAppendPoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rejected := errors.New("creation proof已过期")
	gate := &testCreationGate{entered: make(chan struct{}), release: make(chan struct{}), reject: rejected}
	r, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, CreationGate: gate})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(ctx) }()
	if err = r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	before := r.node.Status()
	beforeLast, _ := r.memory.LastIndex()
	answer := make(chan error, 1)
	go func() { _, proposeErr := proposeFixtureCommand(r, ctx, runnerPublish()); answer <- proposeErr }()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("实际Propose没有到达CreationGate")
	}
	if after := r.node.Status(); func() bool { idx, _ := r.memory.LastIndex(); return idx != beforeLast || after.Commit != before.Commit }() {
		t.Fatalf("Gate等待期间RawNode已接纳proposal: before=%+v after=%+v", before, after)
	}
	close(gate.release)
	if err = <-answer; !errors.Is(err, rejected) {
		t.Fatalf("过期proof未在append前拒绝: %v", err)
	}
	last, _ := r.memory.LastIndex()
	if gate.checks.Load() != 1 || gate.appends.Load() != 0 || last != beforeLast {
		t.Fatalf("拒绝时RawNode.Propose仍被调用或门禁次数错误: checks=%d appends=%d status=%+v", gate.checks.Load(), gate.appends.Load(), r.node.Status())
	}
	gate.reject = nil
	gate.entered, gate.release = nil, nil
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-proposal.Done:
		if out.Err != nil || out.Result.Code != queue.CodeApplied {
			t.Fatalf("允许的proposal未提交: %+v", out)
		}
	case <-ctx.Done():
		t.Fatal("允许的proposal未完成")
	}
	if gate.checks.Load() != 2 || gate.appends.Load() != 1 {
		t.Fatalf("同步gate/append调用次数不精确一次: checks=%d appends=%d", gate.checks.Load(), gate.appends.Load())
	}
}
