package partition

import (
	"context"
	"errors"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type harnessTransport struct {
	mu       sync.Mutex
	messages []raftpb.Message
	links    map[[2]uint64]bool
}

func (h *harnessTransport) TrySend(_ storage.Identity, _ [16]byte, _ uint64, message raftpb.Message) bool {
	if !h.mu.TryLock() {
		return false
	}
	defer h.mu.Unlock()
	if len(h.messages) >= 4096 {
		return false
	}
	if enabled, known := h.links[[2]uint64{message.From, message.To}]; known && !enabled {
		return true
	}
	h.messages = append(h.messages, message)
	return true
}

type harness struct {
	nodes     map[uint64]*Runner
	transport *harnessTransport
	ctx       context.Context
	cancel    context.CancelFunc
}

func newHarness(t *testing.T, ids []uint64) *harness {
	return newHarnessWithHooks(t, ids, nil)
}

func newHarnessWithHooks(t *testing.T, ids []uint64, hooks map[uint64]storage.Hook) *harness {
	return openHarness(t, ids, hooks, func(_ *testing.T, options Options) (*Runner, error) { return Open(options) })
}

func newAuthorizedHarness(t *testing.T, ids []uint64, hooks map[uint64]storage.Hook) *harness {
	return openHarness(t, ids, hooks, openAuthorizedOwnerFixture)
}

func openHarness(t *testing.T, ids []uint64, hooks map[uint64]storage.Hook, open func(*testing.T, Options) (*Runner, error)) *harness {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	h := &harness{nodes: make(map[uint64]*Runner), transport: &harnessTransport{links: make(map[[2]uint64]bool)}, ctx: ctx, cancel: cancel}
	for _, id := range ids {
		r, err := open(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity(ids, id), ManualTicks: true, Transport: h.transport, Hook: hooks[id]})
		if err != nil {
			h.close(t)
			t.Fatal(err)
		}
		h.nodes[id] = r
	}
	return h
}
func (h *harness) pump(t *testing.T) {
	h.pumpAllowedFault(t, 0)
}

func (h *harness) pumpAllowedFault(t *testing.T, failed uint64) {
	t.Helper()
	for i := 0; i < 10000; i++ {
		h.transport.mu.Lock()
		if len(h.transport.messages) == 0 {
			h.transport.mu.Unlock()
			return
		}
		message := h.transport.messages[0]
		h.transport.messages = h.transport.messages[1:]
		h.transport.mu.Unlock()
		if target := h.nodes[message.To]; target != nil {
			if err := target.Step(h.ctx, message); err != nil {
				if message.To == failed && !target.Status().Enabled {
					continue
				}
				t.Fatalf("消息传输失败 %v: %v", message.Type, err)
			}
		}
	}
	t.Fatal("pump超过10000步")
}

func TestRF3ReplicaApplyFailureAndAuthoritativeCorruptionAreIsolated(t *testing.T) {
	for _, point := range []storage.Point{storage.BeforeBodyAppend, storage.BeforeDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			armed := false
			injected := errors.New("副本应用测试故障")
			h := newAuthorizedHarness(t, []uint64{1, 2, 3}, map[uint64]storage.Hook{3: func(p storage.Point) error {
				if armed && p == point {
					return injected
				}
				return nil
			}})
			defer func() {
				if h.cancel != nil {
					h.close(t)
				}
			}()
			leader := h.leader(t)
			if leader.identity.ReplicaID == 3 {
				t.Fatal("故障夹具选错Leader")
			}
			armed = true
			p, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			h.pumpAllowedFault(t, 3)
			out := <-p.Done
			if out.Err != nil || out.Result.Code != "APPLIED" {
				t.Fatalf("健康quorum未完成: %+v", out)
			}
			if status := h.nodes[3].Status(); status.Enabled || status.Fault != storage.FaultIO {
				t.Fatalf("故障副本未停用: %+v", status)
			}
			for _, id := range []uint64{1, 2} {
				h.setLink(id, 3, false)
				h.setLink(3, id, false)
			}
			second, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
			if err != nil {
				t.Fatal(err)
			}
			h.pump(t)
			if out := <-second.Done; out.Err != nil {
				t.Fatal(out.Err)
			}
			roots := map[uint64]string{1: h.nodes[1].options.DataDir, 2: h.nodes[2].options.DataDir, 3: h.nodes[3].options.DataDir}
			h.close(t)
			h.cancel = nil
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			for _, id := range []uint64{1, 2} {
				r, err := Open(Options{DataDir: roots[id], Identity: runnerIdentity([]uint64{1, 2, 3}, id), ManualTicks: true})
				if err != nil {
					t.Fatal(err)
				}
				body, readErr := r.ReadBody(ctx, out.Result.EntryID)
				if readErr != nil || string(body) != "abc" {
					t.Fatalf("真实WAL重开正文错误: %q %v", body, readErr)
				}
				if err = r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			files, err := filepath.Glob(filepath.Join(roots[3], "wal", "*.wal"))
			if err != nil || len(files) == 0 {
				t.Fatalf("缺少权威WAL: %v", err)
			}
			file, err := os.OpenFile(files[0], os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			value := []byte{0}
			if _, err = file.ReadAt(value, 24); err != nil {
				t.Fatal(err)
			}
			value[0] ^= 0x80
			if _, err = file.WriteAt(value, 24); err != nil {
				t.Fatal(err)
			}
			if err = file.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = file.Close(); err != nil {
				t.Fatal(err)
			}
			broken, err := Open(Options{DataDir: roots[3], Identity: runnerIdentity([]uint64{1, 2, 3}, 3), ManualTicks: true})
			if err == nil {
				_ = broken.Close(ctx)
				t.Fatal("权威损坏没有隔离")
			}
			check, err := os.Open(files[0])
			if err != nil {
				t.Fatal(err)
			}
			actual := []byte{0}
			_, readErr := check.ReadAt(actual, 24)
			closeErr := check.Close()
			if readErr != nil || closeErr != nil || actual[0] != value[0] {
				t.Fatal("损坏证据被修改", readErr, closeErr)
			}
			independentIdentity := runnerIdentity([]uint64{1}, 1)
			independentIdentity.Scope.PartitionUID, independentIdentity.Scope.OwnerGroupUID = "independent-p", "independent-g"
			independent, err := openAuthorizedOwnerFixture(t, Options{DataDir: t.TempDir(), Identity: independentIdentity, ManualTicks: true})
			if err != nil {
				t.Fatal(err)
			}
			if err = independent.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			independentCommand := runnerPublish()
			independentCommand.PartitionUID = independentIdentity.Scope.PartitionUID
			if _, err = proposeFixtureCommand(independent, ctx, independentCommand); err != nil {
				t.Fatal("独立Partition被影响", err)
			}
			if err = independent.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func (h *harness) leader(t *testing.T) *Runner {
	t.Helper()
	for _, r := range h.nodes {
		if r.Status().Ready {
			return r
		}
	}
	for _, id := range []uint64{1, 2, 3} {
		if r := h.nodes[id]; r != nil {
			if err := r.Campaign(h.ctx); err != nil {
				t.Fatal(err)
			}
			h.pump(t)
			for _, candidate := range h.nodes {
				if candidate.Status().Ready {
					return candidate
				}
			}
		}
	}
	t.Fatal("没有就绪leader")
	return nil
}
func (h *harness) setLink(from, to uint64, enabled bool) {
	h.transport.mu.Lock()
	defer h.transport.mu.Unlock()
	h.transport.links[[2]uint64{from, to}] = enabled
}
func (h *harness) close(t *testing.T) {
	t.Helper()
	for _, r := range h.nodes {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := r.Close(ctx)
		cancel()
		if err != nil {
			t.Error("harness关闭", err)
		}
	}
	h.cancel()
}
func TestRF3PublishNeedsQuorumAndSurvivesLeaderChange(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	before := leader.Status()
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	select {
	case result := <-proposal.Done:
		t.Fatalf("无quorum完成: %+v", result)
	default:
	}
	if leader.Status().Applied != before.Applied {
		t.Fatal("隔离leader仍应用")
	}
	for id := range h.nodes {
		h.setLink(leader.identity.ReplicaID, id, true)
		h.setLink(id, leader.identity.ReplicaID, true)
	}
	if err = leader.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	var result Outcome
	select {
	case result = <-proposal.Done:
	default:
		t.Fatal("恢复quorum未提交")
	}
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	for id, r := range h.nodes {
		if body, err := r.ReadBody(h.ctx, result.Result.EntryID); err != nil || string(body) != "abc" {
			t.Fatalf("副本%d未获正文: %q %v", id, body, err)
		}
	}
	commit := func(r *Runner, command queue.Command) queue.Result {
		t.Helper()
		p, err := proposeFixtureCommand(r, h.ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		select {
		case out := <-p.Done:
			if out.Err != nil || (out.Result.Code != queue.CodeApplied && out.Result.Code != queue.CodeAlreadyApplied) {
				t.Fatalf("管理准备提交失败: %+v", out)
			}
			return out.Result
		case <-h.ctx.Done():
			t.Fatal("管理准备提交超时")
			return queue.Result{}
		}
	}
	id := result.Result.EntryID
	base := queue.Command{QueueUID: "q", PartitionUID: "p", EntryID: id}
	claim := base
	claim.Kind, claim.Claim = queue.CmdClaim, &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{7}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}
	commit(leader, claim)
	nack := base
	nack.Kind, nack.NACK = queue.CmdPermanentNACK, &queue.NACKInput{TokenHash: queue.TokenHash{7}, ExpectedRevision: 1}
	commit(leader, nack)
	discard := base
	discard.Kind, discard.Admin = queue.CmdDiscard, &queue.AdminInput{ExpectedState: queue.StateDLQ}
	discard.Admin.Audit = queue.AuditContext{OwnerGroupUID: "g", ActionID: "切主保留审计", Principal: "测试主体", Operation: queue.CmdDiscard, Reason: "测试死信处理", Policy: queue.DefaultAuditPolicy(1), Target: queue.AdminTarget{QueueUID: "q", PartitionUID: "p", EntryID: id, ExpectedState: queue.StateDLQ}}
	first := commit(leader, discard)
	old := leader.identity.ReplicaID
	for id := range h.nodes {
		if id != old {
			h.setLink(old, id, false)
			h.setLink(id, old, false)
		}
	}
	var next *Runner
	for count := 0; count < 100 && next == nil; count++ {
		for _, id := range []uint64{1, 2, 3} {
			if id != old {
				if err = h.nodes[id].Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, r := range h.nodes {
			if id != old && r.Status().Ready {
				next = r
			}
		}
	}
	if next == nil {
		t.Fatal("多数派切主失败")
	}
	if body, err := next.ReadBody(h.ctx, result.Result.EntryID); err != nil || string(body) != "abc" {
		t.Fatalf("切主丢正文: %q %v", body, err)
	}
	if next.Status().Discarded != 1 || next.Status().Completed != 0 {
		t.Fatalf("六类计数错误: %+v", next.Status())
	}
	if err := next.Read(h.ctx, func(v queue.ReadView) error {
		receipt, status, err := queue.LookupAdminAction(v, "切主保留审计")
		if err != nil || status != queue.LookupFound || receipt.FirstResult != first {
			return errors.Join(err, errors.New("切主丢首次action结果"))
		}
		_, status, err = queue.LookupAudit(v, 1)
		if err != nil || status != queue.LookupFound {
			return errors.Join(err, errors.New("切主丢权威审计"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if historical := commit(next, discard); historical.AppliedPosition != first.AppliedPosition {
		t.Fatalf("切主重试未返回首次事实: %+v %+v", historical, first)
	}
}
