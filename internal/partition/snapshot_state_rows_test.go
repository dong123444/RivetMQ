package partition

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotStateRowsCheck(t *testing.T, rows storage.StateSnapshotRows) {
	t.Helper()
	names := []string{storage.BucketMeta, storage.BucketTasks, storage.BucketReady, storage.BucketLeased,
		storage.BucketRetry, storage.BucketMessage, storage.BucketRenew, storage.BucketCompletion,
		storage.BucketDisposition, storage.BucketTerminal, storage.BucketAudit, storage.BucketAdminActions,
		storage.BucketActionSequence, storage.BucketBodyRefs, storage.BucketServiceFences, storage.BucketServiceCapabilities}
	if len(rows.Buckets) != len(names) {
		t.Fatal("完整镜像缺少bucket", len(rows.Buckets))
	}
	if uint64(len(snapshotStateRowsBucket(t, rows, storage.BucketServiceFences))) != rows.Info.Meta.ServiceFences.Count {
		t.Fatal("围栏行数与固定镜像元数据计数不一致")
	}
	if uint64(len(snapshotStateRowsBucket(t, rows, storage.BucketServiceCapabilities))) != rows.Info.Meta.ServiceCapabilities.Count {
		t.Fatal("服务授权行数与固定镜像元数据计数不一致")
	}
	var count, size uint64
	for i, bucket := range rows.Buckets {
		if bucket.Name != names[i] {
			t.Fatal("bucket顺序不一致", i, bucket.Name)
		}
		for j, row := range bucket.Rows {
			if len(row.Key) == 0 || row.Value == nil {
				t.Fatal("镜像包含非法行", bucket.Name, j)
			}
			if j > 0 && bytes.Compare(bucket.Rows[j-1].Key, row.Key) >= 0 {
				t.Fatal("行不是严格key顺序", bucket.Name, j)
			}
			count++
			size += uint64(len(row.Key) + len(row.Value))
		}
	}
	if count != rows.RowCount || size != rows.LogicalBytes || count < 3 {
		t.Fatal("镜像统计不一致", count, rows.RowCount, size, rows.LogicalBytes)
	}
}

func snapshotStateRowsBucket(t *testing.T, rows storage.StateSnapshotRows, name string) []storage.StateSnapshotKV {
	t.Helper()
	for _, bucket := range rows.Buckets {
		if bucket.Name == name {
			return bucket.Rows
		}
	}
	t.Fatal("镜像缺少指定bucket", name)
	return nil
}

func snapshotStateRowsZero(rows storage.StateSnapshotRows) bool {
	return reflect.DeepEqual(rows, storage.StateSnapshotRows{})
}

func TestSnapshotStateRowsRF1(t *testing.T) {
	r, ctx := snapshotRunner(t, snapshotBarrierOps{})
	// 在固定事务之前预留真实空闲页，避免后续Apply的remap等待掩盖视图断言。
	snapshotReservePages(t, r, ctx)
	if err := r.Read(ctx, func(queue.ReadView) error {
		return r.runtime.run(r.runtime.epoch(), func() error {
			return r.node.ProposeConfChange(raftpb.ConfChangeV2{Changes: []raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode, NodeID: 2}}})
		})
	}); err != nil {
		t.Fatal(err)
	}
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil || b == nil {
		t.Fatal("真实RF1未捕获构建", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	info, err := b.Info()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal("没有完整逻辑镜像", err)
	}
	snapshotStateRowsCheck(t, rows)
	status := r.Status()
	term, termErr := r.memory.Term(rows.Info.Meta.AppliedIndex)
	if !reflect.DeepEqual(rows.Info, info.State) || info.RunID != status.RunID || info.Epoch != status.Epoch ||
		termErr != nil || rows.Info.Meta.AppliedTerm != term || rows.Info.Scope != r.identity.Scope ||
		rows.Info.Meta.AppliedIndex > status.Applied || len(rows.Info.Meta.ConfState.Voters) != 1 || rows.Info.Meta.ConfState.Voters[0] != 1 ||
		len(rows.Info.Meta.ConfState.Learners) != 1 || rows.Info.Meta.ConfState.Learners[0] != 2 {
		t.Fatal("镜像不是实际捕获的S/配置")
	}
	if len(rows.BodyRefs) != 1 || len(snapshotStateRowsBucket(t, rows, storage.BucketTasks)) != 1 ||
		len(snapshotStateRowsBucket(t, rows, storage.BucketReady)) != 1 || len(snapshotStateRowsBucket(t, rows, storage.BucketMessage)) != 1 {
		t.Fatal("真实任务及索引未完整导出")
	}
	for _, name := range []string{storage.BucketLeased, storage.BucketRetry, storage.BucketRenew, storage.BucketCompletion,
		storage.BucketDisposition, storage.BucketTerminal, storage.BucketAudit, storage.BucketAdminActions, storage.BucketActionSequence} {
		if len(snapshotStateRowsBucket(t, rows, name)) != 0 {
			t.Fatal("真实空bucket被改写", name)
		}
	}
	refs, err := b.BodyRefs()
	if err != nil || !reflect.DeepEqual(rows.BodyRefs, refs) {
		t.Fatal("完整镜像引用与固定BodyRefs不一致", err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	fixed, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(fixed, rows) {
		t.Fatal("后续Apply改变固定镜像", err)
	}
	rows.Info.Meta.ConfState.Voters[0] = 999
	rows.Info.Meta.ConfState.Learners[0] = 999
	rows.Buckets[0].Rows[0].Key[0] ^= 1
	rows.Buckets[0].Rows[0].Value[0] ^= 1
	rows.BodyRefs[0].SegmentID[0] ^= 1
	again, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(again, fixed) {
		t.Fatal("镜像与源事务存在别名", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	closed, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if !errors.Is(err, ErrSnapshotBuildState) || !snapshotStateRowsZero(closed) {
		t.Fatal("已关闭构建仍交付镜像", err)
	}
}

func TestSnapshotStateRowsRF3(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	defer h.close(t)
	leader := h.leader(t)
	proposal, err := proposeFixtureCommand(leader, h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	outcome := snapshotRecv(t, proposal.Done)
	if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
		t.Fatal("RF3未完成实际Publish", outcome.Err, outcome.Result.Code)
	}
	var common []storage.StateSnapshotBucket
	for _, r := range h.nodes {
		b, err := r.BeginSnapshotBuild(h.ctx, storage.DefaultStateSnapshotReadLimits())
		if err != nil || b == nil {
			t.Fatal("副本不能捕获本地S", r.identity.ReplicaID, err)
		}
		defer func(build *SnapshotBuild) {
			if err := build.Close(); err != nil {
				t.Error(err)
			}
		}(b)
		info, err := b.Info()
		if err != nil {
			t.Fatal(err)
		}
		rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
		if err != nil {
			t.Fatal("副本没有完整逻辑镜像", r.identity.ReplicaID, err)
		}
		snapshotStateRowsCheck(t, rows)
		if !reflect.DeepEqual(rows.Info, info.State) || info.RunID != r.Status().RunID || rows.Info.Meta.AppliedIndex != r.Status().Applied ||
			len(rows.Info.Meta.ConfState.Voters) != 3 || len(rows.BodyRefs) != 1 {
			t.Fatal("副本镜像与本地捕获事实不一致", r.identity.ReplicaID)
		}
		refs, err := b.BodyRefs()
		if err != nil || !reflect.DeepEqual(refs, rows.BodyRefs) {
			t.Fatal("副本固定引用不一致", r.identity.ReplicaID, err)
		}
		segment, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
		if err != nil || segment.References != 3 || r.catalog.Stats().Rebuilding {
			t.Fatal("副本构建未保留正文保护", r.identity.ReplicaID, err)
		}
		// bodyrefs具有本地物理身份，其余已应用逻辑行应在三副本一致。
		logical := make([]storage.StateSnapshotBucket, 0, len(rows.Buckets)-1)
		for _, bucket := range rows.Buckets {
			if bucket.Name != storage.BucketBodyRefs {
				logical = append(logical, bucket)
			}
		}
		if common == nil {
			common = logical
		} else if !reflect.DeepEqual(common, logical) {
			t.Fatal("已应用副本的逻辑行不一致", r.identity.ReplicaID)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSnapshotStateRowsBudgetHealthy(t *testing.T) {
	r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{})
	initial, err := r.catalog.View(ref.SegmentID)
	if err != nil || initial.References != 3 {
		t.Fatal("夹具缺少真实构建保护", err)
	}
	rows, err := b.Rows(storage.StateSnapshotRowsLimits{MaxRows: 1})
	if !errors.Is(err, storage.ErrStateSnapshotLimit) || !snapshotStateRowsZero(rows) {
		t.Fatal("预算拒绝交付了部分镜像", err)
	}
	rows, err = b.Rows(storage.StateSnapshotRowsLimits{})
	if !errors.Is(err, storage.ErrStateSnapshotArgument) || !snapshotStateRowsZero(rows) {
		t.Fatal("正常参数拒绝分类不符", err)
	}
	after, err := r.catalog.View(ref.SegmentID)
	if err != nil || after.References != initial.References || !r.runtime.enabled.Load() || r.catalog.Stats().Blocked || snapshotRegistered(r) != 1 {
		t.Fatal("正常预算拒绝改变健康状态或提前撤销保护", err)
	}
	if _, err := b.Info(); err != nil {
		t.Fatal("预算拒绝使构建不可读", err)
	}
	rows, err = b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal("正常预算拒绝后不能重新导出", err)
	}
	snapshotStateRowsCheck(t, rows)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	after, err = r.catalog.View(ref.SegmentID)
	if err != nil || after.References != 2 || r.catalog.Stats().Blocked || !r.runtime.enabled.Load() {
		t.Fatal("确认关闭后保护或健康状态不一致", err)
	}
	var nilBuild *SnapshotBuild
	rows, err = nilBuild.Rows(storage.DefaultStateSnapshotRowsLimits())
	if !errors.Is(err, ErrSnapshotBuildArgument) || !snapshotStateRowsZero(rows) {
		t.Fatal("nil构建参数分类错误", err)
	}
}

func TestSnapshotStateRowsFaultClassification(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sentinel error
		code     storage.FaultCode
	}{
		{"format", storage.ErrStateSnapshotFormat, storage.FaultCorrupt},
		{"io", storage.ErrStateSnapshotIO, storage.FaultIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cause := errors.New("真实导出成功后包装层注入故障")
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
				rows, err := v.Rows(ctx, l)
				if err != nil {
					return rows, err
				}
				return rows, errors.Join(tc.sentinel, cause)
			}})
			rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
			if !errors.Is(err, tc.sentinel) || !errors.Is(err, cause) || !snapshotStateRowsZero(rows) {
				t.Fatal("错误未保留或部分镜像被交付", err)
			}
			if r.runtime.enabled.Load() || r.runtime.code() != tc.code || !r.catalog.Stats().Blocked {
				t.Fatal("来源故障没有按既有策略停用并阻止GC", r.runtime.code())
			}
			snapshotWaitEmpty(t, r)
			segment, viewErr := r.catalog.View(ref.SegmentID)
			if viewErr != nil || segment.References != 2 || b.Close() != nil {
				t.Fatal("停用后的真实清理没有完成", viewErr)
			}
			again, againErr := b.Rows(storage.DefaultStateSnapshotRowsLimits())
			if !errors.Is(againErr, ErrSnapshotBuildState) || !snapshotStateRowsZero(again) {
				t.Fatal("停用并关闭后再次交付镜像", againErr)
			}
		})
	}
}

func TestSnapshotStateRowsLateResult(t *testing.T) {
	for _, mode := range []string{"cancel", "stop", "cancel_at_return_gate"} {
		t.Run(mode, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			var rolled atomic.Bool
			var observed *snapshotErrObserver
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{
				rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
					rows, err := v.Rows(ctx, l)
					close(entered)
					<-release
					return rows, err
				},
				closeRead: func(v *storage.StateSnapshotRead) error {
					err := v.Close()
					rolled.Store(true)
					return err
				},
			}, func(ctx context.Context) context.Context {
				observed = &snapshotErrObserver{Context: ctx, checked: make(chan struct{})}
				return observed
			})
			t.Cleanup(unblock)
			type answer struct {
				rows storage.StateSnapshotRows
				err  error
			}
			done := make(chan answer, 1)
			go func() {
				rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
				done <- answer{rows, err}
			}()
			snapshotRecv(t, entered)
			var expected error
			switch mode {
			case "cancel":
				expected = context.Canceled
				b.cancel()
			case "stop":
				expected = ErrStopped
				r.runtime.disable(storage.FaultStopped)
			case "cancel_at_return_gate":
				expected = context.Canceled
				r.runtime.gate.Lock()
				var unlockOnce sync.Once
				unlock := func() { unlockOnce.Do(func() { r.runtime.gate.Unlock() }) }
				t.Cleanup(unlock)
				observed.armed.Store(true)
				unblock()
				snapshotRecv(t, observed.checked)
				b.cancel()
				unlock()
			}
			if mode != "cancel_at_return_gate" {
				segment, err := r.catalog.View(ref.SegmentID)
				if err != nil || segment.References != 3 || rolled.Load() || snapshotRegistered(r) != 1 {
					t.Fatal("导出未退出即Rollback或撤销保护", err)
				}
				unblock()
			}
			got := snapshotRecv(t, done)
			// 停用会唤醒watcher；Close可能先取消ctx，两种顺序都是合法拒绝。
			validErr := errors.Is(got.err, expected)
			if mode == "stop" {
				validErr = validErr || errors.Is(got.err, context.Canceled)
			}
			if !validErr || !snapshotStateRowsZero(got.rows) {
				t.Fatal("取消或停用后仍交付迟到成功", got.err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			snapshotWaitEmpty(t, r)
			segment, err := r.catalog.View(ref.SegmentID)
			if err != nil || segment.References != 2 || !rolled.Load() || r.catalog.Stats().Blocked {
				t.Fatal("迟到拒绝后的真实清理不一致", err)
			}
			if mode != "stop" && !r.runtime.enabled.Load() {
				t.Fatal("正常取消停用了健康运行")
			}
		})
	}
}
