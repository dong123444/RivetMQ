package partition

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

type buildStateFileAnswer struct {
	check SnapshotStateFileCheck
	err   error
}

type buildStateFileBlock struct {
	entered, release       chan struct{}
	enterOnce, releaseOnce sync.Once
}

func newBuildStateFileBlock() *buildStateFileBlock {
	return &buildStateFileBlock{entered: make(chan struct{}), release: make(chan struct{})}
}
func (s *buildStateFileBlock) wait()    { s.enterOnce.Do(func() { close(s.entered) }); <-s.release }
func (s *buildStateFileBlock) unblock() { s.releaseOnce.Do(func() { close(s.release) }) }

// 壳立即返回必须走行为FAIL，不能等超时冒充有效red。
func buildStateFileEntered(t *testing.T, entered <-chan struct{}, done <-chan buildStateFileAnswer) {
	t.Helper()
	select {
	case got := <-done:
		t.Fatalf("native writer未执行就结束: %+v %v", got.check, got.err)
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("未进入native writer，不能计有效red")
	}
}
func buildStateFilePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "state-candidate.db")
}
func buildStateFileLimits(b *SnapshotBuild) storage.StateSnapshotFileLimits {
	l := storage.DefaultStateSnapshotFileLimits()
	l.Read = b.readLimits
	return l
}
func buildStateFileZero(t *testing.T, got SnapshotStateFileCheck, err, want error) {
	t.Helper()
	if err == nil || !errors.Is(err, want) || !reflect.DeepEqual(got, SnapshotStateFileCheck{}) {
		t.Fatalf("零输出/分类不符: %+v %v 期望%v", got, err, want)
	}
}
func buildStateFileAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("预检仍创建目标", err)
	}
}
func buildStateFileRetained(t *testing.T, path string) {
	t.Helper()
	if st, err := os.Stat(path); err != nil || !st.Mode().IsRegular() {
		t.Fatal("候选未保留", err)
	}
}
func buildStateFileHealthy(t *testing.T, r *Runner, b *SnapshotBuild, ref storage.BodyRef) {
	t.Helper()
	if !r.runtime.enabled.Load() || r.catalog.Stats().Blocked || snapshotRegistered(r) != 1 {
		t.Fatal("健康或槽被改变", r.runtime.code(), r.catalog.Stats())
	}
	if _, err := b.Info(); err != nil {
		t.Fatal("健康build已不可用", err)
	}
	v, err := r.catalog.View(ref.SegmentID)
	if err != nil || v.References < 2 {
		t.Fatal("build保护过早撤销", v, err)
	}
}
func buildStateFileCloseCleanup(t *testing.T, b *SnapshotBuild) {
	t.Helper()
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error("build关闭失败", err)
		}
	})
}

// 跨包测试只做公开bbolt只读原字节检查，不构造storage私有StateStore或重新编码行。
func buildStateFileDisk(t *testing.T, path string, rows storage.StateSnapshotRows, check storage.StateSnapshotFileCheck) {
	t.Helper()
	db, err := bbolt.Open(path, 0, &bbolt.Options{ReadOnly: true, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	closeDB := func() error {
		if closed {
			return nil
		}
		closed = true
		return db.Close()
	}
	t.Cleanup(func() {
		if err := closeDB(); err != nil {
			t.Error("独立只读DB清理失败", err)
		}
	})
	var disk []storage.StateSnapshotBucket
	var bucketCount int
	readErr := db.View(func(tx *bbolt.Tx) error {
		if err := tx.ForEach(func(_ []byte, b *bbolt.Bucket) error {
			bucketCount++
			if b.Sequence() != 0 {
				return errors.New("候选bucket序号非零")
			}
			return nil
		}); err != nil {
			return err
		}
		for _, source := range rows.Buckets {
			b := tx.Bucket([]byte(source.Name))
			if b == nil {
				return errors.New("候选缺少固定bucket")
			}
			out := storage.StateSnapshotBucket{Name: source.Name}
			c := b.Cursor()
			for k, v := c.First(); k != nil; k, v = c.Next() {
				out.Rows = append(out.Rows, storage.StateSnapshotKV{Key: bytes.Clone(k), Value: bytes.Clone(v)})
			}
			disk = append(disk, out)
		}
		return nil
	})
	closeErr := closeDB()
	if readErr != nil || closeErr != nil {
		t.Fatal(errors.Join(readErr, closeErr))
	}
	if bucketCount != 16 || !reflect.DeepEqual(disk, rows.Buckets) {
		t.Fatal("独立只读文件完整16桶不同", bucketCount)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if check.Size != uint64(st.Size()) || check.Checksum != sha256.Sum256(data) {
		t.Fatal("文件实际尺寸/SHA不同")
	}
}

func TestSnapshotStateFileRF1(t *testing.T) {
	r, ctx := snapshotRunner(t, snapshotBarrierOps{})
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
		t.Fatal("RF1真实捕获失败", err)
	}
	buildStateFileCloseCleanup(t, b)
	info, err := b.Info()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	snapshotStateRowsCheck(t, rows)
	term, err := r.memory.Term(info.State.Meta.AppliedIndex)
	if err != nil || term != info.State.Meta.AppliedTerm || len(info.State.Meta.ConfState.Voters) != 1 || info.State.Meta.ConfState.Voters[0] != 1 || len(info.State.Meta.ConfState.Learners) != 1 || info.State.Meta.ConfState.Learners[0] != 2 {
		t.Fatal("没有真实同S配置", info, err)
	}
	snapshotPublish(t, r, ctx, runnerPublish())
	if r.Status().Applied <= info.State.Meta.AppliedIndex {
		t.Fatal("后续真实Apply未推进")
	}
	p := buildStateFilePath(t)
	got, err := b.WriteStateFile(p, buildStateFileLimits(b))
	if err != nil {
		t.Fatal("真实build未构建文件", err)
	}
	if !reflect.DeepEqual(got.Build, info) || !reflect.DeepEqual(got.File.Info, rows.Info) || !reflect.DeepEqual(got.File.BodyRefs, rows.BodyRefs) || got.File.RowCount != rows.RowCount || got.File.LogicalBytes != rows.LogicalBytes {
		t.Fatal("文件未绑定固定S/Run/Epoch")
	}
	buildStateFileDisk(t, p, rows, got.File)
	current, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(current, rows) {
		t.Fatal("后续Apply或文件操作改变固定镜像", err)
	}
	if len(rows.BodyRefs) != 1 {
		t.Fatal("固定镜像引用夹具不符")
	}
	buildStateFileHealthy(t, r, b, rows.BodyRefs[0])
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	got, err = b.WriteStateFile(buildStateFilePath(t), storage.DefaultStateSnapshotFileLimits())
	buildStateFileZero(t, got, err, ErrSnapshotBuildState)
}

func TestSnapshotStateFileRF3(t *testing.T) {
	h := newAuthorizedHarness(t, []uint64{1, 2, 3}, nil)
	t.Cleanup(func() { h.close(t) })
	proposal, err := proposeFixtureCommand(h.leader(t), h.ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	h.pump(t)
	out := snapshotRecv(t, proposal.Done)
	if out.Err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("RF3真实Publish失败", out)
	}
	var common []storage.StateSnapshotBucket
	segments := map[[16]byte]bool{}
	for _, r := range h.nodes {
		b, err := r.BeginSnapshotBuild(h.ctx, storage.DefaultStateSnapshotReadLimits())
		if err != nil || b == nil {
			t.Fatal("本地RF3捕获失败", r.identity.ReplicaID, err)
		}
		buildStateFileCloseCleanup(t, b)
		rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
		if err != nil {
			t.Fatal(err)
		}
		snapshotStateRowsCheck(t, rows)
		info, err := b.Info()
		if err != nil {
			t.Fatal(err)
		}
		p := buildStateFilePath(t)
		got, err := b.WriteStateFile(p, buildStateFileLimits(b))
		if err != nil {
			t.Fatal("副本未生成本地文件", r.identity.ReplicaID, err)
		}
		if !reflect.DeepEqual(got.Build, info) || got.Build.RunID != r.Status().RunID || got.File.Info.Meta.AppliedIndex != r.Status().Applied || len(got.File.Info.Meta.ConfState.Voters) != 3 || len(got.File.BodyRefs) != 1 || !reflect.DeepEqual(got.File.BodyRefs, rows.BodyRefs) {
			t.Fatal("本地S/refs绑定失败", r.identity.ReplicaID)
		}
		buildStateFileDisk(t, p, rows, got.File)
		ref := got.File.BodyRefs[0]
		segments[ref.SegmentID] = true
		segment, err := r.catalog.View(ref.SegmentID)
		if err != nil || segment.References != 3 || snapshotRegistered(r) != 1 {
			t.Fatal("本地正文保护未保留", segment, err)
		}
		logical := make([]storage.StateSnapshotBucket, 0, 13)
		for _, bucket := range rows.Buckets {
			if bucket.Name != storage.BucketBodyRefs {
				logical = append(logical, bucket)
			}
		}
		if common == nil {
			common = logical
		} else if !reflect.DeepEqual(common, logical) {
			t.Fatal("RF3逻辑行不一致")
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(segments) != 3 {
		t.Fatal("没有核对三副本本地物理引用", len(segments))
	}
}

func TestSnapshotStateFileCapturedBudgetAndArguments(t *testing.T) {
	var rowsCalls, writerCalls atomic.Int32
	r, ctx := snapshotRunner(t, snapshotBarrierOps{
		rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
			rowsCalls.Add(1)
			return v.Rows(ctx, l)
		},
		writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
			writerCalls.Add(1)
			return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
		},
	})
	captured := storage.StateSnapshotReadLimits{MaxReferences: 4, MaxRowBytes: 128 << 10, MaxScanBytes: 1 << 20}
	b, err := r.BeginSnapshotBuild(ctx, captured)
	if err != nil {
		t.Fatal(err)
	}
	buildStateFileCloseCleanup(t, b)
	original := captured
	captured.MaxReferences++
	if b.readLimits != original {
		t.Fatal("没有按值保存捕获预算")
	}
	for _, mode := range []string{"relative", "read_refs_mismatch", "read_row_mismatch", "read_scan_mismatch", "bad_read", "rows_zero", "rows_large", "file_small", "file_large"} {
		t.Run(mode, func(t *testing.T) {
			l := buildStateFileLimits(b)
			p := buildStateFilePath(t)
			switch mode {
			case "relative":
				p = "relative.db"
			case "read_refs_mismatch":
				l.Read.MaxReferences++
			case "read_row_mismatch":
				l.Read.MaxRowBytes++
			case "read_scan_mismatch":
				l.Read.MaxScanBytes++
			case "bad_read":
				l.Read.MaxReferences = 0
			case "rows_zero":
				l.Rows.MaxRows = 0
			case "rows_large":
				l.Rows.MaxRows = 1<<20 + 1
			case "file_small":
				l.MaxFileBytes = 32<<10 - 1
			case "file_large":
				l.MaxFileBytes = 1<<30 + 1
			}
			got, err := b.WriteStateFile(p, l)
			buildStateFileZero(t, got, err, ErrSnapshotBuildArgument)
			if filepath.IsAbs(p) {
				buildStateFileAbsent(t, p)
			}
		})
	}
	if rowsCalls.Load() != 0 || writerCalls.Load() != 0 {
		t.Fatal("参数拒绝发生在源克隆之后", rowsCalls.Load(), writerCalls.Load())
	}
	if !r.runtime.enabled.Load() || r.catalog.Stats().Blocked || snapshotRegistered(r) != 1 {
		t.Fatal("参数拒绝破坏健康")
	}
	p := buildStateFilePath(t)
	if _, err := b.WriteStateFile(p, buildStateFileLimits(b)); err != nil {
		t.Fatal("精确捕获预算不能写文件", err)
	}
	if rowsCalls.Load() != 1 || writerCalls.Load() != 1 {
		t.Fatal("正常路径没有真实Rows/writer")
	}
	var absent *SnapshotBuild
	got, err := absent.WriteStateFile(buildStateFilePath(t), storage.DefaultStateSnapshotFileLimits())
	buildStateFileZero(t, got, err, ErrSnapshotBuildArgument)
}

func TestSnapshotStateFileRowsBudgets(t *testing.T) {
	for _, mode := range []string{"row_count", "captured_read_scan", "target_file_cap"} {
		t.Run(mode, func(t *testing.T) {
			var writers atomic.Int32
			r, ctx := snapshotRunner(t, snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
				writers.Add(1)
				return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
			}})
			read := storage.DefaultStateSnapshotReadLimits()
			if mode == "captured_read_scan" {
				baseline, err := r.BeginSnapshotBuild(ctx, read)
				if err != nil {
					t.Fatal(err)
				}
				rows, err := baseline.Rows(storage.DefaultStateSnapshotRowsLimits())
				closeErr := baseline.Close()
				if err != nil || closeErr != nil {
					t.Fatal(errors.Join(err, closeErr))
				}
				read.MaxScanBytes = rows.LogicalBytes - 1
			}
			if mode == "target_file_cap" {
				// 保留真实大任务，不能用被prune后的空闲页代替候选尺寸事实。
				for i := 0; i < 3; i++ {
					snapshotPublish(t, r, ctx, snapshotBigMetadata())
				}
			}
			b, err := r.BeginSnapshotBuild(ctx, read)
			if err != nil {
				t.Fatal("预算应允许捕获meta", err)
			}
			buildStateFileCloseCleanup(t, b)
			l := buildStateFileLimits(b)
			if mode == "row_count" {
				l.Rows.MaxRows = 1
			}
			if mode == "target_file_cap" {
				rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
				if err != nil {
					t.Fatal(err)
				}
				if rows.LogicalBytes <= 32<<10 || len(rows.BodyRefs) < 3 {
					t.Fatal("合法大行夹具不足以证明真实文件cap", rows.LogicalBytes, len(rows.BodyRefs))
				}
				l.MaxFileBytes = 32 << 10
				p := buildStateFilePath(t)
				got, err := b.WriteStateFile(p, l)
				buildStateFileZero(t, got, err, storage.ErrStateSnapshotFileLimit)
				buildStateFileRetained(t, p)
				if errors.Is(err, storage.ErrStateSnapshotLimit) {
					t.Fatal("目标文件上限混为源预算", err)
				}
				st, err := os.Stat(p)
				if err != nil || st.Size() <= 32<<10 {
					t.Fatal("没有真实超过合法cap的保留候选", st, err)
				}
				if writers.Load() != 1 {
					t.Fatal("目标预算拒绝未执行真实writer", writers.Load())
				}
				buildStateFileHealthy(t, r, b, rows.BodyRefs[0])
				next := buildStateFilePath(t)
				check, err := b.WriteStateFile(next, buildStateFileLimits(b))
				if err != nil {
					t.Fatal("提高文件预算换路径重试失败", err)
				}
				if writers.Load() != 2 {
					t.Fatal("重试未执行真实writer")
				}
				buildStateFileDisk(t, next, rows, check.File)
				buildStateFileHealthy(t, r, b, rows.BodyRefs[0])
				return
			}
			p := buildStateFilePath(t)
			got, err := b.WriteStateFile(p, l)
			buildStateFileZero(t, got, err, storage.ErrStateSnapshotLimit)
			buildStateFileAbsent(t, p)
			if writers.Load() != 0 || !r.runtime.enabled.Load() || r.catalog.Stats().Blocked || snapshotRegistered(r) != 1 {
				t.Fatal("源预算拒绝仍写文件/损坏健康")
			}
			if _, err := b.Info(); err != nil {
				t.Fatal(err)
			}
			if mode == "row_count" {
				if _, err := b.WriteStateFile(buildStateFilePath(t), buildStateFileLimits(b)); err != nil {
					t.Fatal("正常预算重试失败", err)
				}
			}
		})
	}
}
func TestSnapshotStateFileExisting(t *testing.T) {
	r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{})
	p := buildStateFilePath(t)
	original := []byte("已有目标保持原字节")
	if err := os.WriteFile(p, original, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := b.WriteStateFile(p, buildStateFileLimits(b))
	buildStateFileZero(t, got, err, storage.ErrStateSnapshotFileConflict)
	if !errors.Is(err, os.ErrExist) {
		t.Fatal("丢失已有目标cause", err)
	}
	data, err := os.ReadFile(p)
	if err != nil || !bytes.Equal(data, original) {
		t.Fatal("已有目标被覆盖", err)
	}
	buildStateFileHealthy(t, r, b, ref)
	fresh := buildStateFilePath(t)
	check, err := b.WriteStateFile(fresh, buildStateFileLimits(b))
	if err != nil {
		t.Fatal("换新路径重试失败", err)
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil {
		t.Fatal(err)
	}
	buildStateFileDisk(t, fresh, rows, check.File)
}

func TestSnapshotStateFileTargetErrorsRetry(t *testing.T) {
	causeA, causeB := errors.New("目标包装故障A"), errors.New("目标包装故障B")
	injected := errors.Join(storage.ErrStateSnapshotFileIO, storage.ErrStateSnapshotFormat, storage.ErrStateSnapshotIO, causeA, causeB)
	var calls atomic.Int32
	r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
		if err != nil {
			return check, err
		}
		if calls.Add(1) == 1 {
			return check, injected
		}
		return check, nil
	}})
	p := buildStateFilePath(t)
	got, err := b.WriteStateFile(p, buildStateFileLimits(b))
	buildStateFileZero(t, got, err, storage.ErrStateSnapshotFileIO)
	if err != injected || !errors.Is(err, causeA) || !errors.Is(err, causeB) {
		t.Fatal("目标错误没有原样保留", err)
	}
	buildStateFileRetained(t, p)
	buildStateFileHealthy(t, r, b, ref)
	again := buildStateFilePath(t)
	check, err := b.WriteStateFile(again, buildStateFileLimits(b))
	if err != nil || check.File.Size == 0 {
		t.Fatal("目标故障不能重试", err)
	}
	buildStateFileHealthy(t, r, b, ref)
}

func TestSnapshotStateFileSourceFaults(t *testing.T) {
	for _, mode := range []string{"format", "io", "info_mismatch"} {
		t.Run(mode, func(t *testing.T) {
			cause := errors.New("真实源Rows后故障")
			var writers atomic.Int32
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{
				rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
					rows, err := v.Rows(ctx, l)
					if err != nil {
						return rows, err
					}
					switch mode {
					case "format":
						return rows, errors.Join(storage.ErrStateSnapshotFormat, cause)
					case "io":
						return rows, errors.Join(storage.ErrStateSnapshotIO, cause)
					case "info_mismatch":
						rows.Info.Meta.AppliedIndex++
					}
					return rows, nil
				},
				writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
					writers.Add(1)
					return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
				},
			})
			p := buildStateFilePath(t)
			got, err := b.WriteStateFile(p, buildStateFileLimits(b))
			want, code := storage.ErrStateSnapshotFormat, storage.FaultCorrupt
			if mode == "io" {
				want, code = storage.ErrStateSnapshotIO, storage.FaultIO
			}
			buildStateFileZero(t, got, err, want)
			buildStateFileAbsent(t, p)
			if mode != "info_mismatch" && !errors.Is(err, cause) {
				t.Fatal("源cause丢失", err)
			}
			if writers.Load() != 0 || r.runtime.enabled.Load() || r.runtime.code() != code || !r.catalog.Stats().Blocked {
				t.Fatal("源故障未遵守既有分类", r.runtime.code())
			}
			snapshotWaitEmpty(t, r)
			v, err := r.catalog.View(ref.SegmentID)
			if err != nil || v.References != 2 {
				t.Fatal("源故障后的真实清理错误", v, err)
			}
		})
	}
}

func TestSnapshotStateFileCheckConflict(t *testing.T) {
	for _, mode := range []string{"info", "refs", "rows", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
				check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
				if err != nil {
					return check, err
				}
				if calls.Add(1) == 1 {
					switch mode {
					case "info":
						check.Info.Meta.AppliedIndex++
					case "refs":
						check.BodyRefs[0].Length++
					case "rows":
						check.RowCount++
					case "bytes":
						check.LogicalBytes++
					}
				}
				return check, nil
			}})
			p := buildStateFilePath(t)
			got, err := b.WriteStateFile(p, buildStateFileLimits(b))
			buildStateFileZero(t, got, err, storage.ErrStateSnapshotFileConflict)
			buildStateFileRetained(t, p)
			buildStateFileHealthy(t, r, b, ref)
			if _, err := b.WriteStateFile(buildStateFilePath(t), buildStateFileLimits(b)); err != nil {
				t.Fatal("check冲突不能换路径重试", err)
			}
		})
	}
}

func TestSnapshotStateFileCloseInFlight(t *testing.T) {
	block := newBuildStateFileBlock()
	var rolled atomic.Bool
	var actualFile storage.StateSnapshotFileCheck
	r, ctx := snapshotRunner(t, snapshotBarrierOps{
		writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
			check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
			if err == nil {
				actualFile = check
				block.wait()
			}
			return check, err
		},
		closeRead: func(v *storage.StateSnapshotRead) error { err := v.Close(); rolled.Store(true); return err },
	})
	snapshotReservePages(t, r, ctx)
	b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal(err)
	}
	buildStateFileCloseCleanup(t, b)
	// 必须晚于fixture/build清理登记，LIFO先解阻再等待Close。
	t.Cleanup(block.unblock)
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || len(rows.BodyRefs) != 1 {
		t.Fatal("源夹具错误", err)
	}
	before, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil {
		t.Fatal(err)
	}
	p := buildStateFilePath(t)
	done := make(chan buildStateFileAnswer, 1)
	go func() {
		check, err := b.WriteStateFile(p, buildStateFileLimits(b))
		done <- buildStateFileAnswer{check, err}
	}()
	buildStateFileEntered(t, block.entered, done)
	buildStateFileRetained(t, p)
	gate := make(chan error, 1)
	go func() { gate <- r.runtime.run(b.epoch, func() error { return nil }) }()
	if err := snapshotRecv(t, gate); err != nil {
		t.Fatal("文件IO占有runtime gate", err)
	}
	owner := make(chan error, 1)
	go func() { owner <- r.Read(ctx, func(queue.ReadView) error { return nil }) }()
	if err := snapshotRecv(t, owner); err != nil {
		t.Fatal("文件IO占有owner", err)
	}
	// 预留页后在writer仍在途时真正Apply，固定文件仍只有旧S。
	snapshotPublish(t, r, ctx, runnerPublish())
	if r.Status().Applied <= rows.Info.Meta.AppliedIndex {
		t.Fatal("writer在途时源Apply未推进")
	}
	buildStateFileDisk(t, p, rows, actualFile)
	pinBeforeClose, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil || pinBeforeClose.References < 2 || pinBeforeClose.References > before.References {
		t.Fatal("后续Apply不应撤build保护", err)
	}
	closing := make(chan error, 1)
	go func() { closing <- b.Close() }()
	snapshotRecv(t, b.ctx.Done())
	snapshotPending(t, closing)
	snapshotPending(t, done)
	current, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil || rolled.Load() || current.References != pinBeforeClose.References || snapshotRegistered(r) != 1 {
		t.Fatal("writer返回前Rollback/撤pin/注销槽", current, err)
	}
	block.unblock()
	got := snapshotRecv(t, done)
	buildStateFileZero(t, got.check, got.err, context.Canceled)
	if err := snapshotRecv(t, closing); err != nil {
		t.Fatal(err)
	}
	snapshotWaitEmpty(t, r)
	after, err := r.catalog.View(rows.BodyRefs[0].SegmentID)
	if err != nil || !rolled.Load() || after.References != pinBeforeClose.References-1 {
		t.Fatal("writer返回后清理不符", after, err)
	}
	buildStateFileRetained(t, p)
	snapshotPublish(t, r, ctx, runnerPublish())
}

func TestSnapshotStateFileFourSlotsClosing(t *testing.T) {
	block := newBuildStateFileBlock()
	r, ctx := snapshotRunner(t, snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
		if err == nil {
			block.wait()
		}
		return check, err
	}})
	var builds []*SnapshotBuild
	t.Cleanup(func() {
		for _, b := range builds {
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	// 先登记所有等待者清理，再登记解阻，避免断言失败反向等待。
	t.Cleanup(block.unblock)
	for i := 0; i < 4; i++ {
		b, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
		if err != nil {
			t.Fatal(err)
		}
		builds = append(builds, b)
	}
	p := buildStateFilePath(t)
	done := make(chan buildStateFileAnswer, 1)
	b := builds[0]
	go func() {
		check, err := b.WriteStateFile(p, buildStateFileLimits(b))
		done <- buildStateFileAnswer{check, err}
	}()
	buildStateFileEntered(t, block.entered, done)
	if got, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits()); got != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
		if got != nil {
			_ = got.Close()
		}
		t.Fatal("文件在途不计四槽", err)
	}
	closing := make(chan error, 1)
	go func() { closing <- b.Close() }()
	snapshotRecv(t, b.ctx.Done())
	snapshotPending(t, closing)
	if snapshotRegistered(r) != 4 {
		t.Fatal("Closing提前注销")
	}
	if got, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits()); got != nil || !errors.Is(err, ErrSnapshotBuildLimit) {
		if got != nil {
			_ = got.Close()
		}
		t.Fatal("Closing未占用四槽", err)
	}
	block.unblock()
	out := snapshotRecv(t, done)
	buildStateFileZero(t, out.check, out.err, context.Canceled)
	if err := snapshotRecv(t, closing); err != nil {
		t.Fatal(err)
	}
	if snapshotRegistered(r) != 3 {
		t.Fatal("真实退出后未释放一槽")
	}
	next, err := r.BeginSnapshotBuild(ctx, storage.DefaultStateSnapshotReadLimits())
	if err != nil {
		t.Fatal("槽退出后不能捕获", err)
	}
	builds = append(builds, next)
	if snapshotRegistered(r) != 4 {
		t.Fatal("新build未登记")
	}
	buildStateFileRetained(t, p)
}

func TestSnapshotStateFileLateResult(t *testing.T) {
	for _, mode := range []string{"cancel", "stop", "cancel_at_return_gate"} {
		t.Run(mode, func(t *testing.T) {
			block := newBuildStateFileBlock()
			var observed *snapshotErrObserver
			var rolled atomic.Bool
			r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{
				writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
					check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
					if err == nil {
						block.wait()
					}
					return check, err
				},
				closeRead: func(v *storage.StateSnapshotRead) error { err := v.Close(); rolled.Store(true); return err },
			}, func(ctx context.Context) context.Context {
				observed = &snapshotErrObserver{Context: ctx, checked: make(chan struct{})}
				return observed
			})
			t.Cleanup(block.unblock)
			p := buildStateFilePath(t)
			done := make(chan buildStateFileAnswer, 1)
			go func() {
				check, err := b.WriteStateFile(p, buildStateFileLimits(b))
				done <- buildStateFileAnswer{check, err}
			}()
			buildStateFileEntered(t, block.entered, done)
			switch mode {
			case "cancel":
				b.cancel()
			case "stop":
				r.runtime.disable(storage.FaultStopped)
			case "cancel_at_return_gate":
				r.runtime.gate.Lock()
				var once sync.Once
				unlock := func() { once.Do(func() { r.runtime.gate.Unlock() }) }
				t.Cleanup(unlock)
				observed.armed.Store(true)
				block.unblock()
				snapshotRecv(t, observed.checked)
				b.cancel()
				unlock()
			}
			if mode != "cancel_at_return_gate" {
				v, err := r.catalog.View(ref.SegmentID)
				if err != nil || v.References != 3 || rolled.Load() || snapshotRegistered(r) != 1 {
					t.Fatal("迟到writer未退出就清理", v, err)
				}
				snapshotPending(t, done)
				block.unblock()
			}
			got := snapshotRecv(t, done)
			if mode == "stop" {
				if !errors.Is(got.err, ErrStopped) && !errors.Is(got.err, context.Canceled) {
					t.Fatal("stop无有效拒绝", got.err)
				}
				if !reflect.DeepEqual(got.check, SnapshotStateFileCheck{}) {
					t.Fatal("stop仍交付Check")
				}
			} else {
				buildStateFileZero(t, got.check, got.err, context.Canceled)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			snapshotWaitEmpty(t, r)
			v, err := r.catalog.View(ref.SegmentID)
			if err != nil || v.References != 2 || !rolled.Load() || r.catalog.Stats().Blocked {
				t.Fatal("迟到拒绝后未真实清理", v, err)
			}
			if mode != "stop" && !r.runtime.enabled.Load() {
				t.Fatal("正常取消停用健康源")
			}
			buildStateFileRetained(t, p)
		})
	}
}

func TestSnapshotStateFileRowsBeforeWriteGate(t *testing.T) {
	for _, mode := range []string{"cancel", "stop", "cancel_at_write_gate"} {
		t.Run(mode, func(t *testing.T) {
			block := newBuildStateFileBlock()
			var observed *snapshotErrObserver
			var calls atomic.Int32
			r, b, _ := snapshotBuildFixture(t, snapshotBarrierOps{
				rows: func(v *storage.StateSnapshotRead, ctx context.Context, l storage.StateSnapshotRowsLimits) (storage.StateSnapshotRows, error) {
					rows, err := v.Rows(ctx, l)
					if err == nil {
						block.wait()
					}
					return rows, err
				},
				writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
					calls.Add(1)
					return storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
				},
			}, func(ctx context.Context) context.Context {
				observed = &snapshotErrObserver{Context: ctx, checked: make(chan struct{})}
				return observed
			})
			t.Cleanup(block.unblock)
			p := buildStateFilePath(t)
			done := make(chan buildStateFileAnswer, 1)
			go func() {
				check, err := b.WriteStateFile(p, buildStateFileLimits(b))
				done <- buildStateFileAnswer{check, err}
			}()
			buildStateFileEntered(t, block.entered, done)
			switch mode {
			case "cancel":
				b.cancel()
				block.unblock()
			case "stop":
				r.runtime.disable(storage.FaultStopped)
				block.unblock()
			case "cancel_at_write_gate":
				r.runtime.gate.Lock()
				var once sync.Once
				unlock := func() { once.Do(func() { r.runtime.gate.Unlock() }) }
				t.Cleanup(unlock)
				observed.armed.Store(true)
				block.unblock()
				snapshotRecv(t, observed.checked)
				b.cancel()
				unlock()
			}
			out := snapshotRecv(t, done)
			if mode == "stop" {
				if !errors.Is(out.err, ErrStopped) && !errors.Is(out.err, context.Canceled) {
					t.Fatal(out.err)
				}
				if !reflect.DeepEqual(out.check, SnapshotStateFileCheck{}) {
					t.Fatal("stop仍交付")
				}
			} else {
				buildStateFileZero(t, out.check, out.err, context.Canceled)
			}
			if calls.Load() != 0 {
				t.Fatal("Rows后资格失效仍进入writer")
			}
			buildStateFileAbsent(t, p)
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSnapshotStateFileOutputClone(t *testing.T) {
	var retained []storage.StateSnapshotFileCheck
	r, b, ref := snapshotBuildFixture(t, snapshotBarrierOps{writeStateFile: func(ctx context.Context, p string, id storage.Identity, rows storage.StateSnapshotRows, l storage.StateSnapshotFileLimits) (storage.StateSnapshotFileCheck, error) {
		check, err := storage.WriteStateSnapshotFile(ctx, p, id, rows, l)
		if err != nil {
			return check, err
		}
		// 每次接缝Check刻意与各自临时Rows共slice，输出仍须独立拥有。
		check.Info = rows.Info
		check.BodyRefs = rows.BodyRefs
		retained = append(retained, check)
		return check, nil
	}})
	original, err := b.Info()
	if err != nil {
		t.Fatal(err)
	}
	firstPath, secondPath := buildStateFilePath(t), buildStateFilePath(t)
	first, err := b.WriteStateFile(firstPath, buildStateFileLimits(b))
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.WriteStateFile(secondPath, buildStateFileLimits(b))
	if err != nil {
		t.Fatal(err)
	}
	if len(retained) != 2 || !reflect.DeepEqual(first.Build, original) || !reflect.DeepEqual(second.Build, original) {
		t.Fatal("未得到两次真实成功输出")
	}
	for _, ids := range [][]uint64{first.Build.State.Meta.ConfState.Voters, first.Build.State.Meta.ConfState.Learners, first.Build.State.Meta.ConfState.VotersOutgoing, first.Build.State.Meta.ConfState.LearnersNext} {
		if len(ids) == 0 {
			t.Fatal("四列表夹具不足")
		}
		ids[0] = 999
	}
	if !reflect.DeepEqual(first.File.Info, original.State) || !reflect.DeepEqual(second.Build, original) || !reflect.DeepEqual(second.File.Info, original.State) {
		t.Fatal("Build/File或两次输出有别名")
	}
	for _, ids := range [][]uint64{first.File.Info.Meta.ConfState.Voters, first.File.Info.Meta.ConfState.Learners, first.File.Info.Meta.ConfState.VotersOutgoing, first.File.Info.Meta.ConfState.LearnersNext} {
		ids[0] = 998
	}
	first.File.BodyRefs[0].Length++
	if !reflect.DeepEqual(second.Build, original) || !reflect.DeepEqual(second.File.Info, original.State) || second.File.BodyRefs[0] != ref {
		t.Fatal("第一次输出改变第二次输出")
	}
	for _, ids := range [][]uint64{second.Build.State.Meta.ConfState.Voters, second.Build.State.Meta.ConfState.Learners, second.Build.State.Meta.ConfState.VotersOutgoing, second.Build.State.Meta.ConfState.LearnersNext} {
		ids[0] = 997
	}
	if !reflect.DeepEqual(second.File.Info, original.State) {
		t.Fatal("第二次Build/File仍有别名")
	}
	for _, ids := range [][]uint64{second.File.Info.Meta.ConfState.Voters, second.File.Info.Meta.ConfState.Learners, second.File.Info.Meta.ConfState.VotersOutgoing, second.File.Info.Meta.ConfState.LearnersNext} {
		ids[0] = 996
	}
	second.File.BodyRefs[0].Offset++
	for _, ids := range [][]uint64{first.Build.State.Meta.ConfState.Voters, first.Build.State.Meta.ConfState.Learners, first.Build.State.Meta.ConfState.VotersOutgoing, first.Build.State.Meta.ConfState.LearnersNext} {
		if ids[0] != 999 {
			t.Fatal("第二次输出改变第一次Build")
		}
	}
	for _, ids := range [][]uint64{first.File.Info.Meta.ConfState.Voters, first.File.Info.Meta.ConfState.Learners, first.File.Info.Meta.ConfState.VotersOutgoing, first.File.Info.Meta.ConfState.LearnersNext} {
		if ids[0] != 998 {
			t.Fatal("第二次输出改变第一次File")
		}
	}
	if first.File.BodyRefs[0].Length != ref.Length+1 || first.File.BodyRefs[0].Offset != ref.Offset {
		t.Fatal("两次引用输出有别名")
	}
	again, err := b.Info()
	if err != nil || !reflect.DeepEqual(again, original) {
		t.Fatal("输出改变源build", err)
	}
	for _, saved := range retained {
		if !reflect.DeepEqual(saved.Info, original.State) || saved.BodyRefs[0] != ref {
			t.Fatal("输出改变接缝保存check")
		}
	}
	rows, err := b.Rows(storage.DefaultStateSnapshotRowsLimits())
	if err != nil || !reflect.DeepEqual(rows.Info, original.State) || rows.BodyRefs[0] != ref {
		t.Fatal("输出改变固定Rows", err)
	}
	buildStateFileDisk(t, firstPath, rows, retained[0])
	buildStateFileDisk(t, secondPath, rows, retained[1])
	buildStateFileHealthy(t, r, b, ref)
}
