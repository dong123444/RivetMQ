package partition

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCommittedViewOwnerCountsAndWALRecovery(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	check := func(available, leased, completed uint64) {
		t.Helper()
		if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
			t.Fatal(err)
		}
		s := r.Status()
		if s.Available != available || s.Leased != leased || s.Completed != completed || s.Terminal != completed || !s.Ready {
			t.Fatal("owner发布不同水位计数", s.Applied, s.Available, s.Leased, s.Completed, s.Ready)
		}
	}
	check(1, 0, 0)
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := r.ClaimAuthorized(ctx, session, request)
	if err != nil || len(outcome.Deliveries) != 1 {
		t.Fatal(err)
	}
	check(0, 1, 0)
	raw := outcome.Deliveries[0].RawToken()
	hash := queue.TokenHash(sha256.Sum256(raw))
	clear(raw)
	p, err := r.ProposeAuthorized(ctx, session, queue.Command{Kind: queue.CmdACK, QueueUID: "q", PartitionUID: "p", EntryID: outcome.Deliveries[0].Result().EntryID, ACK: &queue.ACKInput{TokenHash: hash}})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-p.Done; got.Err != nil || got.Result.Code != queue.CodeApplied {
		t.Fatal(got.Err)
	}
	check(0, 0, 1)
	manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal("当前协议数据快照失败", err)
	}
	if manifest.Index != r.Status().Applied {
		t.Fatal("快照水位不符")
	}
	root := r.options.DataDir
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(ctx)
	s := reopened.Status()
	if s.Completed != 1 || s.Terminal != 1 || s.Available != 0 || s.Leased != 0 || s.Ready {
		t.Fatal("未选举恢复事实不正确", s.Applied, s.Completed, s.Ready)
	}
}

func TestServicePartitionStatusIOAllowsOwnerProgress(t *testing.T) {
	for _, consistency := range []dataquery.Consistency{dataquery.ConsistencyEventual, dataquery.ConsistencyLinearizable} {
		t.Run(fmt.Sprint(consistency), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == dataReadBeforeQueryPoint {
					close(entered)
					<-release
				}
				return nil
			})
			type result struct {
				proof DataReadProof
				err   error
			}
			done := make(chan result, 1)
			go func() {
				proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: consistency})
				done <- result{proof, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			proposal, err := r.ProposeAuthorized(short, session, queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "status-progress"}, Body: []byte("second")}}})
			if err != nil {
				t.Fatal("统计扫描阻塞owner", err)
			}
			select {
			case got := <-proposal.Done:
				if got.Err != nil || got.Result.Code != queue.CodeApplied {
					t.Fatal(got.Err, got.Result.Code)
				}
			case <-short.Done():
				t.Fatal(short.Err())
			}
			unblock()
			select {
			case got := <-done:
				if got.err != nil || got.proof.Value.Outcome != dataquery.OutcomeOK || got.proof.Value.PartitionCounts.Available != 2 || got.proof.AppliedIndex == 0 {
					t.Fatal("统计或水位不符", got.err)
				}
				if consistency == dataquery.ConsistencyLinearizable && got.proof.ReadIndex == 0 {
					t.Fatal("缺少线性屏障")
				}
				if consistency == dataquery.ConsistencyEventual && got.proof.ReadIndex != 0 {
					t.Fatal("本地统计冒充多数派")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != 0 {
				t.Fatal("统计预算未归还", active)
			}
		})
	}
}

func TestServicePartitionStatusIOLocalFollower(t *testing.T) {
	for _, authorized := range []bool{false, true} {
		t.Run(fmt.Sprint(authorized), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			root := t.TempDir()
			writeCapabilityWAL(t, root, id, true, false, false)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			r, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true, AuthGate: gate, DataTarget: target, PlacementEpoch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(ctx)
			query := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual}
			var proof DataReadProof
			if authorized {
				proof, err = r.ReadDataAuthorized(ctx, session, query)
			} else {
				proof, err = r.ReadData(ctx, query)
			}
			if err != nil || proof.ReadIndex != 0 || proof.Value.PartitionCounts.Available != 1 || proof.RunID != r.directory.RunID() || proof.AppliedIndex != 4 {
				t.Fatal("follower本地统计合同错误", proof.AppliedIndex, err)
			}
			query.Consistency = dataquery.ConsistencyLinearizable
			if _, err := r.ReadData(ctx, query); !errors.Is(err, ErrNotLeader) {
				t.Fatal("无leader线性统计未拒绝", err)
			}
		})
	}
}

func TestPartitionStatusAllowsManagementReadDuringObservation(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	entered, release := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == "after_partition_status_query" && held.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return nil
	})
	query := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual}
	done := make(chan error, 1)
	go func() { _, err := r.ReadData(ctx, query); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("状态扫描没有进入受控阶段: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	claim, err := r.ClaimAuthorized(ctx, session, claimBudgetRequest(t, 1, 0))
	if err != nil || len(claim.Deliveries) != 1 {
		t.Fatalf("状态扫描在途时应仍能领取: deliveries=%d error=%v", len(claim.Deliveries), err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	proof, err := r.ReadPartitionSummary(short, dataquery.ConsistencyLinearizable, 1)
	if err != nil || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.Value.PartitionCounts.Leased != 1 {
		t.Fatalf("观测未释放时管理查询应返回已应用的领取状态: proof=%+v err=%v", proof, err)
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestServicePartitionStatusIOSnapshotAndRelease(t *testing.T) {
	for _, mode := range []string{"snapshot", "cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == "after_partition_status_query" {
					close(entered)
					<-release
				}
				return nil
			})
			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			query := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual}
			type result struct {
				proof DataReadProof
				err   error
			}
			done := make(chan result, 1)
			go func() { proof, err := r.ReadDataAuthorized(callCtx, session, query); done <- result{proof, err} }()
			select {
			case <-entered:
			case got := <-done:
				t.Fatal("未进入扫描后边界", got.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mode == "snapshot" {
				proposal, err := r.ProposeAuthorized(ctx, session, queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "later-status"}, Body: []byte("later")}}})
				if err != nil {
					t.Fatal(err)
				}
				select {
				case got := <-proposal.Done:
					if got.Err != nil || got.Result.Code != queue.CodeApplied {
						t.Fatal(got.Err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			} else if mode == "cancel" {
				cancel()
				if err := r.Tick(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
				defer stop()
				if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			}
			serviceReaderBudget.Lock()
			readers := serviceReaderBudget.active[r.options.ClaimBudget]
			serviceReaderBudget.Unlock()
			if readers != 1 {
				t.Fatalf("状态读取完成前应保留读取名额: readers=%d", readers)
			}
			unblock()
			select {
			case got := <-done:
				if mode == "snapshot" {
					if got.err != nil || got.proof.Value.PartitionCounts.Available != 1 || got.proof.AppliedIndex >= r.Status().Applied {
						t.Fatal("旧事务统计被冒充当前状态", got.err)
					}
				} else {
					want := context.Canceled
					if mode == "close" {
						want = ErrStopped
					}
					if !errors.Is(got.err, want) || got.proof.AppliedIndex != 0 {
						t.Fatal("取消关闭后仍释放proof", got.err)
					}
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mode == "close" {
				if err := r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != 0 {
				t.Fatal("扫描退出仍有预算", active)
			}
			serviceReaderBudget.Lock()
			readers = serviceReaderBudget.active[r.options.ClaimBudget]
			serviceReaderBudget.Unlock()
			if readers != 0 {
				t.Fatalf("状态读取退出后应归还读取名额: readers=%d", readers)
			}
		})
	}
}

func TestServiceInternalBodyIOAllowsFollowerProgressAndClose(t *testing.T) {
	for _, stopKind := range []string{"continue", "close"} {
		t.Run(stopKind, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			root := t.TempDir()
			writeCapabilityWAL(t, root, id, true, false, false)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			r, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
				if point == dataReadBeforeBodyReferencePoint {
					close(entered)
					<-release
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				unblock()
				if err := r.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			type result struct {
				body []byte
				err  error
			}
			completed := make(chan result, 1)
			go func() {
				body, err := r.ReadBody(ctx, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
				completed <- result{body, err}
			}()
			select {
			case <-entered:
			case got := <-completed:
				t.Fatal("内部正文未进入受控有界读取", got.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			if stopKind == "continue" {
				if err := r.Tick(short); err != nil {
					t.Fatal("内部正文阻塞follower owner", err)
				}
			} else {
				if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("未退出就关闭", err)
				}
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active == 0 {
				t.Fatal("在途读取未保留预算")
			}
			other, err := storage.OpenDirectory(root, id)
			if err == nil {
				_ = other.Close()
				t.Fatal("提前释放目录")
			}
			unblock()
			select {
			case got := <-completed:
				if stopKind == "continue" {
					if got.err != nil || len(got.body) == 0 {
						t.Fatal("无leader本地正文读取失败", got.err)
					}
				} else if !errors.Is(got.err, ErrStopped) || len(got.body) != 0 {
					t.Fatal("关闭后交付正文", got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if stopKind == "continue" {
				if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != 0 {
				t.Fatal("读取结束预算未归还", active)
			}
		})
	}
}

func TestServiceInternalBodyIOBoundaries(t *testing.T) {
	for _, mode := range []string{"missing", "foreign", "budget", "cancel", "fault"} {
		t.Run(mode, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			root := t.TempDir()
			writeCapabilityWAL(t, root, id, true, false, false)
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			cause := errors.New("内部正文受控读取故障")
			r, err := Open(Options{DataDir: root, Identity: id, ManualTicks: true, Hook: func(point storage.Point) error {
				if point == dataReadBeforeBodyReferencePoint {
					if mode == "fault" {
						return &storage.Fault{Code: storage.FaultIO, Cause: cause}
					}
					if mode == "cancel" {
						close(entered)
						<-release
					}
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				unblock()
				if err := r.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			entry := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
			if mode == "foreign" {
				entry.PartitionUID = "other"
			}
			if mode == "missing" {
				entry.Position.Index = 999
			}
			if mode == "budget" {
				if !r.options.ClaimBudget.acquireBytes(maxActiveClaimBytes) {
					t.Fatal("预算预留失败")
				}
				defer r.options.ClaimBudget.releaseBytes(maxActiveClaimBytes)
			}
			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			type result struct {
				body []byte
				err  error
			}
			done := make(chan result, 1)
			go func() { body, err := r.ReadBody(callCtx, entry); done <- result{body, err} }()
			if mode == "cancel" {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				cancel()
				if _, active := r.options.ClaimBudget.Snapshot(); active == 0 {
					t.Fatal("取消时在途预算丢失")
				}
				if err := r.Tick(ctx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case got := <-done:
				if got.err == nil || len(got.body) != 0 {
					t.Fatal("拒绝路径返回正文", got.err)
				}
				if mode == "cancel" && !errors.Is(got.err, context.Canceled) {
					t.Fatal(got.err)
				}
				if mode == "budget" && !errors.Is(got.err, ErrNotAdmitted) {
					t.Fatal(got.err)
				}
				if mode == "foreign" && !errors.Is(got.err, dataquery.ErrInvalidQuery) {
					t.Fatal(got.err)
				}
				if mode == "fault" && !errors.Is(got.err, cause) {
					t.Fatal(got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			unblock()
			if err := r.Close(ctx); err != nil {
				t.Fatal(err)
			}
			want := uint64(0)
			if mode == "budget" {
				want = maxActiveClaimBytes
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != want {
				t.Fatal("退出后预算不符", active, want)
			}
		})
	}
}

func TestServiceClaimAdmissionIOAllowsOwnerProgress(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeAuthorityViewPoint, claimBeforeCandidatesPoint, claimBeforeBodyReadPoint} {
		for _, action := range []string{"marker", "publish", "competing_claim"} {
			if action == "competing_claim" && point != claimBeforeBodyReadPoint {
				continue
			}
			t.Run(string(point)+"/"+action, func(t *testing.T) {
				id := runnerIdentity([]uint64{1}, 1)
				target := capabilityWALInput(id).Target
				gate, session := partitionGateFixture(t, target, meta.AuthorityData)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				var observed atomic.Int32
				ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
					if got == point && observed.Add(1) == 1 {
						close(entered)
						<-release
					}
					return nil
				})
				request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
				if err != nil {
					t.Fatal(err)
				}
				type result struct {
					outcome apicontract.ClaimOutcome
					err     error
				}
				completed := make(chan result, 1)
				go func() { outcome, err := r.ClaimAuthorized(ctx, session, request); completed <- result{outcome, err} }()
				select {
				case <-entered:
				case got := <-completed:
					t.Fatal("领取未到入场读取", got.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
				if action == "marker" {
					proposal, err := r.proposeServiceFence(short, serviceFenceInputForTest(2, 2))
					if err != nil {
						t.Fatal("领取入场读取阻塞owner", err)
					}
					select {
					case got := <-proposal.Done:
						if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
							t.Fatal(got.Err, got.Result.Code)
						}
					case <-short.Done():
						t.Fatal(short.Err())
					}
				} else {
					command := queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "admission-concurrent-publish"}, Body: []byte("second")}}}
					if action == "competing_claim" {
						command = queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}, Claim: &queue.ClaimInput{ExpectedReadySequence: queue.Position{Index: 4}, TokenHash: queue.TokenHash{7}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}}
					}
					proposal, err := r.ProposeAuthorized(short, session, command)
					if err != nil {
						t.Fatal("领取入场读取阻塞owner", err)
					}
					select {
					case got := <-proposal.Done:
						if got.Err != nil || got.Result.Code != queue.CodeApplied {
							t.Fatal(got.Err, got.Result.Code)
						}
					case <-short.Done():
						t.Fatal(short.Err())
					}
				}
				unblock()
				select {
				case got := <-completed:
					if action == "publish" {
						if got.err != nil || len(got.outcome.Deliveries) != 1 {
							t.Fatal("无关发布后未正常领取", got.err)
						}
					} else if got.err == nil || errors.Is(got.err, ErrUnknown) || len(got.outcome.Deliveries) != 0 {
						t.Fatal("接纳前失效应拒绝而非未知或交付", got.err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err := r.Read(ctx, func(queue.ReadView) error {
					last, err := r.memory.LastIndex()
					if err != nil {
						return err
					}
					entries, err := r.memory.Entries(1, last+1, ^uint64(0))
					if err != nil {
						return err
					}
					batches := 0
					for _, entry := range entries {
						if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
							continue
						}
						frame, err := logcodec.Decode(entry.Data)
						if err != nil {
							return err
						}
						if frame.Kind == logcodec.KindClaimBatch {
							batches++
						}
					}
					want := 0
					if action == "publish" {
						want = 1
					}
					if batches != want {
						return fmt.Errorf("过期候选仍被提交：got=%d want=%d", batches, want)
					}
					if len(r.claimWaiters) != 0 || len(r.claimPending) != 0 || r.serviceReadsBusy() {
						return errors.New("领取入场结束仍有占用")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, active := r.options.ClaimBudget.Snapshot(); active != 0 || !r.Status().Enabled {
					t.Fatal("正常结束未归还预算或错误停机", active)
				}
			})
		}
	}
}

func TestServiceClaimAdmissionIOKeepsResourcesUntilActualExit(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeAuthorityViewPoint, claimBeforeCandidatesPoint, claimBeforeBodyReadPoint} {
		for _, stopKind := range []string{"cancel", "close"} {
			t.Run(string(point)+"/"+stopKind, func(t *testing.T) {
				id := runnerIdentity([]uint64{1}, 1)
				target := capabilityWALInput(id).Target
				gate, session := partitionGateFixture(t, target, meta.AuthorityData)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
					if got == point {
						close(entered)
						<-release
					}
					return nil
				})
				claimCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
				if err != nil {
					t.Fatal(err)
				}
				completed := make(chan error, 1)
				go func() {
					outcome, err := r.ClaimAuthorized(claimCtx, session, request)
					if len(outcome.Deliveries) != 0 {
						completed <- errors.New("接纳前取消仍返回投递")
						return
					}
					completed <- err
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				_, held := r.options.ClaimBudget.Snapshot()
				if held == 0 {
					t.Fatal("原生工作没有预算")
				}
				if stopKind == "cancel" {
					cancel()
					if err := r.Tick(ctx); err != nil {
						t.Fatal("取消期间owner停滞", err)
					}
				} else {
					short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
					defer stop()
					if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal("未实际退出就关闭", err)
					}
				}
				select {
				case err := <-completed:
					t.Fatal("工作未退出就回复", err)
				default:
				}
				if _, active := r.options.ClaimBudget.Snapshot(); active != held {
					t.Fatal("工作未退出就归还预算", held, active)
				}
				other, err := storage.OpenDirectory(r.options.DataDir, id)
				if err == nil {
					_ = other.Close()
					t.Fatal("工作未退出就释放目录锁")
				}
				unblock()
				select {
				case err := <-completed:
					want := context.Canceled
					if stopKind == "close" {
						want = ErrStopped
					}
					if !errors.Is(err, want) || errors.Is(err, ErrUnknown) {
						t.Fatal("未提交的领取错误分类不符", err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if stopKind == "close" {
					if err := r.Close(ctx); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := r.Read(ctx, func(queue.ReadView) error {
						if len(r.claimWaiters) != 0 || len(r.claimPending) != 0 || len(r.claimReservations) != 0 {
							return errors.New("取消后残留领取")
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				if waiters, active := r.options.ClaimBudget.Snapshot(); waiters != 0 || active != 0 {
					t.Fatal("工作退出仍有预算", waiters, active)
				}
			})
		}
	}
}

func TestServiceClaimAdmissionIORefreshesStaleCandidateSnapshot(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var reads atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == "after_claim_candidates" && reads.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil
	})
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	completed := make(chan result, 1)
	go func() { outcome, err := r.ClaimAuthorized(ctx, session, request); completed <- result{outcome, err} }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, command := range []queue.Command{{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}, Claim: &queue.ClaimInput{ExpectedReadySequence: queue.Position{Index: 4}, TokenHash: queue.TokenHash{7}, LeaseDuration: queue.DefaultTaskPolicy(1).LeaseDuration}}, {Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "fresh-candidate"}, Body: []byte("fresh")}}}} {
		proposal, err := r.ProposeAuthorized(ctx, session, command)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-proposal.Done:
			if got.Err != nil || got.Result.Code != queue.CodeApplied {
				t.Fatal(got.Err, got.Result.Code)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	unblock()
	select {
	case got := <-completed:
		if got.err != nil || len(got.outcome.Deliveries) != 1 || got.outcome.Deliveries[0].Envelope().Metadata.MessageID != "fresh-candidate" || reads.Load() < 2 {
			t.Fatal("旧候选未只读刷新到新可用任务", reads.Load(), got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestServiceClaimAdmissionIOFIFOAfterEmptyWait(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	wire := &apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20}
	request, err := apicontract.NormalizeClaim(wire)
	if err != nil {
		t.Fatal(err)
	}
	if outcome, err := r.ClaimAuthorized(ctx, session, request); err != nil || len(outcome.Deliveries) != 1 {
		t.Fatal("未取走初始任务", err)
	}
	wire.WaitTimeoutMs = 10000
	request, err = apicontract.NormalizeClaim(wire)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		outcome apicontract.ClaimOutcome
		err     error
	}
	first, second := make(chan result, 1), make(chan result, 1)
	for i, completed := range []chan result{first, second} {
		go func(done chan result) {
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			done <- result{outcome, err}
		}(completed)
		for {
			count := 0
			if err := r.Read(ctx, func(queue.ReadView) error { count = len(r.claimWaiters); return nil }); err != nil {
				t.Fatal(err)
			}
			if count == i+1 {
				break
			}
			select {
			case <-time.After(time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	envelopes := []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "fifo-first"}, Body: []byte("first")}, {Metadata: queue.EnvelopeMetadata{MessageID: "fifo-second"}, Body: []byte("second")}}
	proposal, err := r.ProposeBatchAuthorized(ctx, session, queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Envelopes: envelopes}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-proposal.Done:
		if got.Err != nil || len(got.Result.Items) != 2 {
			t.Fatal(got.Err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i, completed := range []chan result{first, second} {
		select {
		case got := <-completed:
			if got.err != nil || len(got.outcome.Deliveries) != 1 || got.outcome.Deliveries[0].Envelope().Metadata.MessageID != envelopes[i].Metadata.MessageID {
				t.Fatal("异步步骤破坏FIFO或丢失ready通知", i, got.err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if waiters, active := r.options.ClaimBudget.Snapshot(); waiters != 0 || active != 0 {
		t.Fatal("FIFO完成仍有占用", waiters, active)
	}
}

func TestServiceClaimAdmissionIORequiredBytesDoesNotReadBodies(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	var bodyReads atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == claimBeforeBodyReadPoint {
			bodyReads.Add(1)
		}
		return nil
	})
	wire := &apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 1}
	request, err := apicontract.NormalizeClaim(wire)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := r.ClaimAuthorized(ctx, session, request)
	if err != nil || outcome.RequiredBytes <= 1 || len(outcome.Deliveries) != 0 || bodyReads.Load() != 0 {
		t.Fatal("大小预检不应读正文或提议", outcome.RequiredBytes, bodyReads.Load(), err)
	}
	wire.MaxResponseBytes = outcome.RequiredBytes
	request, err = apicontract.NormalizeClaim(wire)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err = r.ClaimAuthorized(ctx, session, request)
	if err != nil || len(outcome.Deliveries) != 1 || bodyReads.Load() != 1 {
		t.Fatal("精确大小仍不能领取原队头", bodyReads.Load(), err)
	}
}

func TestServiceClaimAdmissionIOFaultNeverAdmits(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeAuthorityViewPoint, claimBeforeCandidatesPoint, claimBeforeBodyReadPoint} {
		t.Run(string(point), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			faultCause := errors.New("受控领取读取故障")
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
				if got == point {
					return faultCause
				}
				return nil
			})
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			var fault *storage.Fault
			if !errors.As(err, &fault) || fault.Code != storage.FaultIO || !errors.Is(err, faultCause) || errors.Is(err, ErrUnknown) || len(outcome.Deliveries) != 0 {
				t.Fatal("未接纳读取故障被吞没或错误分类", err)
			}
			if err := r.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if waiters, active := r.options.ClaimBudget.Snapshot(); waiters != 0 || active != 0 {
				t.Fatal("故障后仍占预算", waiters, active)
			}
		})
	}
}

func TestServiceClaimAdmissionIORevokedGrantDoesNotAppend(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeCandidatesPoint, claimBeforeBodyReadPoint} {
		t.Run(string(point), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
			var once sync.Once
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
				var err error
				if got == point {
					once.Do(func() { err = revoke() })
				}
				return err
			})
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			if err == nil || errors.Is(err, ErrUnknown) || len(outcome.Deliveries) != 0 {
				t.Fatal("DATA授权撤销后仍接纳", err)
			}
			if err := gate.CheckSession(session); err != nil {
				t.Fatal("会话凭据本身应仍有效", err)
			}
			if err := r.Read(ctx, func(view queue.ReadView) error {
				task, ok := view.Task(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
				if !ok || task.State != queue.StateAvailable || task.DeliveryCount != 0 {
					return errors.New("撤销后改变了队头任务")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != 0 || !r.Status().Enabled {
				t.Fatal("撤销未释放预算或错误停机", active)
			}
		})
	}
}

func TestServiceClaimReleaseIOAllowsOwnerProgress(t *testing.T) {
	for _, boundary := range []storage.Point{claimBeforeAuthorityViewPoint, "before_service_execution_observation", "after_service_execution_observation"} {
		for _, action := range []string{"marker", "other_marker", "other_capability", "same_capability", "same_duplicate", "publish", "expire", "renew", "ack", "nack", "ack_batch", "renew_batch", "nack_batch"} {
			t.Run(string(boundary)+"/"+action, func(t *testing.T) {
				id := runnerIdentity([]uint64{1}, 1)
				target := capabilityWALInput(id).Target
				gate, session := partitionGateFixture(t, target, meta.AuthorityData)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				var observed atomic.Int32
				ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
					if point == boundary && (boundary != claimBeforeAuthorityViewPoint || observed.Add(1) == 2) {
						close(entered)
						<-release
					}
					return nil
				})
				request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
				if err != nil {
					t.Fatal(err)
				}
				type result struct {
					outcome apicontract.ClaimOutcome
					err     error
				}
				completed := make(chan result, 1)
				go func() { outcome, err := r.ClaimAuthorized(ctx, session, request); completed <- result{outcome, err} }()
				select {
				case <-entered:
				case got := <-completed:
					t.Fatal("领取未到最终持久观察", got.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
				switch action {
				case "marker", "other_marker":
					input := serviceFenceInputForTest(2, 2)
					if action == "other_marker" {
						input.Token.NodeUID = "other-node"
					}
					proposal, err := r.proposeServiceFence(progressCtx, input)
					if err != nil {
						t.Fatal("领取最终读取阻塞owner", err)
					}
					select {
					case got := <-proposal.Done:
						if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
							t.Fatal(got.Err, got.Result.Code)
						}
					case <-progressCtx.Done():
						t.Fatal(progressCtx.Err())
					}
				case "other_capability", "same_capability", "same_duplicate":
					input := capabilityWALInput(id)
					want := queue.ServiceFenceApplied
					switch action {
					case "other_capability":
						input.Fence.Token.NodeUID = "other-node"
						input.Fence.ClaimActionID = "other-claim"
						input.GrantActionID = "other-grant"
					case "same_capability":
						input.GrantPosition.Index++
						input.GrantActionID = "next-grant"
					case "same_duplicate":
						want = queue.ServiceFenceAlreadyApplied
					}
					got, err := r.InstallServiceCapability(progressCtx, input)
					if err != nil || got.Code != want {
						t.Fatal("实际授权变更未达到预期", got.Code, err)
					}
				default:
					command := queue.Command{Kind: queue.CmdPublish, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "independent-publish"}, Body: []byte("second")}, Policy: queue.DefaultTaskPolicy(1)}}
					if action != "publish" {
						var task queue.TaskRecord
						if err := r.Read(progressCtx, func(view queue.ReadView) error {
							task, _ = view.Task(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
							return nil
						}); err != nil {
							t.Fatal("领取最终读取阻塞owner", err)
						}
						command = queue.Command{Kind: queue.CmdExpire, QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation, Expire: &queue.ExpireInput{TokenHash: task.ActiveTokenHash, ExpectedRevision: task.LeaseRevision, RetryDelay: time.Second, NextRetryGeneration: 1}}
						if action == "renew" || action == "renew_batch" {
							command.Kind, command.Expire, command.Renew = queue.CmdRenew, nil, &queue.RenewInput{TokenHash: task.ActiveTokenHash, ExpectedRevision: task.LeaseRevision, LeaseDuration: task.Policy.LeaseDuration}
						}
						if action == "ack" || action == "ack_batch" {
							command.Kind, command.Expire, command.ACK = queue.CmdACK, nil, &queue.ACKInput{TokenHash: task.ActiveTokenHash}
						}
						if action == "nack" || action == "nack_batch" {
							command.Kind, command.Expire, command.NACK = queue.CmdPermanentNACK, nil, &queue.NACKInput{TokenHash: task.ActiveTokenHash, ExpectedRevision: task.LeaseRevision}
						}
					}
					if strings.HasSuffix(action, "_batch") {
						batch := queue.BatchCommand{QueueUID: "q", PartitionUID: "p"}
						switch action {
						case "ack_batch":
							batch.Kind, batch.ACK = queue.CmdACKBatch, &queue.ACKBatchInput{Items: []queue.ACKBatchItem{{EntryID: command.EntryID, Generation: command.Generation, TokenHash: command.ACK.TokenHash}}}
						case "renew_batch":
							batch.Kind, batch.Renew = queue.CmdRenewBatch, &queue.RenewBatchInput{Items: []queue.RenewBatchItem{{EntryID: command.EntryID, Generation: command.Generation, Input: *command.Renew}}}
						case "nack_batch":
							batch.Kind, batch.NACK = queue.CmdNACKBatch, &queue.NACKBatchInput{Items: []queue.NACKBatchItem{{EntryID: command.EntryID, Generation: command.Generation, Permanent: true, Input: *command.NACK}}}
						}
						proposal, err := r.ProposeBatchAuthorized(progressCtx, session, batch)
						if err != nil {
							t.Fatal("领取最终读取阻塞批量结算", err)
						}
						select {
						case got := <-proposal.Done:
							if got.Err != nil || len(got.Result.Items) != 1 || got.Result.Items[0].Code != queue.CodeApplied {
								t.Fatal("批量结算未应用", got.Err, got.Result)
							}
						case <-progressCtx.Done():
							t.Fatal(progressCtx.Err())
						}
					} else {
						var proposal Proposal
						if action == "expire" {
							proposal, err = r.Propose(progressCtx, command)
						} else {
							proposal, err = r.ProposeAuthorized(progressCtx, session, command)
						}
						if err != nil {
							t.Fatal("领取最终读取阻塞owner", err)
						}
						select {
						case got := <-proposal.Done:
							if got.Err != nil || got.Result.Code != queue.CodeApplied {
								t.Fatal(got.Err, got.Result.Code)
							}
						case <-progressCtx.Done():
							t.Fatal(progressCtx.Err())
						}
					}
				}
				unblock()
				select {
				case got := <-completed:
					switch action {
					case "publish", "other_marker", "other_capability", "same_duplicate":
						if got.err != nil || len(got.outcome.Deliveries) != 1 || got.outcome.Deliveries[0].Result().Code != queue.CodeApplied {
							t.Fatal("无关变更使已提交的有效投递失效", got.err)
						}
					default:
						if !errors.Is(got.err, ErrUnknown) || len(got.outcome.Deliveries) != 0 {
							t.Fatal("变化后仍释放旧投递", got.err)
						}
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err := r.Read(ctx, func(queue.ReadView) error {
					if len(r.claimPending) != 0 || len(r.claimReservations) != 0 || r.serviceReadsBusy() {
						return errors.New("最终读取完成后仍有占用")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, active := r.options.ClaimBudget.Snapshot(); active != 0 || !r.Status().Enabled {
					t.Fatal("正常结束未清理预算或错误停机", active)
				}
			})
		}
	}
}

func TestServiceClaimReleaseIOKeepsResourcesUntilActualExit(t *testing.T) {
	for _, stopKind := range []string{"cancel", "close"} {
		t.Run(stopKind, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == "after_service_execution_observation" {
					close(entered)
					<-release
				}
				return nil
			})
			claimCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			completed := make(chan error, 1)
			go func() {
				outcome, err := r.ClaimAuthorized(claimCtx, session, request)
				if len(outcome.Deliveries) != 0 {
					completed <- errors.New("取消或关闭后仍返回投递")
					return
				}
				completed <- err
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, held := r.options.ClaimBudget.Snapshot()
			if held <= serviceQueryReadBytes {
				t.Fatal("未持有领取敏感预算", held)
			}
			if stopKind == "cancel" {
				cancel()
				if err := r.Tick(ctx); err != nil {
					t.Fatal("取消期间owner不再前进", err)
				}
			} else {
				short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
				defer stop()
				if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("工作未退出就完成关闭", err)
				}
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != held {
				t.Fatal("工作未退出就归还预算", held, active)
			}
			other, err := storage.OpenDirectory(r.options.DataDir, id)
			if err == nil {
				_ = other.Close()
				t.Fatal("工作未退出就释放目录锁")
			}
			unblock()
			select {
			case err := <-completed:
				if !errors.Is(err, ErrUnknown) {
					t.Fatal("已接纳领取未返回未知", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if stopKind == "close" {
				if err := r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				deadline := time.Now().Add(time.Second)
				for {
					if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
						t.Fatal(err)
					}
					if _, active := r.options.ClaimBudget.Snapshot(); active == 0 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("工作已退出但未归还预算")
					}
				}
			}
			if _, active := r.options.ClaimBudget.Snapshot(); active != 0 {
				t.Fatal("工作已退出仍占预算", active)
			}
		})
	}
}

func TestServiceClaimReleaseIOBatch32ReturnsExactBodies(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	envelopes := make([]queue.MessageEnvelope, 31)
	for i := range envelopes {
		envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("async-claim-%d", i)}, Body: []byte(fmt.Sprintf("body-%d", i))}
	}
	proposal, err := r.ProposeBatchAuthorized(ctx, session, queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Envelopes: envelopes}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-proposal.Done:
		if got.Err != nil || len(got.Result.Items) != 31 {
			t.Fatal(got.Err, len(got.Result.Items))
		}
		for _, result := range got.Result.Items {
			if result.Code != queue.CodeApplied {
				t.Fatal(result.Code)
			}
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 32, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := r.ClaimAuthorized(ctx, session, request)
	if err != nil || len(outcome.Deliveries) != 32 {
		t.Fatal("完整领取批次未返回", len(outcome.Deliveries), err)
	}
	seen := make(map[queue.EntryID]struct{})
	for i, delivery := range outcome.Deliveries {
		result := delivery.Result()
		if _, exists := seen[result.EntryID]; exists {
			t.Fatal("重复投递")
		}
		seen[result.EntryID] = struct{}{}
		if result.AppliedPosition.Index != outcome.Result.AppliedPosition.Index || result.AppliedPosition.Ordinal != uint32(i) {
			t.Fatal("领取位置或顺序不一致")
		}
		if i > 0 && string(delivery.Envelope().Body) != string(envelopes[i-1].Body) {
			t.Fatal("领取正文不匹配", i)
		}
		if len(delivery.RawToken()) != 32 {
			t.Fatal("领取令牌长度不符")
		}
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, active := r.options.ClaimBudget.Snapshot(); active != 0 {
		t.Fatal("完整批次结束仍占预算", active)
	}
}

func TestServiceBodyPipelineAllowsOwnerFenceProgress(t *testing.T) {
	for _, stage := range []struct {
		name       string
		point      storage.Point
		occurrence int
	}{
		{"authority", dataReadBeforeAuthorityViewPoint, 1},
		{"load_before_source", "before_service_execution_observation", 1},
		{"load_after_source", "after_service_execution_observation", 1},
		{"release_before_source", "before_service_execution_observation", 2},
		{"release_after_source", "after_service_execution_observation", 2},
	} {
		t.Run(stage.name, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var calls atomic.Int32
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == stage.point && int(calls.Add(1)) == stage.occurrence {
					close(entered)
					<-release
				}
				return nil
			})
			type result struct {
				body []byte
				err  error
			}
			completed := make(chan result, 1)
			go func() {
				body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
				completed <- result{body, err}
			}()
			select {
			case <-entered:
			case got := <-completed:
				t.Fatal("正文阶段未到阻塞边界", got.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			proposal, err := r.proposeServiceFence(progressCtx, serviceFenceInputForTest(2, 2))
			if err != nil {
				t.Fatal("正文阶段阻塞owner", err)
			}
			select {
			case got := <-proposal.Done:
				if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
					t.Fatal("高marker未真实apply", got.Err)
				}
			case <-progressCtx.Done():
				t.Fatal(progressCtx.Err())
			}
			unblock()
			select {
			case got := <-completed:
				if got.err == nil || len(got.body) != 0 {
					t.Fatal("高marker后旧正文仍被释放", len(got.body), got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !r.Status().Enabled {
				t.Fatal("正常拒旧不能禁用Raft")
			}
		})
	}
}

func TestServiceBodyPipelineMissingUsesFreshBarrier(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	var registered atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == dataReadAfterRegisterPoint {
			registered.Add(1)
		}
		return nil
	})
	body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 999}})
	if err == nil || len(body) != 0 || registered.Load() != 1 {
		t.Fatal("缺失正文未经过本次新鲜屏障", len(body), registered.Load(), err)
	}
}

func TestServiceSourceObservationAllowsOwnerAndRejectsStaleControl(t *testing.T) {
	for _, point := range []storage.Point{"before_service_execution_observation", "after_service_execution_observation"} {
		for _, action := range []string{"marker", "lifecycle", "grant", "publish"} {
			t.Run(string(point)+"/"+action, func(t *testing.T) {
				id := runnerIdentity([]uint64{1}, 1)
				target := capabilityWALInput(id).Target
				gate, session := partitionGateFixture(t, target, meta.AuthorityData)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
					if got == point {
						close(entered)
						<-release
					}
					return nil
				})
				type result struct {
					proof DataReadProof
					err   error
				}
				completed := make(chan result, 1)
				go func() {
					proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
					completed <- result{proof, err}
				}()
				select {
				case <-entered:
				case <-completed:
					t.Fatal("未进入受控持久来源观察点")
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
				switch action {
				case "marker":
					proposal, err := r.proposeServiceFence(progressCtx, serviceFenceInputForTest(2, 2))
					if err != nil {
						t.Fatal("持久核查阻塞owner", err)
					}
					select {
					case got := <-proposal.Done:
						if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
							t.Fatal("marker未真实应用", got.Err)
						}
					case <-progressCtx.Done():
						t.Fatal(progressCtx.Err())
					}
				case "grant":
					input := capabilityWALInput(id)
					input.GrantActionID, input.GrantPosition = "grant-2", queue.Position{Index: 4}
					data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceCapability, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: r.directory.RunID(), Sequence: r.sequence.Add(1)}, ServiceCapability: &input})
					if err != nil {
						t.Fatal(err)
					}
					// 受信安装接缝，经真实Raft/WAL应用；不冒充尚未接通的Meta资格RPC。
					if err := r.Read(progressCtx, func(queue.ReadView) error { return r.node.Propose(data) }); err != nil {
						t.Fatal("授权安装被持久核查阻塞", err)
					}
					if err := r.Read(progressCtx, func(queue.ReadView) error {
						caps, err := r.state.ServiceCapabilities()
						if err != nil {
							return err
						}
						if len(caps) != 1 || caps[0].Input.GrantActionID != input.GrantActionID {
							return errors.New("新grant未真实安装")
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				default:
					var proposal Proposal
					var err error
					if action == "lifecycle" {
						proposal, err = r.Propose(progressCtx, queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModeActive}})
					} else {
						command := runnerPublish()
						command.Publish.Envelope.Metadata.MessageID = "ordinary-write-during-observation"
						proposal, err = r.ProposeAuthorized(progressCtx, session, command)
					}
					if err != nil {
						t.Fatal("持久核查阻塞Raft写入", err)
					}
					select {
					case got := <-proposal.Done:
						if got.Err != nil || got.Result.Code != queue.CodeApplied {
							t.Fatal("并发写入未真实应用", got.Err, got.Result.Code)
						}
					case <-progressCtx.Done():
						t.Fatal(progressCtx.Err())
					}
				}
				if err := gate.CheckSession(session); err != nil {
					t.Fatal("凭据应仍有效", err)
				}
				unblock()
				select {
				case got := <-completed:
					if action == "publish" {
						if got.err != nil || got.proof.Value.Task == nil || got.proof.ReadIndex == 0 {
							t.Fatal("普通写入错误地作废来源观察", got.err)
						}
					} else if got.err == nil || got.proof.Value.Task != nil {
						t.Fatal("来源状态变化后旧观察仍放行", got.err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if !r.Status().Enabled {
					t.Fatal("正常作废旧观察不能禁用Raft")
				}
			})
		}
	}
}

func TestServiceSourceObservationGateRevocationAfterCheck(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == storage.Point("after_service_execution_observation") {
			close(entered)
			<-release
		}
		return nil
	})
	completed := make(chan error, 1)
	go func() {
		proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
		if proof.Value.Task != nil {
			completed <- errors.New("Gate撤销后仍释放已通过持久核查的任务")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := revoke(); err != nil {
		t.Fatal(err)
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal("凭据必须仍有效", err)
	}
	unblock()
	select {
	case err := <-completed:
		if !errors.Is(err, auth.ErrAuthorityUnavailable) {
			t.Fatal("持久观察绕过了当前Gate grant", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !r.Status().Enabled {
		t.Fatal("正常撤销不应禁用Raft")
	}
}

func TestServiceSourceObservationVersionExhaustionRejectsWithoutWrap(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	if err := r.Read(ctx, func(queue.ReadView) error { r.serviceReadFenceVersion = ^uint64(0); return nil }); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		// 实际幂等控制帧仍推进Raft；内存验算版本耗尽不允许回绕重用。
		proposal, err := r.Propose(ctx, queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 1, Mode: queue.ModeActive}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-proposal.Done:
			if got.Err != nil || got.Result.Code != queue.CodeAlreadyApplied {
				t.Fatal("幂等围栏未正常应用", got.Err, got.Result.Code)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := r.Read(ctx, func(queue.ReadView) error {
			if r.serviceReadFenceVersion != 0 {
				return errors.New("耗尽的版本重新变为有效")
			}
			execution, err := gate.DataExecution(session, target)
			if err != nil {
				return err
			}
			current, err := r.state.ServiceExecutionCurrent(execution)
			if err != nil {
				return err
			}
			if !current {
				return errors.New("测试要求持久授权仍有效")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
	if !errors.Is(err, auth.ErrAuthorityUnavailable) || proof.Value.Task != nil || !r.Status().Enabled {
		t.Fatal("版本耗尽后未安全拒绝或错误禁用Raft", err)
	}
}

func TestServiceClaimFreshBarrierAndRevokedGrant(t *testing.T) {
	for _, revokeGrant := range []bool{false, true} {
		label := "current"
		if revokeGrant {
			label = "revoked"
		}
		t.Run(label, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
			var registered, authorityViews atomic.Int32
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == dataReadAfterRegisterPoint {
					registered.Add(1)
				}
				if point == claimBeforeAuthorityViewPoint {
					views := authorityViews.Add(1)
					// 首次是接纳前权限刷新；第二次才是已apply后的最终释放。
					if revokeGrant && views == 2 {
						return revoke()
					}
				}
				return nil
			})
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			if authorityViews.Load() != 2 {
				t.Fatal("未到达真实已apply的领取释放路径", authorityViews.Load(), err)
			}
			if revokeGrant {
				if !errors.Is(err, ErrUnknown) || len(outcome.Deliveries) != 0 {
					t.Fatal("DATA grant撤销后仍返回已领取正文或令牌", len(outcome.Deliveries), err)
				}
				if err := gate.CheckSession(session); err != nil {
					t.Fatal("凭据仍须有效以独立验证DATA grant", err)
				}
			} else if err != nil || len(outcome.Deliveries) != 1 || len(outcome.Deliveries[0].Envelope().Body) == 0 {
				t.Fatal("当前服务必须成功返回真实正文", len(outcome.Deliveries), err)
			}
			if registered.Load() != 1 {
				t.Fatal("已apply领取释放未经过本次独立ReadIndex", registered.Load())
			}
			if err := r.Read(ctx, func(view queue.ReadView) error {
				if len(r.claimPending) != 0 || len(r.dataReads) != 0 || len(r.claimReservations) != 0 {
					t.Error("完成后仍有领取或敏感释放在途")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			r.options.ClaimBudget.mu.Lock()
			active := r.options.ClaimBudget.activeBytes
			r.options.ClaimBudget.mu.Unlock()
			if active != 0 || !r.Status().Enabled {
				t.Fatal("正常撤销须释放敏感预算且保持Raft启用", active, r.Status().Enabled)
			}
		})
	}
}

func TestServiceClaimCanceledAtReleaseBarrierKeepsLeaseAndClearsPending(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	var stopClaim context.CancelFunc
	var registered atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == dataReadAfterRegisterPoint {
			registered.Add(1)
			stopClaim()
		}
		return nil
	})
	claimCtx, cancel := context.WithCancel(ctx)
	stopClaim = cancel
	defer cancel()
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := r.ClaimAuthorized(claimCtx, session, request)
	if !errors.Is(err, ErrUnknown) || len(outcome.Deliveries) != 0 || registered.Load() != 1 {
		t.Fatal("已apply领取在释放屏障取消后必须报告未知且不交付", len(outcome.Deliveries), registered.Load(), err)
	}
	var leased int
	if err := r.Read(ctx, func(view queue.ReadView) error {
		if len(r.claimPending) != 0 || len(r.dataReads) != 0 || len(r.claimReservations) != 0 {
			t.Error("取消后未清理领取释放在途")
		}
		return r.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
			if task.State == queue.StateLeased && task.DeliveryCount == 1 && task.LeaseRevision == 1 {
				leased++
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	r.options.ClaimBudget.mu.Lock()
	active := r.options.ClaimBudget.activeBytes
	r.options.ClaimBudget.mu.Unlock()
	if leased != 1 || active != 0 || !r.Status().Enabled {
		t.Fatal("取消不得回滚或重发已提交领取，且必须释放预算", leased, active, r.Status().Enabled)
	}
}

func TestServiceClaimFinalReleaseRejectsAlreadyExpiredLease(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := r.ClaimAuthorized(ctx, session, request)
	if err != nil || len(outcome.Deliveries) != 1 {
		t.Fatal("真实领取未完成", err)
	}
	var task queue.TaskRecord
	if err := r.Read(ctx, func(view queue.ReadView) error {
		task, _ = view.Task(outcome.Deliveries[0].Result().EntryID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	proposal, err := r.Propose(ctx, queue.Command{Kind: queue.CmdExpire, QueueUID: "q", PartitionUID: "p", EntryID: task.ID, Generation: task.Generation, Expire: &queue.ExpireInput{TokenHash: task.ActiveTokenHash, ExpectedRevision: task.LeaseRevision, RetryDelay: time.Second, NextRetryGeneration: 1}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-proposal.Done:
		if got.Err != nil || got.Result.Code != queue.CodeApplied {
			t.Fatal("真实Expire未应用", got.Err, got.Result.Code)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 在实际owner内重建等待中的原投递，独立验证最终释放边界。
	// Expire来自真实Raft/WAL；此处不伪造任务状态或多数派网络响应。
	replies := make(chan ownerReply, 1)
	if err := r.Read(ctx, func(view queue.ReadView) error {
		execution, err := gate.DataExecution(session, target)
		if err != nil {
			return err
		}
		state, err := r.state.Meta()
		if err != nil {
			return err
		}
		status := r.node.Status()
		pc := &pendingClaim{request: ownerRequest{ctx: ctx, reply: replies, session: session, authorized: true}, term: status.Term, session: r.session, epoch: r.runtime.epoch(), lifecycleEpoch: 1, execution: execution, applyIndex: outcome.Result.AppliedPosition.Index}
		raw := outcome.Deliveries[0].RawToken()
		hash := queue.TokenHash(sha256.Sum256(raw))
		clear(raw)
		releaseState, current, err := r.state.ClaimReleaseState([]queue.Result{outcome.Deliveries[0].Result()}, []queue.TokenHash{hash})
		if err != nil {
			return err
		}
		r.deliverClaimOutcome(pc, outcome, state.AppliedIndex, releaseState, current)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-replies:
		if !errors.Is(got.err, ErrUnknown) || len(got.claimOutcome.Deliveries) != 0 {
			t.Fatal("已过期的原投递仍被最终释放", len(got.claimOutcome.Deliveries), got.err)
		}
	default:
		t.Fatal("最终释放没有收敛回复")
	}
	if !r.Status().Enabled {
		t.Fatal("租约正常过期不能禁用Raft")
	}
}

func TestServiceBodyFreshBarrierAndRevokedGrant(t *testing.T) {
	for _, revokeGrant := range []bool{false, true} {
		label := "current"
		if revokeGrant {
			label = "revoked"
		}
		t.Run(label, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
			var registered atomic.Int32
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == dataReadAfterRegisterPoint {
					registered.Add(1)
				}
				return nil
			})
			var revokeErr error
			r.bodyReadReleaseHook = func() {
				if revokeGrant {
					revokeErr = revoke()
				}
			}
			entry := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
			body, err := r.ReadBodyAuthorized(ctx, session, entry)
			if revokeErr != nil {
				t.Fatal(revokeErr)
			}
			if revokeGrant {
				if err == nil || len(body) != 0 {
					t.Fatal("DATA grant撤销后仍释放已读正文", len(body), err)
				}
				if err := gate.CheckSession(session); err != nil {
					t.Fatal("凭据必须仍有效", err)
				}
			} else if err != nil || string(body) != "abc" {
				t.Fatal("当前DATA服务必须取得真实正文", len(body), err)
			}
			if registered.Load() != 1 {
				t.Fatal("正文IO后未登记本次ReadIndex", registered.Load())
			}
			if !revokeGrant {
				proposal, err := r.proposeServiceFence(ctx, serviceFenceInputForTest(2, 2))
				if err != nil {
					t.Fatal(err)
				}
				select {
				case got := <-proposal.Done:
					if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
						t.Fatal("真实更高marker未提交", got.Err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if body, err := r.ReadBodyAuthorized(ctx, session, entry); err == nil || len(body) != 0 {
					t.Fatal("持久marker推进后旧服务仍读正文", len(body), err)
				}
			}
			r.options.ClaimBudget.mu.Lock()
			active := r.options.ClaimBudget.activeBytes
			r.options.ClaimBudget.mu.Unlock()
			if active != 0 || !r.Status().Enabled {
				t.Fatal("正常收敛不得遗留敏感预算或禁用Raft", active, r.Status().Enabled)
			}
		})
	}
}

func TestServiceBodyRefusesExistenceWithoutInspect(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session, _ := partitionGateProjectionFixture(t, target, meta.AuthorityData, false)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	for _, index := range []uint64{4, 999} {
		body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: index}})
		if !errors.Is(err, auth.ErrPermissionDenied) || len(body) != 0 {
			t.Fatal("无inspect权限不能区分存在与缺失的任务", index, len(body), err)
		}
	}
}

func TestServiceBodyCancellationAndBudget(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		label := "budget_exhausted"
		if canceled {
			label = "canceled_at_barrier"
		}
		t.Run(label, func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			var stopRead context.CancelFunc
			var registered atomic.Int32
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
				if point == dataReadAfterRegisterPoint {
					registered.Add(1)
					stopRead()
				}
				return nil
			})
			readCtx, cancel := context.WithCancel(ctx)
			stopRead = cancel
			defer cancel()
			if !canceled {
				if !r.options.ClaimBudget.acquireBytes(maxActiveClaimBytes) {
					t.Fatal("测试未占满共享敏感预算")
				}
				defer r.options.ClaimBudget.releaseBytes(maxActiveClaimBytes)
			}
			body, err := r.ReadBodyAuthorized(readCtx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
			if len(body) != 0 || canceled && !errors.Is(err, context.Canceled) || !canceled && !errors.Is(err, ErrNotAdmitted) {
				t.Fatal("预算耗尽或取消不得返回正文", len(body), err)
			}
			if err := r.Read(ctx, func(queue.ReadView) error {
				if len(r.dataReads) != 0 {
					t.Error("正文取消后仍有敏感读取在途")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			r.options.ClaimBudget.mu.Lock()
			active := r.options.ClaimBudget.activeBytes
			r.options.ClaimBudget.mu.Unlock()
			if canceled && (registered.Load() != 1 || active != 0) || !canceled && (registered.Load() != 0 || active != maxActiveClaimBytes) || !r.Status().Enabled {
				t.Fatal("正文预算或屏障占位未正确收敛", registered.Load(), active, r.Status().Enabled)
			}
		})
	}
}

func TestServiceBodyIOAllowsOwnerFenceProgress(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	// 真实正文读取结束后阻塞工作路径；它仍持有资源直到返回owner。
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	type result struct {
		body []byte
		err  error
	}
	completed := make(chan result, 1)
	go func() {
		body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
		completed <- result{body, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	progressCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	proposal, err := r.proposeServiceFence(progressCtx, serviceFenceInputForTest(2, 2))
	if err != nil {
		t.Fatal("正文IO工作阻塞了owner，无法提交更高marker", err)
	}
	select {
	case got := <-proposal.Done:
		if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
			t.Fatal("正文IO期间marker未真实应用", got.Err, got.Result.Code)
		}
	case <-progressCtx.Done():
		t.Fatal("正文IO阻塞了Raft apply", progressCtx.Err())
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal("测试要求旧Gate凭据仍有效", err)
	}
	unblock()
	select {
	case got := <-completed:
		if got.err == nil || len(got.body) != 0 {
			t.Fatal("IO期间持久marker前进后仍交付旧正文", len(got.body), got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !r.Status().Enabled {
		t.Fatal("正常高marker拒绝不能禁用Raft")
	}
}

func TestServiceBodyIOCloseRetainsDirectoryUntilActualExit(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	completed := make(chan error, 1)
	go func() {
		body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
		if len(body) != 0 {
			completed <- errors.New("关闭期间仍返回正文")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closeCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := r.Close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("IO未退出时Close不能宣称已完成", err)
	}
	other, err := storage.OpenDirectory(r.options.DataDir, id)
	if err == nil {
		_ = other.Close()
		t.Fatal("IO未退出就释放了目录独占锁")
	}
	select {
	case err := <-completed:
		t.Fatal("IO未退出就完成了敏感读取", err)
	default:
	}
	unblock()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; !errors.Is(err, ErrStopped) {
		t.Fatal("关闭后的迟到IO必须拒绝释放", err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
		t.Fatal("真实退出后预算未释放", bytes)
	}
	other, err = storage.OpenDirectory(r.options.DataDir, id)
	if err != nil {
		t.Fatal("真实退出后未释放目录锁", err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestServiceBodyIOCancellationKeepsBudgetUntilActualExit(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	completed := make(chan error, 1)
	go func() {
		body, err := r.ReadBodyAuthorized(readCtx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
		if len(body) != 0 {
			completed <- errors.New("取消后返回正文")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-completed; !errors.Is(err, context.Canceled) {
		t.Fatal("取消后返回错误不正确", err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes == 0 {
		t.Fatal("IO未退出就提前释放敏感预算")
	}
	progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if err := r.Tick(progressCtx); err != nil {
		t.Fatal("取消中的正文IO阻塞了owner", err)
	}
	unblock()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, bytes := r.options.ClaimBudget.Snapshot(); bytes == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("IO真实退出后预算未收敛")
}

func TestServiceBodyIONodeSlotsStayReservedAfterCancellation(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	budget := r.options.ClaimBudget
	for i := 0; i < dataReadCapacity-1; i++ {
		if !budget.acquireReader() {
			t.Fatal("无法预占节点IO槽")
		}
		defer budget.releaseReader()
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var blocked atomic.Bool
	r.bodyReadReleaseHook = func() {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	completed := make(chan error, 1)
	entry := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}
	go func() { _, err := r.ReadBodyAuthorized(readCtx, session, entry); completed <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-completed; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if body, err := r.ReadBodyAuthorized(ctx, session, entry); !errors.Is(err, ErrNotAdmitted) || len(body) != 0 {
		t.Fatal("取消尚未退出的worker被提前复用IO槽", len(body), err)
	}
	unblock()
	deadline := time.Now().Add(time.Second)
	for {
		serviceReaderBudget.Lock()
		readers := serviceReaderBudget.active[budget]
		serviceReaderBudget.Unlock()
		if readers == dataReadCapacity-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("实际退出后未释放节点IO槽", readers)
		}
		time.Sleep(time.Millisecond)
	}
	if body, err := r.ReadBodyAuthorized(ctx, session, entry); err != nil || string(body) != "abc" {
		t.Fatal("真实退出后的槽不能再次使用", len(body), err)
	}
}

func TestServiceBodyIOWatchdogWaitsForActualExit(t *testing.T) {
	testServiceIOWatchdogWaitsForActualExit(t, false)
}

func TestServiceQueryIOWatchdogWaitsForActualExit(t *testing.T) {
	testServiceIOWatchdogWaitsForActualExit(t, true)
}

func TestServiceClaimAdmissionIOWatchdogWaitsForActualExit(t *testing.T) {
	for _, point := range []storage.Point{claimBeforeAuthorityViewPoint, claimBeforeCandidatesPoint, claimBeforeBodyReadPoint} {
		t.Run(string(point), func(t *testing.T) { testServiceIOWatchdogWaitsForActualExit(t, false, point) })
	}
}

func testServiceIOWatchdogWaitsForActualExit(t *testing.T, queryRead bool, claimPoint ...storage.Point) {
	t.Helper()
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	clock := &testMonoClock{}
	entered, release := make(chan struct{}), make(chan struct{})
	r, err := Open(Options{DataDir: root, Identity: id, PlacementEpoch: 1, DataTarget: target, AuthGate: gate, Clock: clock, ManualTicks: true, TickInterval: time.Millisecond, ElectionTick: 3, HeartbeatTick: 1, Hook: func(point storage.Point) error {
		if len(claimPoint) != 0 && point == claimPoint[0] {
			close(entered)
			<-release
		}
		if queryRead && point == dataReadBeforeQueryPoint {
			close(entered)
			<-release
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer func() {
		unblock()
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	completed := make(chan error, 1)
	go func() {
		if len(claimPoint) != 0 {
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				completed <- err
				return
			}
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			if len(outcome.Deliveries) != 0 {
				completed <- errors.New("watchdog停用后仍返回领取")
				return
			}
			completed <- err
			return
		}
		if queryRead {
			proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
			if proof.Value.Task != nil {
				completed <- errors.New("watchdog停用后仍返回任务")
				return
			}
			completed <- err
			return
		}
		body, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
		if len(body) != 0 {
			completed <- errors.New("watchdog停用后仍返回正文")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var queued chan error
	if len(claimPoint) != 0 {
		queued = make(chan error, 1)
		go func() {
			request, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
			if err != nil {
				queued <- err
				return
			}
			outcome, err := r.ClaimAuthorized(ctx, session, request)
			if len(outcome.Deliveries) != 0 {
				queued <- errors.New("停用后仍交付排队领取")
				return
			}
			queued <- err
		}()
		for {
			count := 0
			if err := r.Read(ctx, func(queue.ReadView) error { count = len(r.claimWaiters); return nil }); err != nil {
				t.Fatal(err)
			}
			if count == 2 {
				break
			}
			select {
			case <-time.After(time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	clock.tick.Store(int64(11 * time.Millisecond))
	deadline := time.Now().Add(time.Second)
	for r.Status().Enabled && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if r.Status().Enabled {
		t.Fatal("异步原生工作超过stallLimit仍未停用")
	}
	if queued != nil {
		select {
		case err := <-queued:
			if !errors.Is(err, ErrStopped) {
				t.Fatal("未接纳排队请求未立即收敛", err)
			}
		case <-time.After(300 * time.Millisecond):
			t.Fatal("watchdog停用后未通知排队领取")
		}
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes == 0 {
		t.Fatal("watchdog把停用误当真实退出")
	}
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("worker未退出就完成Close", err)
	}
	select {
	case err := <-completed:
		t.Fatal("worker未退出就释放敏感读取", err)
	default:
	}
	unblock()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; !errors.Is(err, ErrStopped) {
		t.Fatal("停用后的迟到IO未收敛", err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
		t.Fatal("真实退出后预算未收敛", bytes)
	}
}

func TestServiceBodyIORejectsSnapshotSwitchBeforeRawNodeStep(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	completed := make(chan error, 1)
	go func() {
		_, err := r.ReadBodyAuthorized(ctx, session, queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}})
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before := r.Status()
	message := raftpb.Message{Type: raftpb.MsgSnap, From: 2, To: 1, Term: before.Term + 1, Snapshot: &raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: before.Applied + 100, Term: before.Term + 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}}
	// received-snapshot的内部owner接纳边界；不冒充完整网络快照传输。
	_, err := r.call(ownerRequest{kind: requestStep, ctx: ctx, message: &message})
	if !errors.Is(err, ErrNotAdmitted) {
		t.Fatal("IO活动期间快照进入了RawNode", err)
	}
	after := r.Status()
	if after.Epoch != before.Epoch || after.Term != before.Term || after.Applied != before.Applied || !after.Enabled {
		t.Fatal("快照忙拒绝改变了实际副本状态")
	}
	unblock()
	if err := <-completed; err != nil {
		t.Fatal("正常忙拒绝不应破坏原正文读取", err)
	}
}

func TestServiceQueryIOAllowsOwnerFenceProgress(t *testing.T) {
	for _, point := range []storage.Point{dataReadBeforeAuthorityViewPoint, dataReadBeforeQueryPoint, dataReadBeforeServiceReleasePoint} {
		t.Run(string(point), func(t *testing.T) {
			id := runnerIdentity([]uint64{1}, 1)
			target := capabilityWALInput(id).Target
			gate, session := partitionGateFixture(t, target, meta.AuthorityData)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(got storage.Point) error {
				if got == point {
					close(entered)
					<-release
				}
				return nil
			})
			type result struct {
				proof DataReadProof
				err   error
			}
			completed := make(chan result, 1)
			go func() {
				proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
				completed <- result{proof, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			proposal, err := r.proposeServiceFence(progressCtx, serviceFenceInputForTest(2, 2))
			if err != nil {
				t.Fatal("查询IO阻塞owner，不能提交更高marker", err)
			}
			select {
			case got := <-proposal.Done:
				if got.Err != nil || got.Result.Code != queue.ServiceFenceApplied {
					t.Fatal("查询IO期间marker未真实apply", got.Err)
				}
			case <-progressCtx.Done():
				t.Fatal(progressCtx.Err())
			}
			if err := gate.CheckSession(session); err != nil {
				t.Fatal("旧凭据应仍有效", err)
			}
			unblock()
			select {
			case got := <-completed:
				if got.err == nil || got.proof.Value.Task != nil {
					t.Fatal("更高marker后仍释放异步查询结果", got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !r.Status().Enabled {
				t.Fatal("正常拒旧不能禁用Raft")
			}
		})
	}
}

func TestServiceQueryIOCancellationWaitsForActualExit(t *testing.T) {
	for _, phase := range []storage.Point{dataReadBeforeAuthorityViewPoint, dataReadBeforeQueryPoint} {
		t.Run(string(phase), func(t *testing.T) { testServiceQueryIOCancellationWaitsForActualExit(t, phase) })
	}
}

func testServiceQueryIOCancellationWaitsForActualExit(t *testing.T, phase storage.Point) {
	t.Helper()
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == phase {
			close(entered)
			<-release
		}
		return nil
	})
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	completed := make(chan error, 1)
	go func() {
		proof, err := r.ReadDataAuthorized(readCtx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
		if proof.Value.Task != nil {
			completed <- errors.New("取消后仍返回任务")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-completed:
		t.Fatal("工作未退出就回复查询", err)
	case <-time.After(20 * time.Millisecond):
	}
	progressCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if err := r.Tick(progressCtx); err != nil {
		t.Fatal("取消中的查询IO阻塞owner", err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes == 0 {
		t.Fatal("查询IO缺少仍在使用的工作预算")
	}
	unblock()
	select {
	case err := <-completed:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("实际退出后取消没有收敛", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
		t.Fatal("查询退出后预算仍占用", bytes)
	}
}

func TestServiceQueryIOCloseRetainsDirectoryUntilActualExit(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == dataReadBeforeServiceReleasePoint {
			close(entered)
			<-release
		}
		return nil
	})
	completed := make(chan error, 1)
	go func() {
		proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
		if proof.Value.Task != nil {
			completed <- errors.New("关闭后仍返回已查出的任务")
			return
		}
		completed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("查询工作未退出就完成关闭", err)
	}
	other, err := storage.OpenDirectory(r.options.DataDir, id)
	if err == nil {
		_ = other.Close()
		t.Fatal("查询工作未退出就释放目录锁")
	}
	select {
	case err := <-completed:
		t.Fatal("查询工作未退出就回复", err)
	default:
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes == 0 {
		t.Fatal("查询工作未退出就释放预算")
	}
	unblock()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; !errors.Is(err, ErrStopped) {
		t.Fatal("关闭后的查询结果未丢弃", err)
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
		t.Fatal("查询退出后仍占预算", bytes)
	}
	other, err = storage.OpenDirectory(r.options.DataDir, id)
	if err != nil {
		t.Fatal("查询真实退出后目录仍被占用", err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestServiceQueryIOBudgetRejectsBeforeStorage(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	var entered atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint {
			entered.Add(1)
		}
		return nil
	})
	if !r.options.ClaimBudget.acquireBytes(maxActiveClaimBytes) {
		t.Fatal("未占满共享字节预算")
	}
	defer r.options.ClaimBudget.releaseBytes(maxActiveClaimBytes)
	proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
	if !errors.Is(err, ErrNotAdmitted) || proof.Value.Task != nil || entered.Load() != 0 {
		t.Fatal("预算耗尽时仍启动查询事务", err, entered.Load())
	}
	serviceReaderBudget.Lock()
	readers := serviceReaderBudget.active[r.options.ClaimBudget]
	serviceReaderBudget.Unlock()
	if readers != 0 || !r.Status().Enabled {
		t.Fatal("接纳拒绝泄漏reader槽或禁用Raft", readers)
	}
}

func TestServiceQueryIOChecksPermissionBeforeTaskLookup(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session, _ := partitionGateProjectionFixture(t, target, meta.AuthorityData, false)
	var queried atomic.Int32
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil, func(point storage.Point) error {
		if point == dataReadBeforeQueryPoint {
			queried.Add(1)
		}
		return nil
	})
	for _, index := range []uint64{4, 999} {
		proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: index}}})
		if !errors.Is(err, auth.ErrPermissionDenied) || proof.Value.Task != nil {
			t.Fatal("异步入场绕过inspect或泄露任务存在性", index, err)
		}
	}
	if queried.Load() != 0 {
		t.Fatal("拒权前打开了任务查询事务", queried.Load())
	}
	if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
		// 读完成回复与owner的defer同属一次短处理，先同步到下一owner安全点。
		if err := r.Read(ctx, func(queue.ReadView) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if _, bytes := r.options.ClaimBudget.Snapshot(); bytes != 0 {
			t.Fatal("拒权后工作预算未释放", bytes)
		}
	}
}

func TestServiceQueryIOLateRF3ResultCannotCrossLeaderTerm(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	hooks := make(map[uint64]storage.Hook)
	for _, id := range []uint64{1, 2, 3} {
		hooks[id] = func(point storage.Point) error {
			if point == dataReadBeforeQueryPoint {
				enteredOnce.Do(func() { close(entered); <-release })
			}
			return nil
		}
	}
	h := newHarnessWithHooks(t, []uint64{1, 2, 3}, hooks)
	defer h.close(t)
	defer unblock()
	leader := h.leader(t)
	before := leader.Status()
	type result struct {
		proof DataReadProof
		err   error
	}
	completed := make(chan result, 1)
	go func() {
		proof, err := leader.ReadData(h.ctx, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 999}}})
		completed <- result{proof, err}
	}()
	for {
		h.pump(t)
		select {
		case <-entered:
			goto blocked
		case <-h.ctx.Done():
			t.Fatal(h.ctx.Err())
		default:
			time.Sleep(time.Millisecond)
		}
	}
blocked:
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(id, leader.identity.ReplicaID, false)
			h.setLink(leader.identity.ReplicaID, id, false)
		}
	}
	var successor *Runner
	for _, id := range []uint64{1, 2, 3} {
		if id != leader.identity.ReplicaID {
			successor = h.nodes[id]
			break
		}
	}
	if err := successor.Campaign(h.ctx); err != nil {
		t.Fatal(err)
	}
	// 切断旧leader后需真实推进其余成员的租约/选举时钟，单次Campaign不保证立即当选。
	electionDeadline := time.Now().Add(3 * time.Second)
	for {
		for id, node := range h.nodes {
			if id != leader.identity.ReplicaID {
				if err := node.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.pump(t)
		for id, node := range h.nodes {
			if id != leader.identity.ReplicaID && node.Status().Leader && node.Status().Term > before.Term {
				successor = node
				goto elected
			}
		}
		if time.Now().After(electionDeadline) {
			t.Fatal("其余真实RF3成员未完成换主")
		}
		time.Sleep(time.Millisecond)
	}
elected:
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(id, leader.identity.ReplicaID, true)
			h.setLink(leader.identity.ReplicaID, id, true)
		}
	}
	observeDeadline := time.Now().Add(3 * time.Second)
	for {
		if err := successor.Tick(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.pump(t)
		status := leader.Status()
		if !status.Leader && status.Term > before.Term && status.Enabled {
			break
		}
		if time.Now().After(observeDeadline) {
			t.Fatal("旧leader未观察真实新任期", status.Term)
		}
		time.Sleep(time.Millisecond)
	}
	unblock()
	select {
	case got := <-completed:
		if !errors.Is(got.err, ErrNotLeader) || got.proof.ReadIndex != 0 || got.proof.Value.Task != nil {
			t.Fatal("旧任期查询结果被重新发布", got.err, got.proof.ReadIndex)
		}
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
}

func TestServiceReadEventualUsesDistinctFreshReadIndex(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	var registered atomic.Int32
	r, err := Open(Options{DataDir: root, Identity: id, PlacementEpoch: 1, DataTarget: target, AuthGate: gate, ManualTicks: true, Hook: func(point storage.Point) error {
		if point == dataReadAfterRegisterPoint {
			registered.Add(1)
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	q := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}}
	var previous [16]byte
	for i := int32(1); i <= 2; i++ {
		proof, err := r.ReadDataAuthorized(ctx, session, q)
		if err != nil {
			t.Fatal(err)
		}
		if proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.Value.Task == nil || registered.Load() != i || proof.RequestID == previous {
			t.Fatal("敏感Eventual查询未经过本次独立ReadIndex", proof.ReadIndex, registered.Load())
		}
		if proof.Consistency != q.Consistency {
			t.Fatal("请求的一致性标签不能被悄悄改写")
		}
		previous = proof.RequestID
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal(err)
	}
	higher := serviceFenceInputForTest(2, 2)
	p, err := r.proposeServiceFence(ctx, higher)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-p.Done:
		if result.Err != nil || result.Result.Code != queue.ServiceFenceApplied {
			t.Fatal(result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal("旧Gate本地仍须有效才能验证持久围栏", err)
	}
	proof, err := r.ReadDataAuthorized(ctx, session, q)
	if err == nil || proof.Value.Task != nil {
		t.Fatal("更高持久marker后旧服务仍释放敏感结果", err)
	}
	if !r.Status().Enabled {
		t.Fatal("正常旧代拒绝不应禁用Raft")
	}
}

func TestServiceReadEventualCannotUseOldQuorumAfterRF3Isolation(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	leader := h.leader(t)
	q := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 999}}}
	type result struct {
		proof DataReadProof
		err   error
	}
	completed := make(chan result, 1)
	go func() { proof, err := leader.ReadData(h.ctx, q); completed <- result{proof, err} }()
	for {
		h.pump(t)
		select {
		case got := <-completed:
			if got.err != nil || got.proof.ReadIndex == 0 {
				t.Fatal("真实多数派初始屏障失败", got.err)
			}
			goto isolated
		case <-h.ctx.Done():
			t.Fatal(h.ctx.Err())
		default:
			time.Sleep(time.Millisecond)
		}
	}
isolated:
	// 查询回复可先于发布状态；同步到下一owner安全点后再检查观测。
	if err := leader.Read(h.ctx, func(queue.ReadView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if !leader.Status().QuorumKnown {
		t.Fatal("夹具必须先有真实近期quorum观测")
	}
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(id, leader.identity.ReplicaID, false)
			h.setLink(leader.identity.ReplicaID, id, false)
		}
	}
	q.Consistency = dataquery.ConsistencyEventual
	ctx, cancel := context.WithTimeout(h.ctx, 200*time.Millisecond)
	defer cancel()
	proof, err := leader.ReadData(ctx, q)
	if !errors.Is(err, context.DeadlineExceeded) || proof.Value.Task != nil {
		t.Fatal("隔离后的敏感Eventual查询借旧quorum释放了结果", err)
	}
	if !leader.Status().Enabled {
		t.Fatal("无quorum读取取消不应禁用Raft")
	}
	status, err := leader.ReadData(h.ctx, dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual})
	if err != nil || status.ReadIndex != 0 || status.Value.Task != nil {
		t.Fatal("不含任务内容的本地状态摘要不应依赖quorum", err)
	}
}

func TestServiceReadRevokedGrantDropsAlreadyQueriedResult(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session, revoke := partitionGateProjectionFixture(t, target, meta.AuthorityData)
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	entered, released := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(released) }) }
	r, err := Open(Options{DataDir: root, Identity: id, PlacementEpoch: 1, DataTarget: target, AuthGate: gate, ManualTicks: true, Hook: func(point storage.Point) error {
		if point == dataReadBeforeServiceReleasePoint {
			close(entered)
			<-released
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer func() { unblock(); r.Close(ctx) }()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	type result struct {
		proof DataReadProof
		err   error
	}
	completed := make(chan result, 1)
	go func() {
		proof, err := r.ReadDataAuthorized(ctx, session, dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 4}}})
		completed <- result{proof, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := revoke(); err != nil {
		t.Fatal(err)
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatal("凭据必须仍有效", err)
	}
	unblock()
	select {
	case got := <-completed:
		if got.err == nil || got.proof.Value.Task != nil {
			t.Fatal("捕获后grant撤销仍释放了敏感结果", got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !r.Status().Enabled {
		t.Fatal("grant正常撤销不应禁用Raft")
	}
}
