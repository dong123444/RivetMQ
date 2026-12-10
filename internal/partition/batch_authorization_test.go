package partition

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func installBatchTestPolicy(t *testing.T, r *Runner, policy queue.TaskPolicySnapshot) {
	t.Helper()
	request, err := r.BeginPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.InstallPolicy(context.Background(), request, PolicyProof{
		Scope: request.Scope(), DefinitionRevision: 2, Policy: policy, MetaIndex: 4,
		RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession(),
	}); err != nil {
		t.Fatal(err)
	}
}

func closeBatchTestRunner(t *testing.T, r *Runner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Errorf("关闭批次测试runner：%v", err)
	}
}

func TestProposeBatchAuthorizedUsesCachedPolicyInsteadOfCallerPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	wanted := queue.DefaultTaskPolicy(3)
	installBatchTestPolicy(t, r, wanted)
	command := testBatchPublish("policy-a", "policy-b")
	command.Publish.Policy = queue.DefaultTaskPolicy(1)
	proposal, err := r.ProposeBatchAuthorized(ctx, session, command)
	if err != nil {
		t.Fatal(err)
	}
	var outcome BatchOutcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("authorized PublishBatch 未完成")
	}
	if outcome.Err != nil || len(outcome.Result.Items) != 2 {
		t.Fatalf("authorized PublishBatch 未完整提交：%+v", outcome)
	}
	seen := 0
	wantIDs := map[queue.EntryID]struct{}{
		outcome.Result.Items[0].EntryID: {},
		outcome.Result.Items[1].EntryID: {},
	}
	if err := r.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		if _, ok := wantIDs[task.ID]; ok {
			seen++
			if task.Policy != wanted {
				t.Errorf("任务未使用Meta缓存策略：got=%+v want=%+v", task.Policy, wanted)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != 2 {
		t.Fatalf("应物化两项任务，实际为%d", seen)
	}
}

func TestBatchAuthorizationRevocationAndPolicyExpiryAtOwnerAppend(t *testing.T) {
	for _, test := range []struct {
		name         string
		revoke       bool
		expireAuth   bool
		expirePolicy bool
	}{
		{name: "撤销Auth proof", revoke: true},
		{name: "Auth proof在inbox后TTL过期", expireAuth: true},
		{name: "策略候选过期", expirePolicy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate, session, revoke := authorizationFixture(t)
			r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
			if err != nil {
				t.Fatal(err)
			}
			defer closeBatchTestRunner(t, r)
			if err := r.Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			installBatchTestPolicy(t, r, queue.DefaultTaskPolicy(2))
			before, err := r.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			readDone := make(chan error, 1)
			go func() { readDone <- r.Read(ctx, func(queue.ReadView) error { close(entered); <-release; return nil }) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("owner 未进入阻塞读取")
			}
			if test.expireAuth {
				if err := gate.CheckSession(session); err != nil {
					close(release)
					t.Fatalf("Auth proof在入队前已过期，无法验证inbox后TTL边界：%v", err)
				}
			}
			result := make(chan error, 1)
			go func() {
				command := testBatchPublish("gate-inbox-a", "gate-inbox-b")
				_, proposeErr := r.ProposeBatchAuthorized(ctx, session, command)
				result <- proposeErr
			}()
			deadline := time.Now().Add(2 * time.Second)
			for len(r.inbox) == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if len(r.inbox) != 1 {
				close(release)
				t.Fatalf("批次未进入真实owner inbox：queued=%d", len(r.inbox))
			}
			if test.revoke {
				revoke()
			} else if test.expireAuth {
				timer := time.NewTimer(auth.DefaultLimits().TTL + 20*time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					close(release)
					t.Fatal("等待Auth proof TTL过期超时")
				}
			} else if test.expirePolicy {
				r.policyGate.mu.Lock()
				r.policyGate.installed.expires = time.Now().Add(-time.Second)
				r.policyGate.mu.Unlock()
			}
			close(release)
			if err := <-readDone; err != nil {
				t.Fatal(err)
			}
			proposeErr := <-result
			if proposeErr == nil {
				t.Fatal("追加点撤权或策略过期后仍接纳了批次")
			}
			after, err := r.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			if after != before || r.batchPendingBytes != 0 || r.Status().PendingProposals != 0 {
				t.Fatalf("append前拒绝仍增长日志或预算：err=%v last=%d before=%d bytes=%d status=%+v", proposeErr, after, before, r.batchPendingBytes, r.Status())
			}
			foundTask := false
			if err := r.state.VisitTasks(func(queue.TaskRecord, storage.BodyRef) error { foundTask = true; return nil }); err != nil {
				t.Fatal(err)
			}
			if foundTask {
				t.Fatal("拒绝前正文/任务仍被物化")
			}
		})
	}
}

func TestBatchCreationGateRejectsAfterInboxWithoutWALOrBodyGrowth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rejected := errors.New("创建证明过期")
	creation := &testCreationGate{entered: make(chan struct{}), release: make(chan struct{}), reject: rejected}
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, CreationGate: creation, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	installBatchTestPolicy(t, r, queue.DefaultTaskPolicy(2))
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, proposeErr := r.ProposeBatchAuthorized(ctx, session, testBatchPublish("creation-a", "creation-b"))
		result <- proposeErr
	}()
	select {
	case <-creation.entered:
	case <-ctx.Done():
		t.Fatal("批次未在真实 RawNode append 点进入 CreationGate")
	}
	if after, _ := r.memory.LastIndex(); after != before {
		close(creation.release)
		t.Fatal("CreationGate结束前Raft日志已追加")
	}
	close(creation.release)
	if err := <-result; !errors.Is(err, rejected) {
		t.Fatalf("过期创建证明没有阻断追加：%v", err)
	}
	if after, _ := r.memory.LastIndex(); after != before || r.batchPendingBytes != 0 {
		t.Fatalf("拒绝的批次增长了日志或预算：last=%d before=%d bytes=%d", after, before, r.batchPendingBytes)
	}
	foundTask := false
	if err := r.state.VisitTasks(func(queue.TaskRecord, storage.BodyRef) error { foundTask = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if foundTask {
		t.Fatal("CreationGate拒绝前任务已物化")
	}
}

func TestBatchContextCancellationWaitsForOwnerInboxSafePoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBatchTestRunner(t, r)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	installBatchTestPolicy(t, r, queue.DefaultTaskPolicy(2))
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }
	readDone := make(chan error, 1)
	go func() { readDone <- r.Read(ctx, func(queue.ReadView) error { close(entered); <-release; return nil }) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("owner 未进入阻塞读取")
	}
	requestCtx, cancelRequest := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() {
		_, proposeErr := r.ProposeBatchAuthorized(requestCtx, session, testBatchPublish("cancel-inbox"))
		result <- proposeErr
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(r.inbox) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(r.inbox) != 1 {
		cancelRequest()
		unlock()
		t.Fatalf("批次未排入owner inbox：%d", len(r.inbox))
	}
	cancelRequest()
	select {
	case err := <-result:
		unlock()
		t.Fatalf("ctx取消后owner仍在受阻时过早注销：%v", err)
	case <-time.After(20 * time.Millisecond):
	}
	unlock()
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	if err := <-result; err == nil {
		t.Fatal("owner安全点未观察到取消")
	}
	if after, _ := r.memory.LastIndex(); after != before || r.batchPendingBytes != 0 || r.Status().PendingProposals != 0 {
		t.Fatalf("取消请求接纳前改变了日志或预算：last=%d before=%d bytes=%d status=%+v", after, before, r.batchPendingBytes, r.Status())
	}
}

func TestBatchCloseTimeoutKeepsGuardUntilNativeIOReturns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }
	var armed bool
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate, Hook: func(point storage.Point) error {
		if armed && point == storage.AfterDBCommit {
			close(entered)
			<-release
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	closeDone := false
	defer func() {
		if !closeDone {
			unlock()
			closeBatchTestRunner(t, r)
		}
	}()
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	installBatchTestPolicy(t, r, queue.DefaultTaskPolicy(2))
	armed = true
	type proposalAnswer struct {
		proposal BatchProposal
		err      error
	}
	proposalResult := make(chan proposalAnswer, 1)
	go func() {
		proposal, proposeErr := r.ProposeBatchAuthorized(ctx, session, testBatchPublish("close-native-io"))
		proposalResult <- proposalAnswer{proposal: proposal, err: proposeErr}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("批次未停在DB commit后的真实owner I/O边界")
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := r.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		stop()
		t.Fatalf("Close在native I/O结束前未超时保留guard：%v", err)
	}
	stop()
	select {
	case answer := <-proposalResult:
		t.Fatalf("native I/O仍阻塞时提议调用提前返回：%+v", answer)
	default:
	}
	if d, err := storage.OpenDirectory(r.options.DataDir, r.identity); err == nil {
		_ = d.Close()
		t.Fatal("owner I/O尚未真实退出时释放了目录guard")
	}
	unlock()
	answer := <-proposalResult
	proposal := answer.proposal
	if answer.err == nil || !errors.Is(answer.err, ErrUnknown) || proposal.Done == nil {
		t.Fatalf("DB commit后Close应返回携带UNKNOWN的批次提议：proposal=%+v err=%v", proposal, answer.err)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closeDone = true
	select {
	case outcome := <-proposal.Done:
		if !errors.Is(outcome.Err, ErrUnknown) {
			t.Fatalf("Close安全点应以UNKNOWN完成批次：%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("真实I/O结束后没有完成批次UNKNOWN")
	}
}
