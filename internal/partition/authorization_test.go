package partition

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func authorizationFixture(t *testing.T, includeInspect ...bool) (*auth.Gate, auth.Session, func()) {
	t.Helper()
	permissions := []meta.Permission{meta.PermissionQueuePublish, meta.PermissionQueueConsume}
	if len(includeInspect) == 0 || includeInspect[0] {
		permissions = append(permissions, meta.PermissionQueueInspect)
	}
	return authorizationFixtureWithPermissions(t, nil, permissions)
}

func authorizationFixtureWithPermissions(t *testing.T, clock *mutableAuthClock, permissions []meta.Permission) (*auth.Gate, auth.Session, func()) {
	t.Helper()
	identity := auth.InstanceIdentity{ClusterUID: "c", MetaGroupUID: "meta", Use: meta.AuthorityData, Instance: meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}}
	identity.PublicKey[0] = 2
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "claim-1", Position: queue.Position{Index: 1}}
	generated, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	raw := generated.Reveal()
	defer generated.Discard()
	grants := make([]meta.Grant, 0, len(permissions))
	for _, permission := range permissions {
		grants = append(grants, meta.Grant{Permission: permission, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "c", QueueUID: "q"}})
	}
	role := meta.RoleRecord{ID: "writer", Revision: 1, Grants: grants}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	credential := meta.CredentialRecord{ID: meta.KeyID(generated.ID()), SecretHash: generated.Hash(), Principal: "writer", Roles: []meta.RoleID{"writer"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	now := time.Now
	if clock != nil {
		now = clock.Now
	}
	gate, err := auth.NewGate(identity, auth.DefaultLimits(), now)
	if err != nil {
		t.Fatal(err)
	}
	install := func(status meta.CredentialStatus, epoch uint64, withGrant bool) {
		t.Helper()
		credential.Status = status
		credential.SecurityEpoch = epoch
		securityDigest, digestErr := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
		if digestErr != nil {
			t.Fatal(digestErr)
		}
		request, beginErr := gate.BeginProof([]queue.QueueUID{"q"})
		if beginErr != nil {
			t.Fatal(beginErr)
		}
		target := capabilityWALInput(runnerIdentity([]uint64{1}, 1)).Target
		proofIndex := max(uint64(3), epoch+2)
		snapshot := auth.Snapshot{Claim: identity.Claim, Use: meta.AuthorityData, ClusterUID: "c", Security: meta.SecurityState{Initialized: true, Epoch: epoch, Digest: securityDigest},
			Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role},
			Instance:       meta.ServiceInstanceRecord{ClusterUID: "c", ID: identity.Instance, PublicKey: identity.PublicKey, RegisteredPosition: queue.Position{Index: 2}},
			ServiceSession: &meta.ServiceSessionRecord{ClusterUID: "c", NodeUID: identity.Instance.NodeUID, Epoch: 1, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: identity.Claim.ActionID, ClaimPosition: identity.Claim.Position},
			Resources:      []auth.AuthResource{{QueueUID: "q", Found: true, LifecycleEpoch: 1, Mode: queue.ModeActive, OwnerGroups: []queue.OwnerGroupUID{"g"}, Bindings: []auth.OwnerBinding{{PartitionUID: "p", OwnerGroupUID: "g"}}}}}
		if withGrant {
			grant := meta.ServiceDataGrant{Claim: identity.Claim, ActionID: "grant-1", Position: queue.Position{Index: 3}, SecurityEpoch: epoch, SecurityDigest: securityDigest, Targets: []queue.ServiceTarget{target}}
			grant.Digest, digestErr = meta.ServiceDataGrantDigest(grant)
			if digestErr != nil {
				t.Fatal(digestErr)
			}
			snapshot.DataGrant = &grant
		}
		proof := auth.AuthorityProof{Claim: identity.Claim, Use: meta.AuthorityData, RequestID: request.ID(), ClusterUID: "c", MetaGroupUID: "meta", ReplicaID: 1, RunID: [16]byte{byte(epoch)}, ReadIndex: proofIndex, ObservedTerm: 1, CommitIndex: proofIndex, AppliedIndex: proofIndex, Snapshot: snapshot}
		if _, installErr := gate.Install(request, proof); installErr != nil {
			t.Fatal(installErr)
		}
	}
	install(meta.CredentialActive, 1, true)
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return gate, session, func() { install(meta.CredentialRevoked, 2, false) }
}

func openAuthorizationRunner(t *testing.T, options Options, session auth.Session) (*Runner, error) {
	t.Helper()
	input := capabilityWALInput(options.Identity)
	if options.DataTarget.Validate() == nil {
		input.Target = options.DataTarget
	}
	options.DataTarget, options.PlacementEpoch = input.Target, input.Target.PlacementEpoch
	if options.AuthGate == nil {
		return nil, errors.New("授权测试夹具缺少AuthGate")
	}
	if _, statErr := os.Stat(filepath.Join(options.DataDir, "wal")); errors.Is(statErr, os.ErrNotExist) {
		if err := prepareAuthorizedOwnerWAL(options.DataDir, options.Identity, input); err != nil {
			return nil, err
		}
	} else if statErr != nil {
		return nil, statErr
	}
	r, err := Open(options)
	if err != nil {
		return nil, err
	}
	authorizedOwnerFixtures.Store(r, &authorizedOwnerFixture{session: session})
	t.Cleanup(func() { authorizedOwnerFixtures.Delete(r) })
	return r, nil
}

func TestReadBodyAuthorizedDoesNotRevealWhetherTaskExistsWithoutInspect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t, false)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("publish未完成")
	}
	if outcome.Err != nil {
		t.Fatal(outcome.Err)
	}
	missing := outcome.Result.EntryID
	missing.Position.Index += 1000
	for label, id := range map[string]queue.EntryID{"existing": outcome.Result.EntryID, "missing": missing} {
		body, readErr := r.ReadBodyAuthorized(ctx, session, id)
		if !errors.Is(readErr, auth.ErrPermissionDenied) || body != nil {
			t.Errorf("无 queue.inspect 时 %s task 读结果泄露存在性: body=%q err=%v", label, body, readErr)
		}
	}
}

func TestReadBodyAuthorizedDropsBytesWhenRevokedDuringStorageRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, revoke := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	proposal, err := proposeFixtureCommand(r, ctx, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("publish未完成")
	}
	if outcome.Err != nil {
		t.Fatal(outcome.Err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	r.bodyReadReleaseHook = func() { close(entered); <-release }
	result := make(chan []byte, 1)
	readErr := make(chan error, 1)
	go func() {
		body, e := r.ReadBodyAuthorized(ctx, session, outcome.Result.EntryID)
		result <- body
		readErr <- e
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("body read未到释放前复检点")
	}
	revoke()
	close(release)
	body, err := <-result, <-readErr
	if err == nil || body != nil {
		t.Fatalf("撤权后的敏感body仍释放: body=%q err=%v", body, err)
	}
}

func TestProposeAuthorizedRechecksRevocationAtActualOwnerAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, revoke := authorizationFixture(t)
	options := Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}
	r, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	readyDeadline := time.Now().Add(2 * time.Second)
	for !r.Status().Ready && time.Now().Before(readyDeadline) {
		time.Sleep(time.Millisecond)
	}
	status := r.Status()
	policyRequest, err := r.BeginPolicy()
	if err != nil {
		t.Fatalf("begin policy request: %v status=%+v", err, status)
	}
	if err := r.InstallPolicy(ctx, policyRequest, PolicyProof{Scope: policyRequest.Scope(), DefinitionRevision: 1, Policy: queue.DefaultTaskPolicy(1), MetaIndex: 3, RunID: policyRequest.RunID(), Term: policyRequest.Term(), LeaderSession: policyRequest.LeaderSession()}); err != nil {
		t.Fatalf("install policy proof: %v", err)
	}
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	readDone := make(chan error, 1)
	go func() {
		readDone <- r.Read(ctx, func(queue.ReadView) error { close(entered); <-release; return nil })
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("owner 未进入阻塞读取")
	}
	result := make(chan error, 1)
	go func() {
		_, proposeErr := r.ProposeAuthorized(ctx, session, runnerPublish())
		result <- proposeErr
	}()
	deadline := time.Now().Add(time.Second)
	for len(r.inbox) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(r.inbox) != 1 {
		close(release)
		t.Fatalf("authorized 命令未在真实 owner inbox 等待，queued=%d", len(r.inbox))
	}
	revoke()
	close(release)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	proposeErr := <-result
	after, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if proposeErr == nil || after != before {
		t.Fatalf("撤权在 owner inbox 等待期间生效后仍越权接纳: err=%v lastIndex=%d before=%d", proposeErr, after, before)
	}
}

func TestProposeAuthorizedUsesCachedCompletePolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !r.Status().Ready && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	request, err := r.BeginPolicy()
	if err != nil {
		t.Fatal(err)
	}
	wanted := queue.DefaultTaskPolicy(2)
	if err := r.InstallPolicy(ctx, request, PolicyProof{Scope: request.Scope(), DefinitionRevision: 2, Policy: wanted, MetaIndex: 4, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession()}); err != nil {
		t.Fatal(err)
	}
	proposal, err := r.ProposeAuthorized(ctx, session, runnerPublish())
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("authorized publish未完成")
	}
	if outcome.Err != nil {
		t.Fatal(outcome.Err)
	}
	var applied queue.TaskRecord
	if err := r.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		if task.ID == outcome.Result.EntryID {
			applied = task
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if applied.ID != outcome.Result.EntryID || applied.Policy != wanted {
		t.Fatalf("owner未使用完整缓存策略: got=%+v want=%+v", applied.Policy, wanted)
	}
}

type mutableAuthClock struct{ now atomic.Int64 }

func newMutableAuthClock(now time.Time) *mutableAuthClock {
	clock := &mutableAuthClock{}
	clock.now.Store(now.UnixNano())
	return clock
}

func (c *mutableAuthClock) Now() time.Time { return time.Unix(0, c.now.Load()) }

func (c *mutableAuthClock) Advance(d time.Duration) { c.now.Add(int64(d)) }

func authorizationFixtureWithClock(t *testing.T, clock *mutableAuthClock) (*auth.Gate, auth.Session) {
	t.Helper()
	gate, session, _ := authorizationFixtureWithPermissions(t, clock, []meta.Permission{meta.PermissionQueuePublish, meta.PermissionQueueConsume, meta.PermissionQueueInspect})
	return gate, session
}

func TestExpiredAuthorizationRejectsClientButInternalLeaseTimersContinue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	authorityClock := newMutableAuthClock(time.Now())
	gate, session := authorizationFixtureWithClock(t, authorityClock)
	leaseClock := &testMonoClock{}
	var bodyAppends atomic.Int64
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, Clock: leaseClock, AuthGate: gate, Hook: func(point storage.Point) error {
		if point == storage.BeforeBodyAppend {
			bodyAppends.Add(1)
		}
		return nil
	}}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	readyDeadline := time.Now().Add(2 * time.Second)
	for !r.Status().Ready && time.Now().Before(readyDeadline) {
		time.Sleep(time.Millisecond)
	}
	if !r.Status().Ready {
		t.Fatalf("单节点真实 Data owner 未 ready: %+v", r.Status())
	}
	policyRequest, err := r.BeginPolicy()
	if err != nil {
		t.Fatal(err)
	}
	policy := queue.DefaultTaskPolicy(1)
	policy.LeaseDuration = 5 * time.Second
	if err := r.InstallPolicy(ctx, policyRequest, PolicyProof{Scope: policyRequest.Scope(), DefinitionRevision: 1, Policy: policy, MetaIndex: 3, RunID: policyRequest.RunID(), Term: policyRequest.Term(), LeaderSession: policyRequest.LeaderSession()}); err != nil {
		t.Fatalf("安装真实 owner 策略缓存失败: %v", err)
	}

	published, err := r.ProposeAuthorized(ctx, session, runnerPublish())
	if err != nil {
		t.Fatalf("TTL 到期前 authorized publish 被拒: %v", err)
	}
	var publishOutcome Outcome
	select {
	case publishOutcome = <-published.Done:
	case <-ctx.Done():
		t.Fatal("authorized publish 未完成")
	}
	if publishOutcome.Err != nil || publishOutcome.Result.Code != queue.CodeApplied {
		t.Fatalf("authorized publish 没有创建真实任务: %+v", publishOutcome)
	}
	var readySequence queue.Position
	if err := r.state.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
		if task.ID == publishOutcome.Result.EntryID {
			readySequence = task.ReadySequence
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: "q", PartitionUID: "p", EntryID: publishOutcome.Result.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: readySequence, TokenHash: queue.TokenHash{4}, LeaseDuration: policy.LeaseDuration}}
	claimed, err := r.ProposeAuthorized(ctx, session, claim)
	if err != nil {
		t.Fatalf("TTL 到期前 authorized claim 被拒: %v", err)
	}
	select {
	case outcome := <-claimed.Done:
		if outcome.Err != nil || outcome.Result.Code != queue.CodeApplied {
			t.Fatalf("authorized claim 未完成: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal("authorized claim 未完成")
	}
	if r.Status().Leased != 1 {
		t.Fatalf("测试需要真实已 leased task: %+v", r.Status())
	}

	beforeIndex, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	beforeBodyAppends := bodyAppends.Load()
	authorityClock.Advance(auth.DefaultLimits().TTL)
	if _, err := r.ProposeAuthorized(ctx, session, runnerPublish()); err != auth.ErrAuthorityUnavailable {
		t.Fatalf("TTL 到期后客户端/Admin authorized 写必须精确拒绝为 AUTHORITY_UNAVAILABLE: %v", err)
	}
	afterRejectedIndex, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if afterRejectedIndex != beforeIndex || bodyAppends.Load() != beforeBodyAppends || r.Status().Leased != 1 {
		t.Fatalf("过期请求追加了 Data log/body 或改变了 lease: index %d->%d body-appends %d->%d status=%+v", beforeIndex, afterRejectedIndex, beforeBodyAppends, bodyAppends.Load(), r.Status())
	}

	// 外部 5 秒证明已过期，但真实 owner 的内部 Expire 和 RetryReady 仍推进冻结 lease。
	leaseClock.tick.Store(int64(5 * time.Second))
	if err := r.Tick(ctx); err != nil {
		t.Fatalf("内部 Expire timer 受过期 Client/Admin proof 阻断: %v", err)
	}
	if status := r.Status(); status.RetryPending != 1 || status.Leased != 0 {
		t.Fatalf("内部 Expire 未推进已冻结 lease: %+v", status)
	}
	indexAfterExpire, err := r.memory.LastIndex()
	if err != nil || indexAfterExpire <= beforeIndex {
		t.Fatalf("内部 Expire 未在真实 Data log 提交: index=%d before=%d err=%v", indexAfterExpire, beforeIndex, err)
	}
	leaseClock.tick.Store(int64(7 * time.Second))
	if err := r.Tick(ctx); err != nil {
		t.Fatalf("内部 RetryReady timer 受过期 Client/Admin proof 阻断: %v", err)
	}
	if status := r.Status(); status.Available != 1 || status.RetryPending != 0 {
		t.Fatalf("内部 RetryReady 未推进已冻结 retry lease: %+v", status)
	}
	if _, err := r.memory.LastIndex(); err != nil {
		t.Fatal(err)
	}
}

func TestProposeAuthorizedRejectsMissingGateWrongScopeAndInternalCommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := (*Runner)(nil).ProposeAuthorized(ctx, auth.Session{}, runnerPublish()); err == nil {
		t.Fatal("未安装AuthGate时authorized API未拒绝")
	}
	gate, session, _ := authorizationFixture(t)
	r, err := openAuthorizationRunner(t, Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, AuthGate: gate}, session)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	wrongScope := runnerPublish()
	wrongScope.QueueUID = "other-queue"
	if _, err := r.ProposeAuthorized(ctx, session, wrongScope); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("跨队列命令未拒绝: %v", err)
	}
	internal := queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModeActive}}
	if _, err := r.ProposeAuthorized(ctx, session, internal); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("内部命令未拒绝: %v", err)
	}
}
