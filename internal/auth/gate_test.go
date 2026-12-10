package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func gateFixture(t *testing.T, now *time.Time, revoked bool) (*Gate, ProofRequest, AuthorityProof, string) {
	return gateFixtureWithLimits(t, now, revoked, DefaultLimits())
}

func gateFixtureWithLimits(t *testing.T, now *time.Time, revoked bool, limits Limits) (*Gate, ProofRequest, AuthorityProof, string) {
	t.Helper()
	var identity InstanceIdentity
	identity.ClusterUID = "cluster-a"
	identity.MetaGroupUID = "meta-a"
	identity.Instance.NodeUID = "node-a"
	identity.Instance.ServiceEpoch = 1
	identity.Instance.BootID[0] = 1
	identity.PublicKey[0] = 2
	identity.Use = meta.AuthorityData
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "claim", Position: queue.Position{Index: 1}}
	var keySecret [32]byte
	keySecret[0] = 3
	encoded := "AwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	raw := "rvk_0123456789abcdef0123456789abcdef." + encoded
	hash := sha256.Sum256(keySecret[:])
	role := meta.RoleRecord{ID: "writer", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionQueuePublish, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-a"}}}}
	status := meta.CredentialActive
	if revoked {
		status = meta.CredentialRevoked
	}
	credential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: hash, Principal: "producer", Roles: []meta.RoleID{"writer"}, Status: status, Revision: 1, SecurityEpoch: 1}
	securityDigest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	security := meta.SecurityState{Initialized: true, Epoch: 1, Digest: securityDigest}
	if revoked {
		security.Epoch = 2
		credential.SecurityEpoch = 2
		security.Digest, err = meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
		if err != nil {
			t.Fatal(err)
		}
	}
	instance := meta.ServiceInstanceRecord{ClusterUID: identity.ClusterUID, ID: identity.Instance, PublicKey: identity.PublicKey, RegisteredPosition: queue.Position{Index: 1}}
	snapshot := Snapshot{Claim: identity.Claim, Use: identity.Use, ServiceSession: &meta.ServiceSessionRecord{ClusterUID: identity.ClusterUID, NodeUID: identity.Instance.NodeUID, Epoch: 1, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: "claim", ClaimPosition: queue.Position{Index: 1}}, ClusterUID: identity.ClusterUID, Security: security, Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role}, Instance: instance, Resources: []AuthResource{{QueueUID: "queue-a", Found: true, LifecycleEpoch: 1, Mode: queue.ModeActive, OwnerGroups: []queue.OwnerGroupUID{"owner-a"}, Bindings: []OwnerBinding{{PartitionUID: "part-a", OwnerGroupUID: "owner-a"}}}}}
	gate, err := NewGate(identity, limits, func() time.Time { return *now })
	if err != nil {
		t.Fatal(err)
	}
	request, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	proof := AuthorityProof{Claim: identity.Claim, Use: identity.Use, RequestID: request.id, ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, ReplicaID: 1, RunID: [16]byte{1}, ReadIndex: 2, ObservedTerm: 1, CommitIndex: 2, AppliedIndex: 2, Snapshot: snapshot}
	return gate, request, proof, raw
}

func closeAdmissionForTest(t *testing.T, gate *Gate, ctx context.Context) error {
	t.Helper()
	closer, ok := any(gate).(interface{ CloseAdmission(context.Context) error })
	if !ok {
		t.Fatal("Gate缺少不依赖已安装证明的永久关闭入口")
	}
	return closer.CloseAdmission(ctx)
}

func TestGateCloseAdmissionWithoutInstalledProof(t *testing.T) {
	now := time.Unix(100, 0)
	gate, _, _, _ := gateFixture(t, &now, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := closeAdmissionForTest(t, gate, ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("已取消关闭仍须封口并报告未排空", err)
	}
	if !gate.sealed.Load() {
		t.Fatal("取消导致门禁未封口")
	}
	if err := closeAdmissionForTest(t, gate, context.Background()); err != nil {
		t.Fatal(err)
	}
	if gate.pending != nil || gate.sealedReceipt != nil {
		t.Fatal("关闭须取消证明请求，不能伪造Stop证明")
	}
	if _, err := gate.BeginProof(nil); !errors.Is(err, ErrServiceSealed) {
		t.Fatal(err)
	}
	calls := 0
	if err := gate.Admit(Session{}, Admission{}, func() error { calls++; return nil }); !errors.Is(err, ErrServiceSealed) || calls != 0 {
		t.Fatal("关闭后仍接纳", err, calls)
	}
}

func TestGateCloseAdmissionDrainsRealCallback(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	go func() {
		done <- gate.Admit(session, Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdPublish}, func() error { close(entered); <-release; return nil })
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("正例未进入真实回调", err)
	case <-time.After(time.Second):
		t.Fatal("回调未开始")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := closeAdmissionForTest(t, gate, ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("阻塞回调尚未排空", err)
	}
	if !gate.sealed.Load() {
		t.Fatal("超时后重新开放")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := closeAdmissionForTest(t, gate, context.Background()); err != nil {
		t.Fatal(err)
	}
	if gate.ActiveOperations() != 0 || gate.sealedReceipt != nil {
		t.Fatal("未真实排空或伪造Stop证明")
	}
	if err := gate.Admit(session, Admission{}, func() error { t.Error("关闭后回调"); return nil }); !errors.Is(err, ErrServiceSealed) {
		t.Fatal(err)
	}
}

func TestGateTTLBoundaryAndRefreshDoesNotExtendInstalledProof(t *testing.T) {
	t.Run("4999ms accepted", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof, raw := gateFixture(t, &now, false)
		now = now.Add(4999 * time.Millisecond)
		if _, err := gate.Install(request, proof); err != nil {
			t.Fatalf("4999ms proof rejected: %v", err)
		}
		if _, err := gate.Authenticate(raw); err != nil {
			t.Fatalf("4999ms installed proof unavailable: %v", err)
		}
	})
	t.Run("5000ms rejected", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof, _ := gateFixture(t, &now, false)
		now = now.Add(5 * time.Second)
		if _, err := gate.Install(request, proof); err == nil {
			t.Fatal("5000ms proof must expire")
		}
	})
	t.Run("begin refresh does not renew", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof, raw := gateFixture(t, &now, false)
		if _, err := gate.Install(request, proof); err != nil {
			t.Fatal(err)
		}
		now = now.Add(4 * time.Second)
		if _, err := gate.BeginProof([]queue.QueueUID{"queue-a"}); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
		if _, err := gate.Authenticate(raw); err == nil {
			t.Fatal("BeginProof must not extend the installed proof")
		}
	})
}

func TestGateInstalledStatusSeparatesHistoricalInstallFromExpiredProof(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatalf("安装测试证明失败: %v", err)
	}
	installed, current, targets := gate.InstalledStatus()
	if !installed || !current || targets != nil {
		t.Fatalf("当前管理证明状态错误 installed=%t current=%t targets=%v", installed, current, targets)
	}
	now = now.Add(gate.limits.TTL)
	installed, current, _ = gate.InstalledStatus()
	if !installed || current {
		t.Fatalf("过期证明应保留历史installed并清除current installed=%t current=%t", installed, current)
	}
}

func TestCheckSessionAcceptsCurrentAuthenticatedSession(t *testing.T) {
	now := time.Unix(200, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.CheckSession(session); err != nil {
		t.Fatalf("current session rejected: %v", err)
	}
}

func TestCheckSessionRejectsExpiredAndRevokedSessions(t *testing.T) {
	t.Run("expired authority", func(t *testing.T) {
		now := time.Unix(220, 0)
		gate, request, proof, raw := gateFixture(t, &now, false)
		if _, err := gate.Install(request, proof); err != nil {
			t.Fatal(err)
		}
		session, err := gate.Authenticate(raw)
		if err != nil {
			t.Fatal(err)
		}
		now = now.Add(DefaultLimits().TTL)
		if err := gate.CheckSession(session); err != ErrAuthorityUnavailable {
			t.Fatalf("expired authority result: %v", err)
		}
	})
	t.Run("revoked credential", func(t *testing.T) {
		now := time.Unix(230, 0)
		gate, request, proof, raw := gateFixture(t, &now, false)
		if _, err := gate.Install(request, proof); err != nil {
			t.Fatal(err)
		}
		session, err := gate.Authenticate(raw)
		if err != nil {
			t.Fatal(err)
		}
		updatedRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
		if err != nil {
			t.Fatal(err)
		}
		updated := proof
		updated.RequestID = updatedRequest.ID()
		updated.ReadIndex, updated.CommitIndex, updated.AppliedIndex = 3, 3, 3
		updated.Snapshot.Security.Epoch = 2
		updated.Snapshot.Credentials[0].Status = meta.CredentialRevoked
		updated.Snapshot.Credentials[0].SecurityEpoch = 2
		updated.Snapshot.Security.Digest, err = meta.SecurityContentDigest(updated.Snapshot.Credentials, updated.Snapshot.Roles)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gate.Install(updatedRequest, updated); err != nil {
			t.Fatal(err)
		}
		if err := gate.CheckSession(session); err != ErrUnauthenticated {
			t.Fatalf("revoked session result: %v", err)
		}
	})
}

func TestGateFailedInstallReleasesPendingReservation(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	proof.Snapshot.Security.Digest = [32]byte{9}
	if _, err := gate.Install(request, proof); err == nil {
		t.Fatal("tampered snapshot digest must be rejected")
	}
	if _, err := gate.BeginProof([]queue.QueueUID{"queue-a"}); err != nil {
		t.Fatalf("failed refresh left permanent reservation: %v", err)
	}
}

func TestGateInstallRequiresReadIndexAtLeastRegistration(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	proof.Snapshot.Instance.RegisteredPosition.Index = proof.ReadIndex + 1
	if _, err := gate.Install(request, proof); err == nil {
		t.Fatal("proof earlier than instance registration must be rejected")
	}
	if _, err := gate.BeginProof([]queue.QueueUID{"queue-a"}); err != nil {
		t.Fatalf("invalid proof must free request reservation: %v", err)
	}
}

func TestGateRejectsStaleAndConflictingAuthorityWatermarks(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	proof.ObservedTerm = 2
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*AuthorityProof){
		"lower read index": func(p *AuthorityProof) { p.ReadIndex = 1; p.AppliedIndex = 2; p.CommitIndex = 2 },
		"lower term":       func(p *AuthorityProof) { p.ReadIndex = 3; p.AppliedIndex = 3; p.CommitIndex = 3; p.ObservedTerm = 1 },
		"same epoch conflicting digest": func(p *AuthorityProof) {
			p.ReadIndex = 3
			p.AppliedIndex = 3
			p.CommitIndex = 3
			p.Snapshot.Roles[0].Revision++
			p.Snapshot.Security.Digest, _ = meta.SecurityContentDigest(p.Snapshot.Credentials, p.Snapshot.Roles)
		},
		"same read conflicting resource": func(p *AuthorityProof) { p.Snapshot.Resources[0].OwnerGroups[0] = "owner-b" },
	} {
		t.Run(name, func(t *testing.T) {
			next, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
			if err != nil {
				t.Fatal(err)
			}
			candidate := proof
			candidate.RequestID = next.id
			candidate.Snapshot = proof.Snapshot.Clone()
			mutate(&candidate)
			if _, err := gate.Install(next, candidate); err == nil {
				t.Fatal("stale/conflicting proof accepted")
			}
		})
	}
}

func TestGateOldRequestCannotReplaceNewReservation(t *testing.T) {
	now := time.Unix(100, 0)
	gate, first, firstProof, _ := gateFixture(t, &now, false)
	if err := gate.CancelProof(first); err != nil {
		t.Fatal(err)
	}
	second, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Install(first, firstProof); err == nil {
		t.Fatal("canceled old request accepted")
	}
	secondProof := firstProof
	secondProof.RequestID = second.id
	if _, err := gate.Install(second, secondProof); err != nil {
		t.Fatalf("old response cleared new reservation: %v", err)
	}
}

func TestGateAdmissionSerializesAppendBeforeRevocationAndSealInvalidates(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- gate.Admit(session, Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdPublish}, func() error { close(entered); <-release; return nil })
	}()
	select {
	case <-entered:
	case err := <-appendDone:
		t.Fatalf("admission 在 callback 前失败: %v", err)
	case <-time.After(time.Second):
		t.Fatal("admission 未进入 callback")
	}
	sealedDone := make(chan error, 1)
	go func() { _, err := gate.Seal(context.Background()); sealedDone <- err }()
	close(release)
	if err := <-appendDone; err != nil {
		t.Fatal(err)
	}
	if err := <-sealedDone; err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Authenticate(raw); err == nil {
		t.Fatal("sealed gate must reject authentication")
	}
	if _, err := gate.BeginProof([]queue.QueueUID{"queue-a"}); err == nil {
		t.Fatal("sealed gate must reject refresh")
	}
}

func TestGateWaitTicketsBoundAndInvalidate(t *testing.T) {
	now := time.Unix(100, 0)
	limits := DefaultLimits()
	limits.WaitTickets = 1
	limits.WaitTicketsPerPartition = 1
	gate, request, proof, raw := gateFixtureWithLimits(t, &now, false, limits)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	req := ResourceRequest{Scope: ScopeData, QueueUIDs: []queue.QueueUID{"queue-a"}, PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)}
	ticket, err := gate.NewWaitTicket(session, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.NewWaitTicket(session, req); err == nil {
		t.Fatal("wait ticket count exceeded node/partition cap")
	}
	ticket.Cancel()
	second, err := gate.NewWaitTicket(session, req)
	if err != nil {
		t.Fatalf("canceled ticket did not free slot: %v", err)
	}
	newProofRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, revokedProof, _ := gateFixture(t, &now, true)
	revokedProof.RequestID = newProofRequest.id
	revokedProof.ReadIndex, revokedProof.AppliedIndex, revokedProof.CommitIndex = 3, 3, 3
	if _, err := gate.Install(newProofRequest, revokedProof); err != nil {
		t.Fatal(err)
	}
	select {
	case <-second.Done():
	default:
		t.Fatal("epoch change must invalidate outstanding wait tickets")
	}
}

func TestGateTTLExpiryInvalidatesWaitTickets(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := gate.NewWaitTicket(session, ResourceRequest{Scope: ScopeData, QueueUIDs: []queue.QueueUID{"queue-a"}, PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	gate.mu.Lock()
	gate.expireWaitersLocked()
	gate.mu.Unlock()
	select {
	case <-ticket.Done():
	default:
		t.Fatal("expired gate TTL must invalidate ticket")
	}
}

func TestGateReleaseRechecksRevocationBeforeSensitiveResult(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	revokedRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, revokedProof, _ := gateFixture(t, &now, true)
	revokedProof.RequestID = revokedRequest.id
	revokedProof.ReadIndex, revokedProof.AppliedIndex, revokedProof.CommitIndex = 3, 3, 3
	if _, err := gate.Install(revokedRequest, revokedProof); err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = gate.Release(session, ResourceRequest{Scope: ScopeData, QueueUIDs: []queue.QueueUID{"queue-a"}, PartitionUID: "part-a", OwnerGroupUID: "owner-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)}, func() error { calls++; return nil })
	if err == nil || calls != 0 {
		t.Fatalf("撤权后不得释放敏感结果: err=%v calls=%d", err, calls)
	}
}

func TestGateTTLStartsBeforeAuthorityResponse(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	now = now.Add(5 * time.Second)
	calls := 0
	_, err := gate.Install(request, proof)
	if err == nil {
		err = gate.Admit(Session{}, Admission{}, func() error { calls++; return nil })
	}
	if err == nil || calls != 0 {
		t.Fatalf("迟到 proof 不得安装或追加: err=%v append calls=%d", err, calls)
	}
}

func TestGateRevocationWinsBeforeAppend(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	revokedRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, revokedProof, _ := gateFixture(t, &now, true)
	revokedProof.RequestID = revokedRequest.id
	revokedProof.ReadIndex = 3
	revokedProof.AppliedIndex = 3
	revokedProof.CommitIndex = 3
	if _, err := gate.Install(revokedRequest, revokedProof); err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = gate.Admit(session, Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdPublish}, func() error { calls++; return nil })
	if err == nil || calls != 0 {
		t.Fatalf("撤权先完成时旧 session 不得追加: err=%v append calls=%d", err, calls)
	}
}

func TestGateInstallRequiresReadAppliedCommitOrder(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	proof.AppliedIndex = 3
	proof.CommitIndex = 2
	if _, err := gate.Install(request, proof); err == nil {
		t.Fatal("applied index 大于 commit index 的 proof 必须拒绝")
	}
}

func TestGateSealDeadlineReturnsWithoutStopProof(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	gate.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	type result struct {
		receipt meta.ServiceStopReceipt
		err     error
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		receipt, err := gate.Seal(ctx)
		done <- result{receipt: receipt, err: err}
	}()
	select {
	case got := <-done:
		gate.mu.Unlock()
		if time.Since(start) > 150*time.Millisecond {
			t.Fatalf("Seal 未及时响应 deadline: %v", time.Since(start))
		}
		if got.err != context.DeadlineExceeded || !reflect.DeepEqual(got.receipt, meta.ServiceStopReceipt{}) {
			t.Fatalf("deadline 时不得返回停服 proof: receipt=%+v err=%v", got.receipt, got.err)
		}
	case <-time.After(150 * time.Millisecond):
		gate.mu.Unlock()
		got := <-done
		if got.err != context.DeadlineExceeded || !reflect.DeepEqual(got.receipt, meta.ServiceStopReceipt{}) {
			t.Fatalf("释放锁后应返回空 proof 与 deadline: receipt=%+v err=%v", got.receipt, got.err)
		}
		t.Fatal("Seal 在 mutex 等待时没有及时响应 context deadline")
	}
}

func TestGateAuthenticateDistinguishesUnavailableAuthority(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Authenticate(raw); err != ErrAuthorityUnavailable {
		t.Fatalf("无已安装 authority 时应返回 AUTHORITY_UNAVAILABLE，got %v", err)
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if _, err := gate.Authenticate(raw); err != ErrAuthorityUnavailable {
		t.Fatalf("authority TTL 到期应返回 AUTHORITY_UNAVAILABLE，got %v", err)
	}
	now = time.Unix(100, 0)
	gate, request, proof, _ = gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Authenticate("rvk_0123456789abcdef0123456789abcdef.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"); err != ErrUnauthenticated {
		t.Fatalf("有效 authority 下坏 key 应返回 UNAUTHENTICATED，got %v", err)
	}
}

func TestGateAdmissionRequiresExactOwnerPartitionAndLifecycleBinding(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	base := Admission{Scope: ScopeData, QueueUID: "queue-a", OwnerGroupUID: "owner-a", PartitionUID: "part-a", LifecycleEpoch: 1, Operation: queue.CmdPublish, Permission: Permission(meta.PermissionQueuePublish)}
	if err := gate.Admit(session, base, func() error { return nil }); err != nil {
		t.Fatalf("精确 resource binding 应通过: %v", err)
	}
	cases := map[string]func(*Admission){
		"wrong owner":           func(a *Admission) { a.OwnerGroupUID = "owner-b" },
		"wrong partition":       func(a *Admission) { a.PartitionUID = "part-b" },
		"stale lifecycle epoch": func(a *Admission) { a.LifecycleEpoch = 2 },
		"missing binding":       func(a *Admission) { a.OwnerGroupUID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			candidate := base
			mutate(&candidate)
			calls := 0
			err := gate.Admit(session, candidate, func() error { calls++; return nil })
			if err == nil || calls != 0 {
				t.Fatalf("不匹配 resource binding 必须在 callback 前拒绝: err=%v calls=%d", err, calls)
			}
		})
	}
}

func TestGateInstallAllowsEmptyResourcesToGainExistingQueueAtSameReadIndex(t *testing.T) {
	now := time.Unix(300, 0)
	gate, firstRequest, proof, raw := gateFixture(t, &now, false)
	if err := gate.CancelProof(firstRequest); err != nil {
		t.Fatal(err)
	}
	emptyRequest, err := gate.BeginProof(nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyProof := proof
	emptyProof.RequestID = emptyRequest.ID()
	emptyProof.Snapshot = proof.Snapshot.Clone()
	emptyProof.Snapshot.Resources = nil
	if _, err := gate.Install(emptyRequest, emptyProof); err != nil {
		t.Fatalf("empty resource snapshot should install: %v", err)
	}

	queueRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	queueProof := proof
	queueProof.RequestID = queueRequest.ID()
	queueProof.Snapshot = proof.Snapshot.Clone()
	if _, err := gate.Install(queueRequest, queueProof); err != nil {
		t.Fatalf("adding an existing queue at the same ReadIndex should install: %v", err)
	}
	if _, err := gate.Authenticate(raw); err != nil {
		t.Fatalf("installed queue snapshot should authenticate: %v", err)
	}
}

func TestGateInstallAllowsRepeatedNotFoundResourceWithEmptySlicesAtSameReadIndex(t *testing.T) {
	now := time.Unix(305, 0)
	gate, request, proof, _ := gateFixture(t, &now, false)
	proof.Snapshot.Resources[0] = AuthResource{
		QueueUID:    "queue-a",
		OwnerGroups: []queue.OwnerGroupUID{},
		Bindings:    []OwnerBinding{},
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatalf("valid missing resource with empty slices should install: %v", err)
	}

	nextRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	nextProof := proof
	nextProof.RequestID = nextRequest.ID()
	nextProof.Snapshot = proof.Snapshot.Clone()
	nextProof.Snapshot.Resources[0].OwnerGroups = []queue.OwnerGroupUID{}
	nextProof.Snapshot.Resources[0].Bindings = []OwnerBinding{}
	if _, err := gate.Install(nextRequest, nextProof); err != nil {
		t.Fatalf("identical missing resource should refresh at the same ReadIndex: %v", err)
	}
}

func TestGateInstallAllowsResourceSetExpansionWithoutChangingOldResources(t *testing.T) {
	now := time.Unix(310, 0)
	gate, request, proof, raw := gateFixture(t, &now, false)
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	oldResource := proof.Snapshot.Resources[0].clone()

	// 在旧 proof 即将过期时开始刷新，确认新 proof 的 TTL 从 BeginProof 起算，
	// 同时旧 proof 不会因此续期。
	now = now.Add(4 * time.Second)
	nextRequest, err := gate.BeginProof([]queue.QueueUID{"queue-a", "queue-b"})
	if err != nil {
		t.Fatal(err)
	}
	nextProof := proof
	nextProof.RequestID = nextRequest.ID()
	nextProof.Snapshot = proof.Snapshot.Clone()
	newResource := oldResource.clone()
	newResource.QueueUID = "queue-b"
	newResource.OwnerGroups = []queue.OwnerGroupUID{"owner-b"}
	newResource.Bindings = []OwnerBinding{{PartitionUID: "part-b", OwnerGroupUID: "owner-b"}}
	nextProof.Snapshot.Resources = append(nextProof.Snapshot.Resources, newResource)
	if _, err := gate.Install(nextRequest, nextProof); err != nil {
		t.Fatalf("adding a new resource at the same ReadIndex should install: %v", err)
	}
	if !reflect.DeepEqual(gate.installed.snapshot.Resources[0], oldResource) {
		t.Fatal("existing resource changed while expanding the snapshot")
	}

	now = now.Add(2 * time.Second)
	if _, err := gate.Authenticate(raw); err != nil {
		t.Fatalf("expanded proof should remain usable past the old proof TTL: %v", err)
	}
	now = now.Add(3 * time.Second)
	if _, err := gate.Authenticate(raw); err != ErrAuthorityUnavailable {
		t.Fatalf("expanded proof must expire at its original BeginProof TTL: %v", err)
	}
}

func TestGateInstallRejectsSameReadResourceRemovalReplacementAndContentConflict(t *testing.T) {
	mutations := map[string]func(*AuthorityProof){
		"remove old resource": func(proof *AuthorityProof) {
			proof.Snapshot.Resources = nil
		},
		"replace old resource": func(proof *AuthorityProof) {
			proof.Snapshot.Resources[0].QueueUID = "queue-b"
		},
		"change owner and matching binding": func(proof *AuthorityProof) {
			proof.Snapshot.Resources[0].OwnerGroups[0] = "owner-b"
			proof.Snapshot.Resources[0].Bindings[0].OwnerGroupUID = "owner-b"
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(320, 0)
			gate, request, proof, _ := gateFixture(t, &now, false)
			if _, err := gate.Install(request, proof); err != nil {
				t.Fatal(err)
			}

			requestedUIDs := []queue.QueueUID{"queue-a"}
			candidate := proof
			if name == "remove old resource" {
				requestedUIDs = nil
			} else if name == "replace old resource" {
				requestedUIDs = []queue.QueueUID{"queue-b"}
			}
			nextRequest, err := gate.BeginProof(requestedUIDs)
			if err != nil {
				t.Fatal(err)
			}
			candidate.RequestID = nextRequest.ID()
			candidate.Snapshot = proof.Snapshot.Clone()
			mutate(&candidate)
			if _, err := gate.Install(nextRequest, candidate); err == nil {
				t.Fatal("same-ReadIndex removal, replacement, or old-resource content change must be rejected")
			}
		})
	}
}

func claimedSessionGateFixture(t *testing.T, now *time.Time) (*Gate, ProofRequest, AuthorityProof) {
	t.Helper()
	gate, oldRequest, proof, _ := gateFixture(t, now, false)
	if err := gate.CancelProof(oldRequest); err != nil {
		t.Fatal(err)
	}
	gate.identity.RequireServiceSession = true
	request, err := gate.BeginProof(nil)
	if err != nil {
		t.Fatal(err)
	}
	proof.RequestID = request.id
	proof.Snapshot.Resources = nil
	proof.Snapshot.ServiceSession = &meta.ServiceSessionRecord{ClusterUID: proof.Snapshot.ClusterUID, NodeUID: proof.Snapshot.Instance.ID.NodeUID, Epoch: 1, Instance: proof.Snapshot.Instance.ID, PublicKey: proof.Snapshot.Instance.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: "claim", ClaimPosition: queue.Position{Index: 1}}
	return gate, request, proof
}
func TestGateCurrentServiceSessionReadBoundary(t *testing.T) {
	t.Run("claim after read", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof := claimedSessionGateFixture(t, &now)
		proof.Snapshot.ServiceSession.ClaimPosition.Index = proof.ReadIndex + 1
		proof.AppliedIndex = proof.ReadIndex + 1
		proof.CommitIndex = proof.AppliedIndex
		if _, err := gate.Install(request, proof); err == nil {
			t.Fatal("claim超过ReadIndex仍被接受")
		}
	})
	t.Run("immutable claim", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof := claimedSessionGateFixture(t, &now)
		if _, err := gate.Install(request, proof); err != nil {
			t.Fatal(err)
		}
		request, err := gate.BeginProof(nil)
		if err != nil {
			t.Fatal(err)
		}
		proof.RequestID = request.id
		proof.ReadIndex++
		proof.AppliedIndex++
		proof.CommitIndex++
		proof.Snapshot = proof.Snapshot.Clone()
		proof.Snapshot.ServiceSession.ClaimActionID = "other"
		if _, err := gate.Install(request, proof); err == nil {
			t.Fatal("已安装会话claim被替换")
		}
	})
	t.Run("delayed proof keeps original TTL", func(t *testing.T) {
		now := time.Unix(100, 0)
		gate, request, proof := claimedSessionGateFixture(t, &now)
		now = now.Add(DefaultLimits().TTL)
		if _, err := gate.Install(request, proof); err == nil {
			t.Fatal("迟到会话proof刷新了原请求TTL")
		}
	})
}
