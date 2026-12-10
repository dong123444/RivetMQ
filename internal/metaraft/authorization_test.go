package metaraft

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaAuthorizationFixture(t *testing.T, granted ...meta.Permission) (*auth.Gate, auth.Session) {
	gate, session, _ := metaAuthorizationFixtureWithSecret(t, granted...)
	return gate, session
}

func metaAuthorizationFixtureWithSecret(t *testing.T, granted ...meta.Permission) (*auth.Gate, auth.Session, string) {
	t.Helper()
	identity := auth.InstanceIdentity{ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Instance: meta.ServiceInstanceID{NodeUID: "node-1", BootID: [16]byte{1}, ServiceEpoch: 1}, Use: meta.AuthorityManagement}
	identity.PublicKey[0] = 1
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "test-meta-claim", Position: queue.Position{Index: 1}}
	return metaAuthorizationFixtureForClaim(t, identity.Claim, queue.Position{Index: 2}, 2, granted...)
}

func metaAuthorizationFixtureForClaim(t *testing.T, claim meta.ServiceClaim, registered queue.Position, applied uint64, granted ...meta.Permission) (*auth.Gate, auth.Session, string) {
	t.Helper()
	identity := auth.InstanceIdentity{ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Instance: claim.Instance, PublicKey: claim.PublicKey, Claim: claim, Use: meta.AuthorityManagement}
	generated, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	role := meta.RoleRecord{ID: "empty", Revision: 1}
	var queueUIDs []queue.QueueUID
	var resources []auth.AuthResource
	for _, permission := range granted {
		resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: identity.ClusterUID}
		if permission == meta.PermissionAuditRead || strings.HasPrefix(string(permission), "queue.") {
			resource = meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: "queue-missing"}
			queueUIDs = []queue.QueueUID{"queue-missing"}
			resources = []auth.AuthResource{{QueueUID: "queue-missing"}}
		}
		role.Grants = append(role.Grants, meta.Grant{Permission: permission, Resource: resource})
	}
	if len(role.Grants) > 0 {
		role.Grants[0].Validate()
	}
	credential := meta.CredentialRecord{ID: meta.KeyID(generated.ID()), SecretHash: generated.Hash(), Principal: "writer", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := auth.NewGate(identity, auth.DefaultLimits(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	request, err := gate.BeginProof(queueUIDs)
	if err != nil {
		t.Fatal(err)
	}
	proof := auth.AuthorityProof{RequestID: request.ID(), ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, ReplicaID: 1, RunID: [16]byte{1}, ReadIndex: applied, ObservedTerm: 1, CommitIndex: applied, AppliedIndex: applied, Claim: identity.Claim, Use: identity.Use, Snapshot: auth.Snapshot{
		ClusterUID: identity.ClusterUID, Security: meta.SecurityState{Initialized: true, Epoch: 1, Digest: digest}, Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role},
		Instance: meta.ServiceInstanceRecord{ClusterUID: identity.ClusterUID, ID: identity.Instance, PublicKey: identity.PublicKey, RegisteredPosition: registered}, Resources: resources,
		Claim: identity.Claim, Use: identity.Use, ServiceSession: &meta.ServiceSessionRecord{ClusterUID: identity.ClusterUID, NodeUID: identity.Instance.NodeUID, Epoch: identity.Instance.ServiceEpoch, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: identity.Claim.ActionID, ClaimPosition: identity.Claim.Position},
	}}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	rawSecret := generated.Reveal()
	session, err := gate.Authenticate(rawSecret)
	if err != nil {
		t.Fatal(err)
	}
	return gate, session, rawSecret
}

func boundMetaAuthority(t *testing.T, gate *auth.Gate) *auth.ManagementAuthority {
	t.Helper()
	binding := auth.ManagementBootBinding{ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Boot: meta.ServiceBootIdentity{NodeUID: "node-1", BootID: [16]byte{1}}}
	binding.PublicKey[0] = 1
	authority, err := auth.NewManagementAuthority(binding)
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Bind(gate); err != nil {
		t.Fatal(err)
	}
	return authority
}

func replicaReplacementAuthorizationCommand() meta.Command {
	return meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b",
		Admin: &meta.AdminContext{ActionID: "replacement-auth-test", Principal: "forged", Reason: "authorization test"},
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: "queue-missing", PartitionUID: "partition-missing", OwnerGroupUID: "owner-missing",
			ExpectedQueueRevision: 1, ExpectedLifecycleEpoch: 1, ExpectedPlacementEpoch: 1,
			OldNodeUID: "old-node", OldReplicaID: 11, TargetNodeUID: "target-node",
			ExpectedTargetNodeRevision: 1, TargetReplicaID: 44, AttemptID: meta.AttemptID{1},
		},
	}
}

func TestReplicaReplacementCommandRequiresClusterMembershipPermission(t *testing.T) {
	command := replicaReplacementAuthorizationCommand()
	admission, ok := metaCommandAdmission(command)
	if !ok || admission.Scope != auth.ScopeCluster || admission.Permission != auth.Permission(meta.PermissionClusterMembership) {
		t.Fatalf("替换意图必须映射为 cluster.membership: admission=%+v ok=%v", admission, ok)
	}
	for _, permission := range []meta.Permission{
		meta.PermissionClusterMembership,
		meta.PermissionQueueConfigure,
		meta.PermissionCredentialManage,
		meta.PermissionQueuePublish,
	} {
		t.Run(string(permission), func(t *testing.T) {
			gate, session := metaAuthorizationFixture(t, permission)
			err := gate.Admit(session, admission, func() error { return nil })
			if permission == meta.PermissionClusterMembership {
				if err != nil {
					t.Fatalf("cluster.membership 应允许替换提议: %v", err)
				}
				return
			}
			if !errors.Is(err, auth.ErrPermissionDenied) {
				t.Fatalf("%s 不能授权成员替换，得到 %v", permission, err)
			}
		})
	}
}

func TestEnrollmentCommandRequiresClusterMembershipPermission(t *testing.T) {
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "enroll-permission", Principal: "operator", Reason: "登记权限边界"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: "d", Endpoints: meta.EndpointSet{Raft: "127.0.0.1:9000"}, Binding: meta.CertificateBinding{SAN: "d", Fingerprint: [32]byte{1}}}}
	if err := command.Validate(); err != nil {
		t.Fatal(err)
	}
	admission, ok := metaCommandAdmission(command)
	if !ok || admission.Scope != auth.ScopeCluster || admission.Permission != auth.Permission(meta.PermissionClusterMembership) {
		t.Fatal("登记没有固定membership接纳", admission)
	}
	for _, permission := range []meta.Permission{meta.PermissionClusterMembership, meta.PermissionClusterConfigure, meta.PermissionClusterInspect, meta.PermissionCredentialManage, meta.PermissionQueueConfigure} {
		t.Run(string(permission), func(t *testing.T) {
			gate, session := metaAuthorizationFixture(t, permission)
			err := gate.Admit(session, admission, func() error { return nil })
			if permission == meta.PermissionClusterMembership {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, auth.ErrPermissionDenied) {
				t.Fatal("非membership权限扩大为登记能力", err)
			}
		})
	}
}

func TestReplicaReplacementQueriesRequireClusterInspectEvenWhenMissing(t *testing.T) {
	queries := []metastore.Query{
		{Kind: metastore.QueryReplicaReplacement, ActionID: "missing-action"},
		{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: "missing-partition"},
		{Kind: metastore.QueryPendingReplicaReplacements, Limit: 1},
	}
	for _, query := range queries {
		t.Run(string(query.Kind), func(t *testing.T) {
			request, err := metaReadRequest(query, metastore.ReadValue{})
			if err != nil || request.Scope != auth.ScopeCluster || request.Permission != auth.Permission(meta.PermissionClusterInspect) {
				t.Fatalf("不存在的替换查询仍需 cluster.inspect: query=%+v request=%+v err=%v", query, request, err)
			}
			allowedGate, allowedSession := metaAuthorizationFixture(t, meta.PermissionClusterInspect)
			if err := allowedGate.Admit(allowedSession, request, func() error { return nil }); err != nil {
				t.Fatalf("cluster.inspect 应允许不存在对象的查询: %v", err)
			}
			deniedGate, deniedSession := metaAuthorizationFixture(t, meta.PermissionCredentialManage)
			if err := deniedGate.Admit(deniedSession, request, func() error { return nil }); !errors.Is(err, auth.ErrPermissionDenied) {
				t.Fatalf("credential.manage 不能授权替换查询，得到 %v", err)
			}
		})
	}
}

func TestReplicaReplacementQueriesAuthorizeBeforeReaderAndRecheckAfter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	deniedGate, deniedSession := metaAuthorizationFixture(t)
	runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, deniedGate)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	queries := []metastore.Query{
		{Kind: metastore.QueryReplicaReplacement, ActionID: "missing-action"},
		{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: "missing-partition"},
		{Kind: metastore.QueryPendingReplicaReplacements, Limit: 1},
	}
	for _, query := range queries {
		t.Run(string(query.Kind)+"/denied-before-reader", func(t *testing.T) {
			readerCalls := 0
			_, readErr := runner.ReadMetaAuthorizedWithReader(ctx, deniedSession, query, func(context.Context, ReadRequest) (ReadProof, error) {
				readerCalls++
				return ReadProof{}, nil
			})
			if !errors.Is(readErr, auth.ErrPermissionDenied) || readerCalls != 0 {
				t.Fatalf("无 cluster.inspect 时必须在reader前拒绝：err=%v readerCalls=%d", readErr, readerCalls)
			}
		})
	}
	if err := runner.Close(ctx); err != nil {
		t.Fatalf("关闭前置拒绝控制 Runner 失败: %v", err)
	}

	allowedGate, allowedSession := metaAuthorizationFixture(t, meta.PermissionClusterInspect)
	runner, err = Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, allowedGate)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	for _, query := range queries {
		t.Run(string(query.Kind)+"/allowed-missing", func(t *testing.T) {
			readerCalls := 0
			proof, readErr := runner.ReadMetaAuthorizedWithReader(ctx, allowedSession, query, func(_ context.Context, request ReadRequest) (ReadProof, error) {
				readerCalls++
				return ReadProof{RequestID: request.RequestID, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
					ManagementClaim: request.Query.ManagementClaim,
					ReplicaID:       1, RunID: [16]byte{1}, ReadIndex: 2, ObservedTerm: 1, CommitIndex: 2, AppliedIndex: 2}, nil
			})
			if readErr != nil || proof.Value.Found || readerCalls != 1 {
				t.Fatalf("有 cluster.inspect 时应读取并返回目标不存在: proof=%+v err=%v readerCalls=%d", proof, readErr, readerCalls)
			}
		})
	}
}

func TestReplicaReplacementAuthorizedWaitGateCancelOrCloseDoesNotAppend(t *testing.T) {
	for _, mode := range []string{"cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate, session := metaAuthorizationFixture(t, meta.PermissionClusterMembership)
			runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			registerRunnerCloseDiagnostics(t, runner)
			if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatal(err)
			}
			command := replicaReplacementAuthorizationCommand()
			before, err := runner.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			gateEntered, releaseGate := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseGate) }) }
			t.Cleanup(release)
			gateDone := make(chan error, 1)
			go func() {
				gateDone <- gate.Admit(session, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionClusterMembership)}, func() error {
					close(gateEntered)
					<-releaseGate
					return nil
				})
			}()
			select {
			case <-gateEntered:
			case <-ctx.Done():
				t.Fatal("未能占用 cluster.membership AuthGate")
			}
			proposalCtx, cancelProposal := context.WithCancel(ctx)
			defer cancelProposal()
			proposalDone := make(chan error, 1)
			go func() {
				_, proposeErr := runner.ProposeAuthorized(proposalCtx, session, command)
				proposalDone <- proposeErr
			}()
			deadline := time.Now().Add(3 * time.Second)
			for len(runner.commands) != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if len(runner.commands) != 0 {
				release()
				t.Fatal("替换命令未进入真实 Meta owner")
			}
			time.Sleep(25 * time.Millisecond)
			var closeDone chan error
			if mode == "cancel" {
				cancelProposal()
			} else {
				closeDone = make(chan error, 1)
				go func() { closeDone <- runner.Close(ctx) }()
				deadline = time.Now().Add(time.Second)
				for !runner.closingRequested() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if !runner.closingRequested() {
					t.Fatal("Close 请求未在 Gate 释放前到达")
				}
			}
			release()
			if err := <-gateDone; err != nil {
				t.Fatalf("释放 cluster.membership Gate 失败: %v", err)
			}
			select {
			case proposeErr := <-proposalDone:
				if proposeErr == nil {
					t.Fatal("等待 Gate 的替换提议不应得到接纳成功")
				}
			case <-ctx.Done():
				t.Fatal("等待 Gate 的替换提议未结束")
			}
			if closeDone != nil {
				if err := <-closeDone; err != nil {
					t.Fatalf("等待 Gate 的替换提议期间关闭 Runner 失败: %v", err)
				}
			}
			after, err := runner.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			if after != before {
				t.Fatalf("取消/关闭后的替换提议仍追加 Meta log: before=%d after=%d", before, after)
			}
		})
	}
}

func TestSanitizeAuthorizedReadValueKeepsReplicaReplacementResults(t *testing.T) {
	record := meta.ReplicaReplacementRecord{ActionID: "sanitize-replacement"}
	page := &metastore.ReplicaReplacementPage{Records: []meta.ReplicaReplacementRecord{record}, AppliedIndex: 7}
	value := metastore.ReadValue{Found: true, ReplicaReplacement: &record, ReplicaReplacementPage: page}
	sanitized := sanitizeAuthorizedReadValue(value.Clone())
	if sanitized.ReplicaReplacement == nil || sanitized.ReplicaReplacement.ActionID != record.ActionID || sanitized.ReplicaReplacementPage == nil || len(sanitized.ReplicaReplacementPage.Records) != 1 || sanitized.ReplicaReplacementPage.Records[0].ActionID != record.ActionID {
		t.Fatalf("授权清理不能丢弃替换结果: %+v", sanitized)
	}
}

func TestProposeAuthorizedCancellationWhileWaitingForGateDoesNotAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate, session := metaAuthorizationFixture(t, meta.PermissionCredentialManage)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	issued, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "cancel-before-auth-append", Principal: "writer", Reason: "测试取消", RequestID: "request"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: meta.KeyID(issued.ID()), SecretHash: issued.Hash(), Principal: "candidate", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}}}
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	gateEntered, releaseGate := make(chan struct{}), make(chan struct{})
	gateDone := make(chan error, 1)
	go func() {
		gateDone <- gate.Admit(session, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionCredentialManage)}, func() error {
			close(gateEntered)
			<-releaseGate
			return nil
		})
	}()
	select {
	case <-gateEntered:
	case <-ctx.Done():
		t.Fatal("未能占用 AuthGate")
	}
	proposalCtx, cancelProposal := context.WithCancel(ctx)
	proposalDone := make(chan error, 1)
	go func() {
		_, proposeErr := r.ProposeAuthorized(proposalCtx, session, command)
		proposalDone <- proposeErr
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(r.commands) != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(r.commands) != 0 {
		cancelProposal()
		close(releaseGate)
		t.Fatal("authorized 命令未进入真实 owner")
	}
	// 给 owner 留出时间消费命令并阻塞在 AuthGate 锁上。
	time.Sleep(25 * time.Millisecond)
	cancelProposal()
	close(releaseGate)
	if err := <-gateDone; err != nil {
		t.Fatal(err)
	}
	<-proposalDone
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		after, indexErr := r.memory.LastIndex()
		if indexErr != nil {
			t.Fatal(indexErr)
		}
		if after != before {
			break
		}
		time.Sleep(time.Millisecond)
	}
	after, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Fatalf("取消后 owner 仍将命令追加到真实 Raft log: lastIndex=%d before=%d", after, before)
	}
}

func TestProposeAuthorizedCloseAndFaultWhileWaitingForGateDoNotAppend(t *testing.T) {
	for _, mode := range []string{"close", "fault"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			gate, session := metaAuthorizationFixture(t, meta.PermissionCredentialManage)
			r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(ctx)
			if err := m2bElectUntilReady(ctx, r, 1); err != nil {
				t.Fatal(err)
			}
			issued, err := auth.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "stop-before-auth-append", Principal: "writer", Reason: "测试关闭或故障", RequestID: "request"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: meta.KeyID(issued.ID()), SecretHash: issued.Hash(), Principal: "candidate", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}}}
			before, err := r.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			gateEntered, releaseGate := make(chan struct{}), make(chan struct{})
			gateDone := make(chan error, 1)
			go func() {
				gateDone <- gate.Admit(session, auth.Admission{Scope: auth.ScopeCluster, Permission: auth.Permission(meta.PermissionCredentialManage)}, func() error {
					close(gateEntered)
					<-releaseGate
					return nil
				})
			}()
			select {
			case <-gateEntered:
			case <-ctx.Done():
				t.Fatal("未能占用 AuthGate")
			}
			proposalDone := make(chan error, 1)
			go func() {
				_, proposeErr := r.ProposeAuthorized(ctx, session, command)
				proposalDone <- proposeErr
			}()
			deadline := time.Now().Add(2 * time.Second)
			for len(r.commands) != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if len(r.commands) != 0 {
				close(releaseGate)
				t.Fatal("authorized 命令未进入真实 owner")
			}
			time.Sleep(25 * time.Millisecond)
			var closeDone chan error
			if mode == "close" {
				closeDone = make(chan error, 1)
				go func() { closeDone <- r.Close(ctx) }()
				deadline = time.Now().Add(time.Second)
				for r.Status().Enabled && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
			} else {
				r.guardFault.Store(&metastore.Fault{Code: metastore.FaultIO})
			}
			close(releaseGate)
			if err := <-gateDone; err != nil {
				t.Fatal(err)
			}
			<-proposalDone
			if closeDone != nil {
				if err := <-closeDone; err != nil {
					t.Fatal(err)
				}
			}
			after, err := r.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			if after != before {
				t.Fatalf("%s 等待 Gate 时 owner 仍将命令追加到真实 Raft log: lastIndex=%d before=%d", mode, after, before)
			}
		})
	}
}

func TestReadMetaAuthorizedUsesQueueFromRejectedPolicyAuditAndAction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	authority := managementReadAuthority(t)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: authority})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err := m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	_, session, _ := managementReadFixtureRF1(t, ctx, r, meta.PermissionAuditRead)
	command := meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "rejected-missing-queue", Principal: "writer", Reason: "测试审计目标", RequestID: "request"}, UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: "queue-missing", ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(1)}}
	proposal, err := r.Propose(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("合法拒绝的策略命令未完成")
	}
	if outcome.Err != nil || outcome.Result.QueueUID != "queue-missing" || outcome.Result.AuditSequence == 0 {
		t.Fatalf("未生成目标队列明确的拒绝审计: %+v", outcome)
	}
	auditRead, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
	if err != nil {
		t.Fatal(err)
	}
	if auditRead.Value.Audit == nil || auditRead.Value.Audit.BeforeQueue != nil || auditRead.Value.Audit.AfterQueue != nil || auditRead.Value.Audit.Result.QueueUID != "queue-missing" {
		t.Fatalf("测试前提不成立：审计没有仅由 Result 指明队列: %+v", auditRead.Value.Audit)
	}
	for name, query := range map[string]metastore.Query{
		"audit":  {Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence},
		"action": {Kind: metastore.QueryAction, ActionID: meta.ActionID("rejected-missing-queue")},
	} {
		if _, err := r.ReadMetaAuthorized(ctx, session, query); err != nil {
			t.Errorf("queue.audit.read 无法读取拒绝策略 %s: %v", name, err)
		}
	}
}

func TestReadMetaAuthorizedWithReaderRejectsUnboundOrInvalidProof(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ReadProof)
	}{
		{name: "valid proof", mutate: func(*ReadProof) {}},
		{name: "management claim zero", mutate: func(p *ReadProof) { p.ManagementClaim = meta.ServiceClaim{} }},
		{name: "management claim action id", mutate: func(p *ReadProof) { p.ManagementClaim.ActionID = "other-action" }},
		{name: "management claim position", mutate: func(p *ReadProof) { p.ManagementClaim.Position.Index++ }},
		{name: "request id", mutate: func(p *ReadProof) { p.RequestID[0] ^= 1 }},
		{name: "cluster", mutate: func(p *ReadProof) { p.ClusterUID = "other-cluster" }},
		{name: "meta group", mutate: func(p *ReadProof) { p.MetaGroupUID = "other-meta" }},
		{name: "replica", mutate: func(p *ReadProof) { p.ReplicaID = 0 }},
		{name: "run", mutate: func(p *ReadProof) { p.RunID = [16]byte{} }},
		{name: "read index", mutate: func(p *ReadProof) { p.ReadIndex = 0 }},
		{name: "observed term", mutate: func(p *ReadProof) { p.ObservedTerm = 0 }},
		{name: "commit before read", mutate: func(p *ReadProof) { p.CommitIndex = p.ReadIndex - 1 }},
		{name: "applied before read", mutate: func(p *ReadProof) { p.AppliedIndex = p.ReadIndex - 1 }},
		{name: "applied after commit", mutate: func(p *ReadProof) { p.AppliedIndex = p.CommitIndex + 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			gate, session := metaAuthorizationFixture(t, meta.PermissionClusterInspect)
			r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(ctx)
			if err := m2bElectUntilReady(ctx, r, 1); err != nil {
				t.Fatal(err)
			}
			query := metastore.Query{Kind: metastore.QueryMeta}
			proof, err := r.ReadMetaAuthorizedWithReader(ctx, session, query, func(_ context.Context, request ReadRequest) (ReadProof, error) {
				valid := ReadProof{RequestID: request.RequestID, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID,
					ReplicaID: 1, RunID: [16]byte{1}, ReadIndex: 3, ObservedTerm: 1, CommitIndex: 3, AppliedIndex: 3,
					ManagementClaim: request.Query.ManagementClaim,
					Value:           metastore.ReadValue{Found: true, Meta: meta.StateMeta{ClusterUID: meta.ClusterUID("sensitive-must-not-escape")}}}
				test.mutate(&valid)
				return valid, nil
			})
			if test.name == "valid proof" {
				if err != nil || !proof.Value.Found || proof.Value.Meta.ClusterUID != "sensitive-must-not-escape" {
					t.Fatalf("合法 proof control 未通过并发布预期值: proof=%+v err=%v", proof, err)
				}
				return
			}
			if err == nil || proof.Value.Found || proof.Value.Meta.ClusterUID != "" {
				t.Fatalf("无效 ReaderProof 必须拒绝且不发布 Value: proof=%+v err=%v", proof, err)
			}
		})
	}
}

func TestReadMetaAuthorizedActionAuditSecondReadMustFinishBeforeRelease(t *testing.T) {
	for _, mode := range []string{"positive", "cancel", "sealed-authority", "runner-close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			gate, session := metaAuthorizationFixture(t, meta.PermissionAuditRead)
			r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			if err := m2bElectUntilReady(ctx, r, 1); err != nil {
				_ = r.Close(ctx)
				t.Fatal(err)
			}
			const actionID = meta.ActionID("controlled-action-read")
			command := meta.Command{Kind: meta.CmdUpdateQueuePolicy, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: actionID, Principal: "writer", Reason: "受控Action/Audit读测试", RequestID: "controlled-request"}, UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: "queue-missing", ExpectedRevision: 1, Policy: queue.DefaultTaskPolicy(1)}}
			proposal, err := r.Propose(ctx, command)
			if err != nil {
				_ = r.Close(ctx)
				t.Fatalf("构造真实Action/Audit前提失败: %v", err)
			}
			var outcome Outcome
			select {
			case outcome = <-proposal.Done:
			case <-ctx.Done():
				_ = r.Close(ctx)
				t.Fatal("真实Action/Audit命令未完成")
			}
			if outcome.Err != nil || outcome.Result.AuditSequence == 0 {
				_ = r.Close(ctx)
				t.Fatalf("真实Action/Audit前提未产生审计: %+v", outcome)
			}
			actionRead, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: actionID})
			if err != nil || !actionRead.Value.Found || actionRead.Value.Action == nil || actionRead.Value.Action.FirstResult.AuditSequence != outcome.Result.AuditSequence {
				_ = r.Close(ctx)
				t.Fatalf("真实Action回执无效: value=%+v err=%v", actionRead.Value, err)
			}
			auditRead, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
			if err != nil || !auditRead.Value.Found || auditRead.Value.Audit == nil || auditRead.Value.Audit.Validate() != nil || auditRead.Value.Audit.Context.ActionID != actionID {
				_ = r.Close(ctx)
				t.Fatalf("真实Audit记录无效: value=%+v err=%v", auditRead.Value, err)
			}
			if mode != "runner-close" {
				defer r.Close(ctx)
			}

			auditSequence := outcome.Result.AuditSequence
			firstRead := make(chan struct{})
			releaseAudit := make(chan struct{})
			requests := make(chan ReadRequest, 2)
			readCtx, cancelRead := context.WithCancel(ctx)
			defer cancelRead()
			type result struct {
				proof ReadProof
				err   error
			}
			finished := make(chan result, 1)
			go func() {
				proof, readErr := r.ReadMetaAuthorizedWithReader(readCtx, session,
					metastore.Query{Kind: metastore.QueryAction, ActionID: actionID},
					func(_ context.Context, request ReadRequest) (ReadProof, error) {
						requests <- request
						proof := ReadProof{RequestID: request.RequestID, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID,
							ManagementClaim: request.Query.ManagementClaim,
							ReplicaID:       1, RunID: [16]byte{1}, ReadIndex: 3, ObservedTerm: 1, CommitIndex: 3, AppliedIndex: 3}
						proof.Value.Found = true
						if request.Query.Kind == metastore.QueryAction {
							proof.Value.Action = &meta.ActionReceipt{ActionID: actionID, FirstResult: meta.Result{ActionID: actionID, AuditSequence: auditSequence, QueueUID: "queue-missing"}}
							return proof, nil
						}
						if request.Query.Kind != metastore.QueryAudit || request.Query.AuditSequence != auditSequence {
							return ReadProof{}, errors.New("Action 的审计二次读取未绑定原始 AuditSequence")
						}
						if mode != "positive" {
							close(firstRead)
							<-releaseAudit
						}
						proof.Value = auditRead.Value.Clone()
						return proof, nil
					})
				finished <- result{proof: proof, err: readErr}
			}()

			var actionRequest, auditRequest ReadRequest
			select {
			case actionRequest = <-requests:
			case <-ctx.Done():
				t.Fatal("Action 读取未开始")
			}
			select {
			case auditRequest = <-requests:
			case <-ctx.Done():
				t.Fatal("Action 未触发 Audit 二次读取")
			}
			if actionRequest.Query.Kind != metastore.QueryAction || actionRequest.Query.ActionID != actionID || auditRequest.Query.Kind != metastore.QueryAudit || auditRequest.Query.AuditSequence != auditSequence || actionRequest.RequestID == auditRequest.RequestID {
				t.Fatalf("Action/Audit 查询或独立 nonce 绑定错误: action=%+v audit=%+v", actionRequest, auditRequest)
			}
			if mode == "positive" {
				got := <-finished
				if got.err != nil || !got.proof.Value.Found || got.proof.Value.Action == nil || got.proof.Value.Action.ActionID != actionID {
					t.Fatalf("合法Action→Audit control 应返回预期Action Value: proof=%+v err=%v", got.proof, got.err)
				}
				return
			}
			select {
			case <-firstRead:
			case <-ctx.Done():
				t.Fatal("Audit reader 未进入受控阻塞点")
			}

			switch mode {
			case "cancel":
				cancelRead()
			case "sealed-authority":
				if _, err := gate.Seal(ctx); err != nil {
					t.Fatalf("在最终发布前封闭 authority 失败: %v", err)
				}
			case "runner-close":
				if err := r.Close(ctx); err != nil {
					t.Fatalf("在最终发布前关闭 Runner 失败: %v", err)
				}
			}
			close(releaseAudit)
			select {
			case got := <-finished:
				if got.err == nil || got.proof.Value.Found || got.proof.Value.Action != nil || got.proof.Value.Audit != nil {
					t.Fatalf("最终裁权/关闭/取消失败时不得发布Action或Audit Value: proof=%+v err=%v", got.proof, got.err)
				}
			case <-ctx.Done():
				t.Fatal("Action/Audit授权读取未结束")
			}
		})
	}
}

func TestProposeAuthorizedOverridesAdminPrincipal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	authority := managementReadAuthority(t)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: authority})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, r)
	if err := m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	gate, session, _ := managementReadFixtureRF1(t, ctx, r, meta.PermissionCredentialManage)
	issued, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "create-credential-authorized", Principal: "forged-principal", Reason: "测试", RequestID: "request"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: meta.KeyID(issued.ID()), SecretHash: issued.Hash(), Principal: "candidate", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}}}
	proposal, err := r.ProposeAuthorized(ctx, session, command)
	if err != nil {
		t.Fatal(err)
	}
	var outcome Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatal("Meta命令未提交")
	}
	if outcome.Err != nil {
		t.Fatal(outcome.Err)
	}
	read, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence})
	if err != nil {
		t.Fatal(err)
	}
	if !read.Value.Found || read.Value.Audit == nil || read.Value.Audit.Context.Principal != session.Principal() {
		t.Fatalf("审计主体未由session覆盖: %+v", read.Value.Audit)
	}
	credentialRead, err := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryCredential, KeyID: session.KeyID()})
	if err != nil {
		t.Fatal(err)
	}
	if credentialRead.Value.Credential != nil && credentialRead.Value.Credential.SecretHash != ([32]byte{}) {
		t.Fatal("授权读取泄露了credential secret hash")
	}
	claim, err := gate.ExecutionClaim(session)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}); !errors.Is(err, auth.ErrPermissionDenied) {
		t.Fatalf("AuthSnapshot不应通过通用授权读接口: %v", err)
	}
}

func registerRunnerCloseDiagnostics(t *testing.T, r *Runner) {
	t.Helper()
	t.Cleanup(func() {
		status := r.Status()
		stateMeta, stateErr := r.store.Meta()
		directory := r.directory
		directoryState := fmt.Sprintf("root=%q runDir=%q walDir=%q", directory.Root(), directory.RunDir(), directory.WALDir())
		walType := fmt.Sprintf("%T", r.wal)

		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		closeErr := r.Close(cleanupCtx)
		if closeErr == nil {
			return
		}
		t.Errorf("Runner.Close 失败: %v; fault=%+v; stateMeta=%+v stateErr=%v; wal=%s; directory={%s}", closeErr, status.Fault, stateMeta, stateErr, walType, directoryState)
		for _, cause := range joinedErrorLeaves(closeErr) {
			t.Errorf("Runner.Close cause: %v", cause)
		}
	})
}

func joinedErrorLeaves(err error) []error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var leaves []error
		for _, child := range joined.Unwrap() {
			leaves = append(leaves, joinedErrorLeaves(child)...)
		}
		return leaves
	}
	if child := errors.Unwrap(err); child != nil {
		return joinedErrorLeaves(child)
	}
	return []error{err}
}

func TestSanitizeAuthorizedReadValueRemovesNestedCredentialHashes(t *testing.T) {
	secret := [32]byte{1, 2, 3}
	value := metastore.ReadValue{Credential: &meta.CredentialRecord{SecretHash: secret}, Audit: &meta.AuditRecord{BeforeCredential: &meta.CredentialRecord{SecretHash: secret}, AfterCredential: &meta.CredentialRecord{SecretHash: secret}}}
	got := sanitizeAuthorizedReadValue(value)
	if got.Credential.SecretHash != ([32]byte{}) || got.Audit.BeforeCredential.SecretHash != ([32]byte{}) || got.Audit.AfterCredential.SecretHash != ([32]byte{}) {
		t.Fatal("授权读取的嵌套视图包含credential secret hash")
	}
}

func TestPolicyRolloutPageAuthorizationUsesItsActualQueue(t *testing.T) {
	query := metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: "rollout-page", Limit: 1}
	value := metastore.ReadValue{Found: true, PolicyRolloutPage: &metastore.PolicyRolloutPage{ActionID: "rollout-page", QueueUID: "actual-queue", Status: meta.WorkflowPending}}
	request, err := metaReadRequest(query, value)
	if err != nil {
		t.Fatalf("PolicyRollout page 的资源范围无法派生: %v", err)
	}
	if request.Scope != auth.ScopeMeta || request.QueueUID != "actual-queue" || request.Permission != auth.Permission(meta.PermissionQueueInspect) {
		t.Fatalf("分页授权未使用页面实际 QueueUID/queue.inspect: %+v", request)
	}
}

func TestProposeAuthorizedRejectsCredentialMutationWithoutGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	gate, session := metaAuthorizationFixture(t)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	issued, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	command := meta.Command{Kind: meta.CmdCreateCredential, ClusterUID: "cluster-m2b", MetaGroupUID: "meta-m2b", Admin: &meta.AdminContext{ActionID: "create-credential", Principal: "forged-principal", Reason: "测试", RequestID: "request"}, CreateCredential: &meta.CreateCredentialInput{Credential: meta.CredentialRecord{ID: meta.KeyID(issued.ID()), SecretHash: issued.Hash(), Principal: "candidate", Roles: []meta.RoleID{"empty"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}}}
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	_, proposeErr := r.ProposeAuthorized(ctx, session, command)
	after, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if proposeErr == nil || after != before {
		t.Fatalf("无 credential.manage grant 的账号变更仍被 Meta owner 接纳: err=%v lastIndex=%d before=%d", proposeErr, after, before)
	}
}
