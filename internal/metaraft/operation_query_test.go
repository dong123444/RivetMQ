package metaraft

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestOperationQueryRequiresClusterInspectBeforeReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := metaAuthorizationFixture(t)
	runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	readerCalls := 0
	_, err = runner.ReadMetaAuthorizedWithReader(ctx, session, metastore.Query{Kind: metastore.QueryOperation, ActionID: "missing-operation"}, func(context.Context, ReadRequest) (ReadProof, error) {
		readerCalls++
		return ReadProof{}, nil
	})
	if !errors.Is(err, auth.ErrPermissionDenied) || readerCalls != 0 {
		t.Fatalf("没有 cluster.inspect 时必须在 reader 前拒绝，包括 missing: err=%v readerCalls=%d", err, readerCalls)
	}
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOperationQueryAllowsAuthorizedMissingAndRejectsBadProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate, session := metaAuthorizationFixture(t, meta.PermissionClusterInspect)
	runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	query := metastore.Query{Kind: metastore.QueryOperation, ActionID: "missing-operation"}
	proof, err := runner.ReadMetaAuthorizedWithReader(ctx, session, query, func(_ context.Context, request ReadRequest) (ReadProof, error) {
		return validOperationQueryProof(runner, request), nil
	})
	if err != nil || proof.Value.Found || proof.Value.Operation != nil {
		t.Fatalf("cluster.inspect 应允许线性 NOT_FOUND 查询: proof=%+v err=%v", proof, err)
	}
	proof, err = runner.ReadMetaAuthorizedWithReader(ctx, session, query, func(_ context.Context, request ReadRequest) (ReadProof, error) {
		bad := validOperationQueryProof(runner, request)
		bad.RequestID[0]++
		bad.Value.Found = true
		return bad, nil
	})
	if err == nil || proof.Value.Found || proof.Value.Operation != nil {
		t.Fatalf("无效 proof 不得发布 NOT_FOUND/操作值: proof=%+v err=%v", proof, err)
	}
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOperationQueryReleaseRechecksAuthorizationAndDoesNotAppend(t *testing.T) {
	for _, mode := range []string{"cancel", "revoke", "close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate, session, secret := metaAuthorizationFixtureWithSecret(t, meta.PermissionClusterInspect)
			runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: boundMetaAuthority(t, gate)})
			if err != nil {
				t.Fatal(err)
			}
			registerRunnerCloseDiagnostics(t, runner)
			if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
				t.Fatal(err)
			}
			before, err := runner.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			readerStarted, releaseReader := make(chan struct{}), make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(releaseReader) }) }
			t.Cleanup(release)
			readCtx, cancelRead := context.WithCancel(ctx)
			defer cancelRead()
			readDone := make(chan error, 1)
			go func() {
				_, readErr := runner.ReadMetaAuthorizedWithReader(readCtx, session,
					metastore.Query{Kind: metastore.QueryOperation, ActionID: "missing-operation"},
					func(_ context.Context, request ReadRequest) (ReadProof, error) {
						close(readerStarted)
						<-releaseReader
						return validOperationQueryProof(runner, request), nil
					})
				readDone <- readErr
			}()
			select {
			case <-readerStarted:
			case <-ctx.Done():
				t.Fatal("QueryOperation 未进入 reader")
			}
			var closeDone chan error
			switch mode {
			case "cancel":
				cancelRead()
			case "revoke":
				revokeClusterInspectForReplacementTest(t, gate, secret)
			case "close":
				closeDone = make(chan error, 1)
				go func() { closeDone <- runner.Close(ctx) }()
				deadline := time.Now().Add(time.Second)
				for !runner.closingRequested() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if !runner.closingRequested() {
					t.Fatal("Close 请求未在授权 reader 释放前到达")
				}
			}
			release()
			if closeDone != nil {
				if err := <-closeDone; err != nil {
					t.Fatalf("关闭 Runner 失败: %v", err)
				}
			}
			select {
			case readErr := <-readDone:
				if readErr == nil {
					t.Fatal("取消、撤权或关闭后仍发布了 QueryOperation 结果")
				}
			case <-ctx.Done():
				t.Fatal("QueryOperation 结果发布复检未结束")
			}
			after, err := runner.memory.LastIndex()
			if err != nil || before != after {
				t.Fatalf("只读授权查询不得追加 Raft 日志: before=%d after=%d err=%v", before, after, err)
			}
			_ = runner.Close(context.Background())
		})
	}
}

func TestOperationQueryWithoutRF3QuorumNeverReturnsAuthoritativeNotFound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	mesh := &m2bMesh{runners: map[uint64]*Runner{}, queues: map[uint64][]meshMessage{}, offline: map[uint64]bool{}, partitioned: map[uint64]bool{}}
	authority := managementReadAuthority(t)
	for id := uint64(1); id <= 3; id++ {
		runner, err := Open(Options{DataDir: t.TempDir(), Identity: m2bRF3Identity(id), Transport: mesh, ManualTicks: true, ManagementAuthority: authority})
		if err != nil {
			t.Fatal(err)
		}
		registerRunnerCloseDiagnostics(t, runner)
		mesh.runners[id] = runner
	}
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatal(err)
	}
	leader := m2bReadyLeader(mesh)
	commands, replacement, _ := replicaReplacementPlanCommands(t, leader.identity.ClusterUID, leader.identity.MetaGroupUID)
	for _, command := range commands {
		if err := m2bProposeCommitted(ctx, mesh, leader, command); err != nil {
			t.Fatalf("准备真实 RF3 replacement fixture 失败: %s: %v", command.Kind, err)
		}
	}
	commit := func(command meta.Command) meta.Result {
		if err := m2bProposeCommitted(ctx, mesh, leader, command); err != nil {
			t.Fatalf("提交 RF3 management read fixture 命令失败: %s: %v", command.Kind, err)
		}
		read, err := leader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID})
		if err != nil || !read.Value.Found || read.Value.Action == nil {
			t.Fatalf("读取 RF3 fixture 命令的首次结果失败: action=%s value=%+v err=%v", command.Admin.ActionID, read.Value, err)
		}
		return read.Value.Action.FirstResult
	}
	read := func(query metastore.Query) metastore.ReadValue {
		value, err := leader.ReadLocal(ctx, query)
		if err != nil {
			t.Fatalf("读取 RF3 management read fixture 状态失败: query=%+v err=%v", query, err)
		}
		return value.Value
	}
	gate, session, rawSecret := managementReadFixture(t, leader, commit, read, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	result := proposeReplicaReplacementRF3(t, ctx, mesh, leader, session, replacement)
	if result.Code != meta.CodeApplied {
		t.Fatalf("准备 RF3 replacement 意图失败: %+v", result)
	}
	if err := m2bWait(ctx, mesh, func() bool {
		for _, runner := range mesh.runners {
			if runner.Status().AppliedIndex < result.AppliedPosition.Index {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("RF3 replacement 未在全部 voter 应用: %v", err)
	}
	session = refreshOperationQueryFixtureSessionRF3(t, ctx, mesh, leader, gate, rawSecret, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	mesh.mu.Lock()
	for id := range mesh.runners {
		if id != leader.identity.ReplicaID {
			mesh.offline[id] = true
		}
	}
	mesh.mu.Unlock()
	readCtx, cancelRead := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancelRead()
	readerCalls := 0
	proof, err := leader.ReadMetaAuthorizedWithReader(readCtx, session,
		metastore.Query{Kind: metastore.QueryOperation, ActionID: "operation-missing-no-quorum"},
		func(readCtx context.Context, request ReadRequest) (ReadProof, error) {
			readerCalls++
			return m2bReadLinearizable(readCtx, mesh, leader, request)
		})
	if err == nil || readerCalls != 1 || proof.Value.Found || proof.Value.Operation != nil {
		t.Fatalf("没有 RF3 quorum 时必须真实执行 reader 并拒绝权威 NOT_FOUND: proof=%+v err=%v readerCalls=%d", proof, err, readerCalls)
	}
	mesh.mu.Lock()
	for id := range mesh.runners {
		mesh.offline[id] = false
	}
	mesh.mu.Unlock()
	if err := m2bWait(ctx, mesh, func() bool { return m2bReadyLeader(mesh) != nil }); err != nil {
		t.Fatalf("恢复 RF3 quorum 失败: %v", err)
	}
	oldLeader := leader.identity.ReplicaID
	mesh.mu.Lock()
	mesh.offline[oldLeader] = true
	mesh.mu.Unlock()
	newLeader, err := m2bWaitStableLeader(ctx, mesh, oldLeader)
	if err != nil {
		t.Fatalf("QueryOperation 前 RF3 切主失败: %v", err)
	}
	session = refreshOperationQueryFixtureSessionRF3(t, ctx, mesh, newLeader, gate, rawSecret, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	query := metastore.Query{Kind: metastore.QueryOperation, ActionID: replacement.Admin.ActionID}
	readCtx, cancelRead = context.WithTimeout(ctx, 10*time.Second)
	defer cancelRead()
	recovered, err := newLeader.ReadMetaAuthorizedWithReader(readCtx, session, query, func(readCtx context.Context, request ReadRequest) (ReadProof, error) {
		return m2bReadLinearizable(readCtx, mesh, newLeader, request)
	})
	if err != nil || !recovered.Value.Found || recovered.Value.Operation == nil || recovered.Value.Operation.Execution == nil || recovered.Value.Operation.Execution.Phase != "PLANNED" || recovered.Value.Operation.FirstResult.AppliedPosition != result.AppliedPosition {
		t.Fatalf("RF3 新 leader 未恢复原始首次结果与 PLANNED 查询: proof=%+v err=%v", recovered, err)
	}
	lock, err := newLeader.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: replacement.BeginReplicaReplacement.PartitionUID})
	if err != nil || !lock.Value.Found || lock.Value.ReplicaReplacement == nil || lock.Value.ReplicaReplacement.ActionID != replacement.Admin.ActionID {
		t.Fatalf("RF3 切主后活动锁必须仍保留: value=%+v err=%v", lock.Value, err)
	}
	for _, runner := range mesh.runners {
		if closeErr := runner.Close(context.Background()); closeErr != nil {
			t.Errorf("关闭 RF3 runner 失败: %v", closeErr)
		}
	}
}

func TestOperationQueryPreservesFirstReceiptAcrossRF1WALRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	root := t.TempDir()
	authority := managementReadAuthority(t)
	options := Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true, ManagementAuthority: authority}
	runner, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	commands, replacement, _ := replicaReplacementPlanCommands(t, options.Identity.ClusterUID, options.Identity.MetaGroupUID)
	commitReplicaReplacementPlanRF1(t, ctx, runner, commands)
	gate, session, rawSecret := managementReadFixtureRF1(t, ctx, runner, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	replacement.Admin.Principal = session.Principal()
	result := proposeReplicaReplacementRF1(t, ctx, runner, session, replacement)
	if result.Code != meta.CodeApplied {
		t.Fatalf("RF1 replacement intent 未提交: %+v", result)
	}
	session = refreshOperationQueryFixtureSessionRF1(t, ctx, runner, gate, rawSecret, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	query := metastore.Query{Kind: metastore.QueryOperation, ActionID: replacement.Admin.ActionID}
	first, err := readOperationAuthorizedRF1(ctx, runner, session, query)
	if err != nil || !first.Value.Found || first.Value.Operation == nil || first.Value.Operation.Execution == nil || first.Value.Operation.Execution.Phase != "PLANNED" || first.Value.Operation.FirstResult.AppliedPosition != result.AppliedPosition {
		t.Fatalf("RF1 提交后首次操作查询失败: proof=%+v err=%v", first, err)
	}
	if err := runner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	runner, err = Open(options)
	if err != nil {
		t.Fatalf("RF1 WAL 重开失败: %v", err)
	}
	registerRunnerCloseDiagnostics(t, runner)
	if err := m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	session = refreshOperationQueryFixtureSessionRF1(t, ctx, runner, gate, rawSecret, meta.PermissionClusterInspect, meta.PermissionClusterMembership)
	recovered, err := readOperationAuthorizedRF1(ctx, runner, session, query)
	if err != nil || !recovered.Value.Found || recovered.Value.Operation == nil || recovered.Value.Operation.Execution == nil || recovered.Value.Operation.Execution.Phase != "PLANNED" || recovered.Value.Operation.FirstResult != first.Value.Operation.FirstResult {
		t.Fatalf("RF1 WAL 重开改变首次结果或执行视图: proof=%+v first=%+v err=%v", recovered, first.Value.Operation, err)
	}
	lock, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: replacement.BeginReplicaReplacement.PartitionUID})
	if err != nil || !lock.Value.Found || lock.Value.ReplicaReplacement == nil || lock.Value.ReplicaReplacement.ActionID != replacement.Admin.ActionID {
		t.Fatalf("RF1 WAL 重开后活动锁必须保留: value=%+v err=%v", lock.Value, err)
	}
}

func readOperationAuthorizedRF1(ctx context.Context, runner *Runner, session auth.Session, query metastore.Query) (ReadProof, error) {
	type response struct {
		proof ReadProof
		err   error
	}
	done := make(chan response, 1)
	go func() {
		proof, err := runner.ReadMetaAuthorized(ctx, session, query)
		done <- response{proof: proof, err: err}
	}()
	for {
		select {
		case value := <-done:
			return value.proof, value.err
		default:
		}
		if err := runner.Tick(ctx); err != nil {
			return ReadProof{}, err
		}
		select {
		case value := <-done:
			return value.proof, value.err
		case <-ctx.Done():
			return ReadProof{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func refreshOperationQueryFixtureSessionRF3(t *testing.T, ctx context.Context, mesh *m2bMesh, runner *Runner, gate *auth.Gate, rawSecret string, permissions ...meta.Permission) auth.Session {
	t.Helper()
	return refreshOperationQueryFixtureSession(t, ctx, runner, gate, rawSecret, permissions, func(requestID [16]byte) (ReadProof, error) {
		return m2bReadLinearizable(ctx, mesh, runner, ReadRequest{RequestID: requestID, Query: metastore.Query{Kind: metastore.QueryMeta}})
	})
}

func refreshOperationQueryFixtureSessionRF1(t *testing.T, ctx context.Context, runner *Runner, gate *auth.Gate, rawSecret string, permissions ...meta.Permission) auth.Session {
	t.Helper()
	return refreshOperationQueryFixtureSession(t, ctx, runner, gate, rawSecret, permissions, func(requestID [16]byte) (ReadProof, error) {
		return readMetaLinearizableRF1(ctx, runner, ReadRequest{RequestID: requestID, Query: metastore.Query{Kind: metastore.QueryMeta}})
	})
}

func refreshOperationQueryFixtureSession(t *testing.T, ctx context.Context, runner *Runner, gate *auth.Gate, rawSecret string, permissions []meta.Permission, read func([16]byte) (ReadProof, error)) auth.Session {
	t.Helper()
	request, err := gate.BeginProof(nil)
	if err != nil {
		t.Fatalf("为操作查询 fixture 刷新授权开始 proof 失败: %v", err)
	}
	readProof, err := read(request.ID())
	if err != nil {
		t.Fatalf("刷新授权时获取真实 Meta ReadIndex 失败: %v", err)
	}
	if readProof.RequestID != request.ID() {
		t.Fatalf("刷新授权的 ReadIndex proof 与 Gate 请求 ID 不绑定: readRequest=%x gateRequest=%x", readProof.RequestID, request.ID())
	}
	status := runner.Status()
	if readProof.ClusterUID != runner.identity.ClusterUID || readProof.MetaGroupUID != runner.identity.MetaGroupUID ||
		readProof.ReplicaID != runner.identity.ReplicaID || readProof.RunID == ([16]byte{}) || readProof.RunID != status.RunID ||
		readProof.ReadIndex == 0 || readProof.ObservedTerm == 0 || readProof.CommitIndex < readProof.AppliedIndex ||
		readProof.AppliedIndex < readProof.ReadIndex || !readProof.Value.Found || readProof.Value.Meta.ClusterUID != readProof.ClusterUID {
		t.Fatalf("操作查询 fixture 刷新 proof 未绑定当前 runner 或索引边界无效: proof=%+v status=%+v", readProof, status)
	}
	keyID, secretHash, err := auth.ParseAPIKey(rawSecret)
	if err != nil {
		t.Fatalf("解析操作查询 fixture key 失败: %v", err)
	}
	sessionRead, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: "node-1"})
	if err != nil || !sessionRead.Value.Found || sessionRead.Value.ServiceSession == nil || sessionRead.Value.ServiceSession.Validate() != nil {
		t.Fatalf("读取操作查询 fixture 的真实 service session 失败: value=%+v err=%v", sessionRead.Value, err)
	}
	serviceSession := *sessionRead.Value.ServiceSession
	serviceRead, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryService, Instance: serviceSession.Instance})
	if err != nil || !serviceRead.Value.Found || serviceRead.Value.Service == nil || serviceRead.Value.Service.Validate() != nil {
		t.Fatalf("读取操作查询 fixture 的真实 service 失败: value=%+v err=%v", serviceRead.Value, err)
	}
	service := *serviceRead.Value.Service
	identity := auth.InstanceIdentity{
		ClusterUID: readProof.ClusterUID, MetaGroupUID: readProof.MetaGroupUID,
		Instance: serviceSession.Instance, PublicKey: serviceSession.PublicKey, Use: meta.AuthorityManagement,
		Claim: meta.ServiceClaim{ClusterUID: serviceSession.ClusterUID, MetaGroupUID: readProof.MetaGroupUID,
			Instance: serviceSession.Instance, PublicKey: serviceSession.PublicKey,
			ActionID: serviceSession.ClaimActionID, Position: serviceSession.ClaimPosition},
	}
	role := meta.RoleRecord{ID: "empty", Revision: 1}
	for _, permission := range permissions {
		role.Grants = append(role.Grants, meta.Grant{
			Permission: permission,
			Resource:   meta.Resource{Kind: meta.ResourceCluster, ClusterUID: identity.ClusterUID},
		})
	}
	credential := meta.CredentialRecord{
		ID: meta.KeyID(keyID), SecretHash: secretHash, Principal: "writer", Roles: []meta.RoleID{"empty"},
		Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1,
	}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatalf("计算操作查询 fixture security digest 失败: %v", err)
	}
	snapshot := auth.Snapshot{
		ClusterUID: identity.ClusterUID, Claim: identity.Claim, Use: identity.Use,
		Security:       meta.SecurityState{Initialized: true, Epoch: 1, Digest: digest},
		Credentials:    []meta.CredentialRecord{credential},
		Roles:          []meta.RoleRecord{role},
		Instance:       service,
		ServiceSession: &serviceSession,
	}
	proof := auth.AuthorityProof{
		RequestID: request.ID(), ClusterUID: readProof.ClusterUID, MetaGroupUID: readProof.MetaGroupUID,
		ReplicaID: readProof.ReplicaID, RunID: readProof.RunID, ReadIndex: readProof.ReadIndex,
		ObservedTerm: readProof.ObservedTerm, CommitIndex: readProof.CommitIndex, AppliedIndex: readProof.AppliedIndex,
		Claim: identity.Claim, Use: identity.Use, Snapshot: snapshot,
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatalf("用真实 Meta ReadIndex 刷新操作查询 fixture 授权失败: %v", err)
	}
	session, err := gate.Authenticate(rawSecret)
	if err != nil {
		t.Fatalf("用刷新后的操作查询 fixture 授权重新认证失败: %v", err)
	}
	return session
}

func readMetaLinearizableRF1(ctx context.Context, runner *Runner, request ReadRequest) (ReadProof, error) {
	type response struct {
		proof ReadProof
		err   error
	}
	done := make(chan response, 1)
	go func() {
		proof, err := runner.ReadLinearizable(ctx, request)
		done <- response{proof: proof, err: err}
	}()
	for {
		select {
		case value := <-done:
			return value.proof, value.err
		default:
		}
		if err := runner.Tick(ctx); err != nil {
			return ReadProof{}, err
		}
		select {
		case value := <-done:
			return value.proof, value.err
		case <-ctx.Done():
			return ReadProof{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func validOperationQueryProof(runner *Runner, request ReadRequest) ReadProof {
	return ReadProof{RequestID: request.RequestID, ClusterUID: runner.identity.ClusterUID, MetaGroupUID: runner.identity.MetaGroupUID,
		ManagementClaim: request.Query.ManagementClaim,
		ReplicaID:       1, RunID: [16]byte{1}, ReadIndex: 2, ObservedTerm: 1, CommitIndex: 2, AppliedIndex: 2}
}
