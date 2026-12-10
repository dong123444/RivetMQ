package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
)

type dataServiceBootstrapper interface {
	BootstrapDataService(context.Context) error
}

func TestDataServiceRequiresExplicitCurrentSession(t *testing.T) {
	a, d, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result, err := a.ActivateDataNode(ctx, meta.AdminContext{ActionID: "session-required-activate", Principal: "test", Reason: "服务会话前置"}, receipt)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活失败: %+v %v", result, err)
	}
	if err := d.BootstrapDataService(ctx); err == nil || d.registered.Load() || d.authInstalled.Load() {
		t.Fatalf("没有显式claim时不能登记或安装authority: err=%v registered=%v installed=%v", err, d.registered.Load(), d.authInstalled.Load())
	}
	proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || proof.Value.Found {
		t.Fatalf("未claim不能留下服务记录: found=%v err=%v", proof.Value.Found, err)
	}
}

func claimDataServiceForTest(t *testing.T, ctx context.Context, controller, data *Runtime, action meta.ActionID, epoch uint64, oldBoot [16]byte) (meta.BeginServiceTakeoverInput, meta.Result) {
	t.Helper()
	admin := meta.AdminContext{ActionID: action, Principal: "test", Reason: "显式服务接管测试"}
	input, err := data.PrepareServiceStart(ctx, admin, epoch, oldBoot)
	if err != nil {
		t.Fatalf("准备当前Boot接管输入失败: %v", err)
	}
	result, err := controller.BeginServiceTakeover(ctx, admin, input)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("显式会话claim失败: %+v %v", result, err)
	}
	return input, result
}

func TestDataServiceTakeoverBindsNewBootAndPreservesHistory(t *testing.T) {
	_, a, d := dataServiceJournalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	// 统一启动已提交真实原动作；从权威审计取原输入，不能另造同epoch申请冒充重试。
	originalStart := func(runtime *Runtime) (meta.AdminContext, meta.BeginServiceTakeoverInput) {
		t.Helper()
		owned := waitServiceOwnedForTest(t, ctx, runtime)
		proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: owned.AuditSequence})
		if err != nil || proof.Value.Audit == nil || proof.Value.Audit.ServiceSessionRequest == nil || proof.Value.Audit.Context.ActionID != owned.Claim.ActionID {
			t.Fatal("缺少原启动审计", err)
		}
		return proof.Value.Audit.Context, proof.Value.Audit.ServiceSessionRequest.Clone()
	}
	firstAdmin, oldInput := originalStart(d)
	first, err := a.BeginServiceTakeover(ctx, firstAdmin, oldInput)
	if err != nil || first.Code != meta.CodeApplied || first.Revision != 1 {
		t.Fatalf("同原动作确认失败: %+v %v", first, err)
	}
	if err := d.BootstrapDataService(ctx); err != nil {
		t.Fatal(err)
	}
	oldInstance, oldKey := securityInstance(d), d.sessionSigner.PublicKey()
	oldRegistration, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: oldInstance, ProofNonce: oldInput.Start.Nonce})
	if err != nil {
		t.Fatal(err)
	}
	changedRegistration, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: oldInstance, ProofNonce: [16]byte{77}})
	if err != nil {
		t.Fatal(err)
	}
	// 使用真实journal中的原始命令，避免手工猜测Admin内容或指纹。
	entries, err := d.loadDataServiceJournal()
	if err != nil || len(entries) == 0 {
		t.Fatalf("缺少真实服务journal: %v", err)
	}
	var oldCommand meta.Command
	for _, entry := range entries {
		if entry.Command.Kind == meta.CmdRegisterService {
			oldCommand = entry.Command.Clone()
		}
	}
	if oldCommand.Admin == nil {
		t.Fatal("缺少原始登记Command")
	}
	service, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: oldInstance})
	if err != nil || service.Value.Service == nil || service.Value.Service.ManagementInstall == nil {
		t.Fatalf("缺少旧Install: %v", err)
	}
	oldInstall := service.Value.Service.ManagementInstall.Clone()
	oldStop, err := d.sealExternalAndJoin(ctx)
	if err != nil {
		t.Fatalf("准备真实封口后的历史Stop失败: %v", err)
	}
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	next := openDataRuntimeFixture(t, d.options)
	nextAdmin, nextInput := originalStart(next)
	if claim := next.serviceClaim.Load(); claim == nil || claim.Instance.BootID == oldInstance.BootID || claim.Instance.ServiceEpoch != oldInstance.ServiceEpoch+1 || next.registered.Load() {
		t.Fatal("新Boot未获得独立新代次，或继承了旧登记", claim)
	}
	if _, err := a.BeginServiceTakeover(ctx, meta.AdminContext{ActionID: "old-boot-new-action", Principal: "test", Reason: "反向挑战拒绝旧Boot"}, oldInput); err == nil {
		t.Fatal("新Action不能以已退出旧Boot回执通过反向挑战")
	}
	absent, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "old-boot-new-action"})
	if err != nil || absent.Value.Found {
		t.Fatalf("反向挑战失败不应提交接管: %v", err)
	}
	staleAdmin := meta.AdminContext{ActionID: "stale-takeover", Principal: "test", Reason: "固定CAS冲突"}
	input, err := next.PrepareServiceStart(ctx, staleAdmin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := a.BeginServiceTakeover(ctx, staleAdmin, input)
	if err != nil || conflict.Code != meta.CodeConflict {
		t.Fatalf("错误期望应返回明确冲突: %+v %v", conflict, err)
	}
	second, err := a.BeginServiceTakeover(ctx, nextAdmin, nextInput)
	if err != nil || second.Code != meta.CodeApplied || second.Revision != 2 {
		t.Fatalf("代次没有递增: %+v", second)
	}
	if err := next.BootstrapDataService(ctx); err != nil {
		t.Fatalf("当前新Boot引导失败: %v", err)
	}
	// 同证书真实网络发送旧Boot信封/签名；不是两个同时运行的Broker进程。
	staleRequest := func(control raftplane.ControlRequest) (raftplane.SessionResponse, error) {
		request := raftplane.SessionRequest{Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(next.options.ClusterUID), MetaGroupUID: string(next.options.MetaGroupUID), FromNodeUID: string(next.options.NodeUID), ToNodeUID: string(a.options.NodeUID), ControllerReplicaID: localMetaReplica(a.options), FromBootID: oldInstance.BootID, Nonce: control.Nonce, MetaBootstrapDigest: next.options.metaBootstrapDigest()}, Control: control}
		if raftplane.IsSessionRead(control.Kind) {
			digest, err := raftplane.SessionReadDigest(request)
			if err != nil {
				return raftplane.SessionResponse{}, err
			}
			request.ReadProofSignature, err = d.sessionSigner.SignSessionRead(digest)
			if err != nil {
				return raftplane.SessionResponse{}, err
			}
		}
		return next.client.Session(ctx, request)
	}
	for _, request := range []raftplane.ControlRequest{
		{Kind: raftplane.ControlRegisterService, Nonce: oldRegistration.ProofNonce, Registration: &oldRegistration},
		{Kind: raftplane.ControlRecordServiceInstall, Nonce: oldInstall.Nonce, Install: &meta.RecordServiceInstallInput{Receipt: oldInstall}},
	} {
		original, err := a.securityControlCommand(request)
		if err != nil {
			t.Fatal(err)
		}
		history, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: original.Admin.ActionID})
		if err != nil || history.Value.Action == nil {
			t.Fatalf("缺少已提交原动作: %v", err)
		}
		replayed, err := staleRequest(request)
		if err != nil || replayed.Control.Result == nil || *replayed.Control.Result != history.Value.Action.FirstResult {
			t.Fatalf("退休Boot重发已提交原动作应返回首次历史结果: kind=%s result=%+v err=%v", request.Kind, replayed.Control.Result, err)
		}
	}
	for _, request := range []raftplane.ControlRequest{
		{Kind: raftplane.ControlRegisterService, Nonce: changedRegistration.ProofNonce, Registration: &changedRegistration},
		{Kind: raftplane.ControlAuthority, Nonce: [16]byte{45}, Authority: &raftplane.AuthorityRequest{Claim: oldRegistration.Claim, Use: meta.AuthorityManagement, Instance: oldInstance, PublicKey: oldKey}},
	} {
		if _, err := staleRequest(request); err == nil {
			t.Fatalf("退休Boot仍能取得当前授权或写资格: %s", request.Kind)
		} else {
			t.Logf("旧Boot请求%s返回: %v", request.Kind, err)
		}
		if _, err := a.resolveBootstrapPeer(ctx, string(next.options.NodeUID)); err != nil {
			t.Fatalf("旧Boot请求%s后动态身份候选应仍有效: %v", request.Kind, err)
		}
	}
	history, err := next.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlServiceAction, Nonce: [16]byte{46}, ServiceAction: &oldCommand})
	if err != nil || history.Proof == nil || history.Proof.Value.Action == nil || history.Proof.Value.Action.ActionID != oldCommand.Admin.ActionID {
		t.Fatalf("退休后仍须能查询原签名历史动作: %+v %v", history.Proof, err)
	}
	stopped, err := staleRequest(raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceStop, Nonce: oldStop.Nonce, Stop: &meta.RecordServiceStopInput{Receipt: oldStop}})
	if err != nil || stopped.Control.Result == nil || stopped.Control.Result.Code != meta.CodeApplied {
		t.Fatalf("退休Boot真实历史Stop仍应允许补交: %+v %v", stopped.Control.Result, err)
	}
	replayed, err := a.BeginServiceTakeover(ctx, firstAdmin, oldInput)
	if err != nil || replayed != first {
		t.Fatalf("旧接管动作应只返回历史原结果: %+v %v", replayed, err)
	}
	changed := oldInput.Clone()
	changed.ExpectedEpoch = 1
	changed.ExpectedBootID = oldInstance.BootID
	if _, err := a.BeginServiceTakeover(ctx, firstAdmin, changed); err == nil {
		t.Fatal("同Action不同原命令必须冲突")
	}
	current, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: next.options.NodeUID})
	if err != nil || current.Value.ServiceSession == nil || current.Value.ServiceSession.Epoch != 2 || current.Value.ServiceSession.Instance != securityInstance(next) {
		t.Fatalf("历史查询或旧动作重放改变当前所有者: %+v %v", current.Value.ServiceSession, err)
	}
}

func TestDataServiceJournalPersistsBeforeNetwork(t *testing.T) {
	network := newProcessNetwork(t, 2)
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	instance := meta.ServiceInstanceID{NodeUID: d.options.NodeUID, ServiceEpoch: 1, BootID: d.bootID}
	offlineClaim := meta.ServiceClaim{ClusterUID: d.options.ClusterUID, MetaGroupUID: d.options.MetaGroupUID, Instance: instance, PublicKey: d.sessionSigner.PublicKey(), ActionID: "offline-source-claim", Position: queue.Position{Index: 1}}
	input, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: offlineClaim, Instance: instance, ProofNonce: d.registrationNonce})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = d.proposeTypedControl(ctx, raftplane.ControlRegisterService, raftplane.ControlRequest{Nonce: input.ProofNonce, Registration: &input})
	cancel()
	if err == nil {
		t.Fatal("controller离线时不应得到明确写结果")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err := bbolt.Open(filepath.Join(d.options.DataDir, "node-state.db"), 0600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte("service-journal"))
		if bucket == nil || len(bucket.Get([]byte(securityAction("service-register", instance)))) == 0 {
			return errors.New("网络请求前应持久保存原服务登记命令，离线失败后不能丢失")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDataServiceJournalCrossBootResolveAfterAppliedResponseTimeout(t *testing.T) {
	for _, kind := range []meta.CommandKind{meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop} {
		t.Run(string(kind), func(t *testing.T) {
			type writeNotice struct {
				command meta.Command
				result  meta.Result
			}
			previousHook := securityTestHooks.AfterNodeSessionWriteResult
			t.Cleanup(func() { securityTestHooks.AfterNodeSessionWriteResult = previousHook })
			entered := make(chan writeNotice, 1)
			release := make(chan struct{})
			var block atomic.Bool
			var observedWrites atomic.Int32
			securityTestHooks.AfterNodeSessionWriteResult = func(command meta.Command, result meta.Result) {
				if command.Kind == kind {
					observedWrites.Add(1)
				}
				if command.Kind == kind && block.CompareAndSwap(true, false) {
					entered <- writeNotice{command: command.Clone(), result: result}
					<-release
				}
			}
			_, a, d := dataServiceJournalFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			bootstrapper := dataServiceBootstrapper(d)
			switch kind {
			case meta.CmdRecordServiceInstall:
				if err := d.registerService(ctx); err != nil {
					t.Fatalf("准备首次Install前服务登记失败: %v", err)
				}
			case meta.CmdRecordServiceStop:
				if err := bootstrapper.BootstrapDataService(ctx); err != nil {
					t.Fatalf("准备已登记服务失败: %v", err)
				}
				d.dataRenewEnabled.Store(false)
				waitDataRenewalSlotIdle(t, ctx, d)
			}
			block.Store(true)
			writeCtx, writeCancel := context.WithTimeout(ctx, 2*time.Second)
			writeDone := make(chan error, 1)
			go func() {
				switch kind {
				case meta.CmdRegisterService:
					writeDone <- bootstrapper.BootstrapDataService(writeCtx)
				case meta.CmdRecordServiceInstall:
					writeDone <- bootstrapper.BootstrapDataService(writeCtx)
				case meta.CmdRecordServiceStop:
					writeDone <- d.StopExternalService(writeCtx)
				}
			}()
			var notice writeNotice
			select {
			case notice = <-entered:
			case writeErr := <-writeDone:
				writeCancel()
				close(release)
				t.Fatalf("服务调用在Meta Applied hook前结束: %v", writeErr)
			case <-ctx.Done():
				writeCancel()
				close(release)
				t.Fatalf("Meta未在响应阻塞前确认服务写: %v", ctx.Err())
			}
			if notice.result.Code != meta.CodeApplied || notice.command.Admin == nil {
				writeCancel()
				close(release)
				t.Fatalf("hook应观察到Meta已Applied的原服务命令: %+v", notice)
			}
			if err := <-writeDone; err == nil {
				writeCancel()
				close(release)
				t.Fatal("服务写响应被hook阻塞至客户端超时，应返回UNKNOWN错误")
			}
			writeCancel()
			close(release)
			// hook在Meta Applied之后阻塞TLS响应；这证明结果丢失窗口，不模拟物理断网或进程崩溃。
			if err := d.Close(context.Background()); err != nil {
				t.Fatalf("关闭旧Boot D失败: %v", err)
			}
			oldBoot := d.BootID()
			newRuntime, err := Open(context.Background(), d.options)
			if err != nil {
				t.Fatalf("以新Boot重开D失败: %v", err)
			}
			t.Cleanup(func() {
				if err := newRuntime.Close(context.Background()); err != nil {
					t.Errorf("清理新Boot D失败: %v", err)
				}
			})
			if newRuntime.BootID() == oldBoot || newRuntime.registered.Load() || newRuntime.authInstalled.Load() {
				t.Fatalf("新Boot不得继承旧服务权限: bootSame=%v registered=%v installed=%v", newRuntime.BootID() == oldBoot, newRuntime.registered.Load(), newRuntime.authInstalled.Load())
			}
			journalCtx, journalCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer journalCancel()
			operations, err := newRuntime.DataServiceOperations(journalCtx)
			unknown := findDataServiceOperation(operations, notice.command.Admin.ActionID)
			if err != nil || unknown == nil || unknown.State != DataServiceUnknown || unknown.Instance.BootID != oldBoot {
				_ = newRuntime.Close(context.Background())
				t.Fatalf("新Boot日志未保留原UNKNOWN操作: operations=%+v err=%v", operations, err)
			}
			before, err := a.ReadMeta(context.Background(), metastore.Query{Kind: metastore.QueryAction, ActionID: notice.command.Admin.ActionID})
			if err != nil || !before.Value.Found || before.Value.Action == nil || before.Value.Action.FirstResult != notice.result {
				_ = newRuntime.Close(context.Background())
				t.Fatalf("hook确认的Meta原始Action与结果不一致: value=%+v err=%v", before.Value.Action, err)
			}
			resolved, err := newRuntime.ResolveDataServiceOperation(journalCtx, notice.command.Admin.ActionID)
			if err != nil || resolved.State != DataServiceResolved || resolved.Result == nil || *resolved.Result != notice.result {
				_ = newRuntime.Close(context.Background())
				t.Fatalf("显式跨Boot查询未解析到首次Applied结果: operation=%+v err=%v", resolved, err)
			}
			after, err := a.ReadMeta(context.Background(), metastore.Query{Kind: metastore.QueryAction, ActionID: notice.command.Admin.ActionID})
			if err != nil || !after.Value.Found || after.Value.Action == nil || after.Value.Action.FirstResult != before.Value.Action.FirstResult {
				_ = newRuntime.Close(context.Background())
				t.Fatalf("显式消解不得新增/改变Meta写结果: before=%+v after=%+v err=%v", before.Value.Action, after.Value.Action, err)
			}
			if observedWrites.Load() != 1 {
				t.Fatalf("新Boot启动及显式查询不能再发送该类服务写: count=%d", observedWrites.Load())
			}
			if gate := newRuntime.authGate.Load(); gate != nil {
				if _, err := gate.Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
					_ = newRuntime.Close(context.Background())
					t.Fatalf("查询旧操作不得继承旧Boot权限: %v", err)
				}
			}
			if err := newRuntime.Close(context.Background()); err != nil {
				t.Fatalf("关闭消解后的D失败: %v", err)
			}
			verified, err := Open(context.Background(), d.options)
			if err != nil {
				t.Fatalf("再次重启D失败: %v", err)
			}
			t.Cleanup(func() {
				if err := verified.Close(context.Background()); err != nil {
					t.Errorf("清理再次重启D失败: %v", err)
				}
			})
			persisted, err := verified.DataServiceOperations(context.Background())
			resolvedPersisted := findDataServiceOperation(persisted, notice.command.Admin.ActionID)
			if err != nil || resolvedPersisted == nil || resolvedPersisted.State != DataServiceResolved || resolvedPersisted.Result == nil || *resolvedPersisted.Result != notice.result {
				t.Fatalf("明确结果未跨再次重启持久化: operations=%+v err=%v", persisted, err)
			}
			if err := a.Close(context.Background()); err != nil {
				t.Fatalf("关闭controller失败: %v", err)
			}
		})
	}
}

func findDataServiceOperation(operations []DataServiceOperation, actionID meta.ActionID) *DataServiceOperation {
	for i := range operations {
		if operations[i].ActionID == actionID {
			return &operations[i]
		}
	}
	return nil
}

func dataServiceJournalFixture(t *testing.T) (*processNetwork, *Runtime, *Runtime) {
	t.Helper()
	network := newProcessNetwork(t, 2)
	a := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for !a.MetaStatus().Ready || !a.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("journal fixture controller未就绪: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	peer := network.peers[1]
	proposal, err := a.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:          &meta.AdminContext{ActionID: "journal-enroll", Principal: "test", Reason: "journal fixture"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("journal fixture登记D失败: %+v", outcome)
	}
	receipt, err := d.localInitReceipt(ctx, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	activation, err := a.ActivateDataNode(ctx, meta.AdminContext{ActionID: "journal-activate", Principal: "test", Reason: "journal fixture"}, receipt)
	if err != nil || activation.Code != meta.CodeApplied {
		t.Fatalf("journal fixture激活D失败: result=%+v err=%v", activation, err)
	}
	waitServiceOwnedForTest(t, ctx, d)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: a.options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: resource}, {Permission: meta.PermissionCredentialManage, Resource: resource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	security, err := a.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, security.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("journal fixture初始化安全状态失败: %+v", outcome)
	}
	return network, a, d
}

func TestDataServiceJournalCloseCancelsPendingStop(t *testing.T) {
	previousHook := securityTestHooks.AfterNodeSessionWriteResult
	t.Cleanup(func() { securityTestHooks.AfterNodeSessionWriteResult = previousHook })
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	releaseHook := func() { once.Do(func() { close(release) }) }
	var blocking atomic.Bool
	securityTestHooks.AfterNodeSessionWriteResult = func(command meta.Command, _ meta.Result) {
		if command.Kind == meta.CmdRecordServiceStop && blocking.CompareAndSwap(true, false) {
			entered <- struct{}{}
			<-release
		}
	}
	_, _, d := dataServiceJournalFixture(t)
	t.Cleanup(releaseHook)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := dataServiceBootstrapper(d).BootstrapDataService(ctx); err != nil {
		t.Fatalf("D首次服务引导失败: %v", err)
	}
	blocking.Store(true)
	stopDone := make(chan error, 1)
	go func() { stopDone <- d.StopExternalService(context.Background()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		releaseHook()
		t.Fatalf("停服命令未在Meta Applied后进入响应hook: %v", ctx.Err())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer closeCancel()
	closeErr := d.Close(closeCtx)
	releaseHook()
	if closeErr != nil {
		t.Fatalf("Close应取消并join在途Stop，而不是超时: %v", closeErr)
	}
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close返回后在途Stop仍未退出")
	}
}

func TestDataServiceJournalUnavailableStorePreventsNetworkWrite(t *testing.T) {
	_, a, d := dataServiceJournalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	input, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: securityInstance(d), ProofNonce: d.registrationNonce})
	if err != nil {
		t.Fatal(err)
	}
	// 关闭本测试自己的句柄，模拟日志驱动不可用；不冒称真实Sync/硬件I/O故障。
	if err := d.dataState.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		_, err := d.proposeTypedControl(ctx, raftplane.ControlRegisterService, raftplane.ControlRequest{Nonce: input.ProofNonce, Registration: &input})
		if !errors.Is(err, bbolt.ErrDatabaseNotOpen) || d.dataJournalErr == nil {
			t.Fatalf("日志不可用时必须保留事务错误并阻止请求: attempt=%d err=%v", i, err)
		}
	}
	proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: securityAction("service-register", securityInstance(d))})
	if err != nil || proof.Value.Found {
		t.Fatalf("未完成写前日志的请求不能抵达Meta: found=%v err=%v", proof.Value.Found, err)
	}
}

func TestDataServiceJournalObservedAbsentAndLookupFailureRemainUnknown(t *testing.T) {
	network, a, d := dataServiceJournalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	instance := securityInstance(d)
	var nonce [16]byte
	nonce[0] = 91
	registration, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: instance, ProofNonce: nonce})
	if err != nil {
		t.Fatal(err)
	}
	command, err := d.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRegisterService, Nonce: nonce, Registration: &registration})
	if err != nil {
		t.Fatalf("构造本节点原签名登记命令失败: %v", err)
	}
	if cached, err := d.prepareDataServiceCommand(command); err != nil || cached != nil {
		t.Fatalf("写前journal应记录UNKNOWN且不返回结果: cached=%+v err=%v", cached, err)
	}
	operations, err := d.DataServiceOperations(ctx)
	unknown := findDataServiceOperation(operations, command.Admin.ActionID)
	if err != nil || unknown == nil || unknown.State != DataServiceUnknown {
		t.Fatalf("本地未发送命令应留UNKNOWN: operations=%+v err=%v", operations, err)
	}
	network.proxies[0].setBlocked(true)
	failedCtx, failedCancel := context.WithTimeout(ctx, time.Second)
	_, err = d.ResolveDataServiceOperation(failedCtx, command.Admin.ActionID)
	failedCancel()
	if err == nil {
		t.Fatal("控制器不可达时显式消解应失败")
	}
	operations, err = d.DataServiceOperations(ctx)
	unknown = findDataServiceOperation(operations, command.Admin.ActionID)
	if err != nil || unknown == nil || unknown.State != DataServiceUnknown || unknown.ObservedAbsent || unknown.ReadIndex != 0 {
		t.Fatalf("线性查询失败不得改UNKNOWN日志: operations=%+v err=%v", operations, err)
	}
	network.proxies[0].setBlocked(false)
	resolved, err := d.ResolveDataServiceOperation(ctx, command.Admin.ActionID)
	if err != nil || resolved.State != DataServiceUnknown || !resolved.ObservedAbsent || resolved.ReadIndex == 0 || resolved.Result != nil {
		t.Fatalf("权威查无仍为UNKNOWN并标记ObservedAbsent: operation=%+v err=%v", resolved, err)
	}
	oldBoot := d.BootID()
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("关闭D失败: %v", err)
	}
	newRuntime, err := Open(context.Background(), d.options)
	if err != nil {
		t.Fatalf("跨Boot重开D失败: %v", err)
	}
	t.Cleanup(func() { _ = newRuntime.Close(context.Background()) })
	operations, err = newRuntime.DataServiceOperations(ctx)
	unknown = findDataServiceOperation(operations, command.Admin.ActionID)
	if err != nil || unknown == nil || unknown.State != DataServiceUnknown || unknown.Instance.BootID != oldBoot {
		t.Fatalf("UNKNOWN原命令必须跨Boot保留但不授予权限: operations=%+v err=%v", operations, err)
	}
	absentProof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || absentProof.Value.Found {
		t.Fatalf("查无操作期间Meta仍应确认无Action: found=%v err=%v", absentProof.Value.Found, err)
	}
	if err := newRuntime.Close(context.Background()); err != nil {
		t.Fatalf("关闭新Boot D失败: %v", err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("关闭controller失败: %v", err)
	}
}

func TestDataServiceJournalBoundsUnknownEntriesAndEvictsOnlyResolved(t *testing.T) {
	_, _, d := dataServiceJournalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	makeInstallCommand := func(index uint64) meta.Command {
		var digest [32]byte
		digest[0] = byte(index >> 8)
		digest[1] = byte(index)
		var nonce [16]byte
		nonce[0] = byte(index >> 8)
		nonce[1] = byte(index)
		if nonce == ([16]byte{}) {
			nonce[0] = 1
		}
		instance := securityInstance(d)
		receipt := meta.ServiceInstallReceipt{Claim: *d.serviceClaim.Load(), Use: meta.AuthorityManagement, ClusterUID: d.options.ClusterUID, Instance: instance, PublicKey: d.sessionSigner.PublicKey(),
			SecurityEpoch: 1, SecurityDigest: digest, ReadIndex: d.serviceClaim.Load().Position.Index + index, AppliedIndex: d.serviceClaim.Load().Position.Index + index, CommitIndex: d.serviceClaim.Load().Position.Index + index, Nonce: nonce}
		var err error
		receipt, err = d.sessionSigner.SignInstall(receipt)
		if err != nil {
			t.Fatalf("生成测试安装签名失败: %v", err)
		}
		command, err := d.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceInstall, Nonce: nonce,
			Install: &meta.RecordServiceInstallInput{Receipt: receipt}})
		if err != nil {
			t.Fatalf("构造测试安装命令失败: %v", err)
		}
		return command
	}
	commands := make([]meta.Command, maxDataServiceJournalEntries)
	for i := range commands {
		commands[i] = makeInstallCommand(uint64(i + 1))
		if _, err := d.prepareDataServiceCommand(commands[i]); err != nil {
			t.Fatalf("写入UNKNOWN日志 %d 失败: %v", i, err)
		}
	}
	tooMany := makeInstallCommand(uint64(maxDataServiceJournalEntries + 1))
	if _, err := d.prepareDataServiceCommand(tooMany); !errors.Is(err, auth.ErrResourceLimit) {
		t.Fatalf("64个未确认操作后不应删除UNKNOWN来容纳新项: %v", err)
	}
	operations, err := d.DataServiceOperations(ctx)
	if err != nil || len(operations) != maxDataServiceJournalEntries {
		t.Fatalf("满容量拒绝后日志记录数变化: len=%d err=%v", len(operations), err)
	}
	first := commands[0]
	conflict := first.Clone()
	conflict.Admin.Reason = "同Action不同有效命令"
	if _, err := d.prepareDataServiceCommand(conflict); err == nil {
		t.Fatal("同Action不同指纹命令应冲突拒绝")
	}
	operations, err = d.DataServiceOperations(ctx)
	firstEntry := findDataServiceOperation(operations, first.Admin.ActionID)
	if err != nil || firstEntry == nil || firstEntry.State != DataServiceUnknown || len(operations) != maxDataServiceJournalEntries {
		t.Fatalf("同Action冲突不得改变原UNKNOWN记录: operations=%+v err=%v", operations, err)
	}
	resolved := meta.Result{Code: meta.CodeApplied, ActionID: first.Admin.ActionID, AuditSequence: 1, AppliedPosition: queue.Position{Index: 1}}
	if err := d.recordDataServiceResult(first, resolved); err != nil {
		t.Fatalf("记录最老条目的明确结果失败: %v", err)
	}
	if _, err := d.prepareDataServiceCommand(tooMany); err != nil {
		t.Fatalf("已有明确结果时应允许淘汰最老明确项: %v", err)
	}
	operations, err = d.DataServiceOperations(ctx)
	if err != nil || len(operations) != maxDataServiceJournalEntries || findDataServiceOperation(operations, first.Admin.ActionID) != nil || findDataServiceOperation(operations, tooMany.Admin.ActionID) == nil {
		t.Fatalf("日志满时只能淘汰最老明确结果: len=%d operations=%+v err=%v", len(operations), operations, err)
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("关闭D失败: %v", err)
	}
}

func TestDataServiceJournalRejectsValidJSONCorruption(t *testing.T) {
	_, a, d := dataServiceJournalFixture(t)
	instance := securityInstance(d)
	var nonce [16]byte
	nonce[0] = 101
	registration, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: instance, ProofNonce: nonce})
	if err != nil {
		t.Fatal(err)
	}
	command, err := d.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRegisterService, Nonce: nonce, Registration: &registration})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.prepareDataServiceCommand(command); err != nil {
		t.Fatalf("准备resolved日志失败: %v", err)
	}
	result := meta.Result{Code: meta.CodeApplied, ActionID: command.Admin.ActionID, AuditSequence: 1, AppliedPosition: queue.Position{Index: 1}}
	if err := d.recordDataServiceResult(command, result); err != nil {
		t.Fatalf("保存resolved结果失败: %v", err)
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("关闭D失败: %v", err)
	}
	dbPath := filepath.Join(d.options.DataDir, "node-state.db")
	db, err := bbolt.Open(dbPath, 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var originalKey []byte
	var corruptBytes []byte
	err = db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(dataServiceJournalBucket))
		if bucket == nil {
			return errors.New("journal bucket缺失")
		}
		return bucket.ForEach(func(key, value []byte) error {
			var entry dataServiceJournalEntry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			if entry.Command.Admin.ActionID != command.Admin.ActionID || entry.Result == nil {
				return nil
			}
			entry.Result.AppliedPosition.Index++
			corruptBytes, err = json.Marshal(entry)
			if err != nil {
				return err
			}
			originalKey = append([]byte(nil), key...)
			return bucket.Put(key, corruptBytes)
		})
	})
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if len(originalKey) == 0 || len(corruptBytes) == 0 {
		t.Fatal("未找到目标resolved日志记录")
	}
	if reopened, err := Open(context.Background(), d.options); err == nil || reopened != nil {
		if reopened != nil {
			_ = reopened.Close(context.Background())
		}
		t.Fatal("合法JSON字段损坏的journal必须拒绝启动")
	}
	verifyDB, err := bbolt.Open(dbPath, 0600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer verifyDB.Close()
	if err := verifyDB.View(func(tx *bbolt.Tx) error {
		value := tx.Bucket([]byte(dataServiceJournalBucket)).Get(originalKey)
		if !reflect.DeepEqual(value, corruptBytes) {
			return errors.New("拒绝损坏journal时改写了原始字节")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("关闭controller失败: %v", err)
	}
}

func TestDataAuthorityReadOnlyRenewalSurvivesTTL(t *testing.T) {
	network := newProcessNetwork(t, 2)
	a := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for !a.MetaStatus().Ready || !a.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("controller Meta 未就绪: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	peer := network.peers[1]
	proposal, err := a.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:          &meta.AdminContext{ActionID: "renew-enroll", Principal: "test", Reason: "内部数据节点续期"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("内部节点登记失败: %+v", outcome)
	}
	receipt, err := d.localInitReceipt(ctx, [16]byte{1})
	if err != nil {
		t.Fatalf("D初始化回执失败: %v", err)
	}
	activated, err := a.ActivateDataNode(ctx, meta.AdminContext{ActionID: "authority-renew-activate", Principal: "test", Reason: "只读续期测试"}, receipt)
	if err != nil || activated.Code != meta.CodeApplied {
		t.Fatalf("激活D失败: result=%+v err=%v", activated, err)
	}
	// 统一启动已经负责持久声明本机claim；不能另造显式Action却跳过本机owned状态。
	waitServiceOwnedForTest(t, ctx, d)
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: a.options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: resource},
		{Permission: meta.PermissionCredentialManage, Resource: resource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	security, err := a.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatalf("初始化Meta安全状态失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, security.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Meta安全初始化未Applied: %+v", outcome)
	}
	bootstrapper, ok := any(d).(dataServiceBootstrapper)
	if !ok {
		t.Fatal("data-only Runtime 缺少 BootstrapDataService 接口")
	}
	if err := bootstrapper.BootstrapDataService(ctx); err != nil {
		t.Fatalf("D首次服务引导失败: %v", err)
	}
	serviceProof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil {
		t.Fatalf("首次引导后缺少Meta安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	initialInstall := serviceProof.Value.Service.ManagementInstall.Clone()
	time.Sleep(auth.MaxTTL + time.Second)
	if _, err := d.authGate.Load().Authenticate("invalid"); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("持续在线超过TTL后，只读续期应保持proof有效，仅因无效API key而拒绝: %v", err)
	}
	network.proxies[0].setBlocked(true)
	time.Sleep(auth.MaxTTL + time.Second)
	if _, err := d.authGate.Load().Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("controller网络不可达且proof超过TTL后，Gate应报告authority不可用: %v", err)
	}
	network.proxies[0].setBlocked(false)
	recoveryDeadline := time.Now().Add(8 * time.Second)
	recovered := false
	for time.Now().Before(recoveryDeadline) {
		if _, err := d.authGate.Load().Authenticate("invalid"); errors.Is(err, auth.ErrUnauthenticated) {
			recovered = true
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待只读authority恢复超时: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !recovered {
		t.Fatal("恢复controller网络后，Gate proof未恢复到仅因无效API key而拒绝")
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil || !reflect.DeepEqual(*serviceProof.Value.Service.ManagementInstall, initialInstall) {
		t.Fatalf("只读续期不应改变Meta安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	changedRole := role.Clone()
	changedRole.Revision = 2
	roleUpdate, err := a.ProposeMeta(ctx, meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:      &meta.AdminContext{ActionID: "authority-renew-security-change", Principal: "test", Reason: "检查续期不接受新安全版本"},
		UpsertRole: &meta.UpsertRoleInput{Role: changedRole, ExpectedRevision: 1}})
	if err != nil {
		t.Fatalf("提交安全版本变化失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, roleUpdate.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("安全版本变化未Applied: %+v", outcome)
	}
	time.Sleep(auth.MaxTTL + time.Second)
	if _, err := d.authGate.Load().Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("后台只读续期不得静默接受不同安全版本，旧proof过期后应不可用: %v", err)
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil || !reflect.DeepEqual(*serviceProof.Value.Service.ManagementInstall, initialInstall) {
		t.Fatalf("不同安全版本下后台不得更换Meta安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	if err := d.StopExternalService(ctx); err != nil {
		t.Fatalf("停服并join只读续期worker失败: %v", err)
	}
	select {
	case <-d.serviceDone:
	default:
		t.Fatal("StopExternalService返回时只读续期worker尚未退出")
	}
}

func waitDataRenewalSlotIdle(t *testing.T, ctx context.Context, runtime *Runtime) {
	t.Helper()
	select {
	case runtime.dataServiceSlots <- struct{}{}:
		<-runtime.dataServiceSlots
	case <-ctx.Done():
		t.Fatalf("等待data-only authority槽空闲超时: %v", ctx.Err())
	}
}

func callManualDataServiceBootstrap(t *testing.T, ctx context.Context, runtime *Runtime, bootstrapper dataServiceBootstrapper) error {
	t.Helper()
	runtime.dataRenewEnabled.Store(false)
	waitDataRenewalSlotIdle(t, ctx, runtime)
	err := bootstrapper.BootstrapDataService(ctx)
	runtime.dataRenewEnabled.Store(false)
	waitDataRenewalSlotIdle(t, ctx, runtime)
	return err
}

func TestActiveDataRuntimeBootstrapsItsOwnService(t *testing.T) {
	a, d, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bootstrapper, ok := any(d).(dataServiceBootstrapper)
	if !ok {
		t.Fatal("data-only Runtime 缺少 BootstrapDataService 接口")
	}
	if err := bootstrapper.BootstrapDataService(ctx); err == nil {
		t.Fatal("JOINING D 不应登记服务或安装 authority")
	}
	registerAction := securityAction("service-register", securityInstance(d))
	registerProof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: registerAction})
	if err != nil || registerProof.Value.Found {
		t.Fatalf("JOINING 拒绝不应消耗稳定 service-register action: found=%v err=%v", registerProof.Value.Found, err)
	}
	serviceProof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Found {
		t.Fatalf("JOINING D 不应有 Meta ServiceInstance: found=%v err=%v", serviceProof.Value.Found, err)
	}
	admin := meta.AdminContext{ActionID: "service-bootstrap-activate", Principal: "test", Reason: "D服务引导测试"}
	result, err := a.ActivateDataNode(ctx, admin, receipt)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活D失败: result=%+v err=%v", result, err)
	}
	// 只使用Data Runtime当前Boot由生产启动流程落盘并发布的Claim。
	waitServiceOwnedForTest(t, ctx, d)
	bootstrapErr := bootstrapper.BootstrapDataService(ctx)
	if !errors.Is(bootstrapErr, auth.ErrAuthorityUnavailable) || !d.registered.Load() || d.authInstalled.Load() {
		t.Fatalf("ACTIVE但Meta安全状态未初始化时应只完成登记并拒绝安装: err=%v registered=%v installed=%v", bootstrapErr, d.registered.Load(), d.authInstalled.Load())
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall != nil {
		t.Fatalf("未初始化的安全状态不应留下安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: a.options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := a.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatalf("初始化Meta安全状态失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Meta安全初始化未Applied: %+v", outcome)
	}
	if err := callManualDataServiceBootstrap(t, ctx, d, bootstrapper); err != nil {
		t.Fatalf("ACTIVE data-only Runtime 自助登记和安装 authority 失败: %v", err)
	}
	if !d.registered.Load() || !d.authInstalled.Load() || d.options.Public != nil || len(d.groups) != 0 {
		t.Fatalf("D服务状态错误: registered=%v installed=%v public=%v groups=%d", d.registered.Load(), d.authInstalled.Load(), d.options.Public != nil, len(d.groups))
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || !serviceProof.Value.Found || serviceProof.Value.Service == nil {
		t.Fatalf("Meta未持久化D服务实例: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	service := serviceProof.Value.Service
	if service.PublicKey != d.sessionSigner.PublicKey() || service.ManagementInstall == nil || service.Stop != nil {
		t.Fatalf("Meta服务记录未绑定D公钥或缺少首次安装回执: %+v", service)
	}
	if err := meta.VerifyServiceInstallReceipt(*service.ManagementInstall); err != nil {
		t.Fatalf("Meta持久化安装回执签名无效: %v", err)
	}
	registeredPosition := service.RegisteredPosition
	// 手动清除本机确认标志以验证确定性重放；这不是实际网络丢失确认的故障注入。
	d.registered.Store(false)
	if err := callManualDataServiceBootstrap(t, ctx, d, bootstrapper); err != nil {
		t.Fatalf("复用原登记输入的显式重调失败: %v", err)
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.RegisteredPosition != registeredPosition {
		t.Fatalf("原登记输入重放改变了首次服务登记事实: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	if err := callManualDataServiceBootstrap(t, ctx, d, bootstrapper); err != nil {
		t.Fatalf("显式刷新D自身服务 authority 失败: %v", err)
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil {
		t.Fatalf("刷新后缺少Meta安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	originalInstall := serviceProof.Value.Service.ManagementInstall.Clone()
	// 直接重建待确认缓存模拟本机未记录确认的恢复路径，不是真实网络丢失故障注入。
	originalCommand, err := d.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRecordServiceInstall, Nonce: originalInstall.Nonce,
		Install: &meta.RecordServiceInstallInput{Receipt: originalInstall}})
	if err != nil {
		t.Fatalf("重建原安装命令失败: %v", err)
	}
	d.resourceMu.Lock()
	d.pendingInstallCommands[dataFirstInstallKey] = originalCommand
	d.resourceMu.Unlock()
	d.authInstalled.Store(false)
	if err := callManualDataServiceBootstrap(t, ctx, d, bootstrapper); err != nil {
		t.Fatalf("确认本机原安装回执失败: %v", err)
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	d.resourceMu.Lock()
	pendingInstall := len(d.pendingInstallCommands) != 0
	d.resourceMu.Unlock()
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil || !reflect.DeepEqual(*serviceProof.Value.Service.ManagementInstall, originalInstall) || pendingInstall || !d.authInstalled.Load() {
		t.Fatalf("原安装回执确认必须清理待定项而不更换新proof: service=%+v pending=%v installed=%v err=%v", serviceProof.Value.Service, pendingInstall, d.authInstalled.Load(), err)
	}
	registration, err := d.sessionSigner.SignRegistration(d.options.ClusterUID, meta.RegisterServiceInput{Claim: *d.serviceClaim.Load(), Instance: securityInstance(d), ProofNonce: d.registrationNonce})
	if err != nil {
		t.Fatalf("重建相同nonce的登记签名失败: %v", err)
	}
	for i, mutate := range []func(*meta.RegisterServiceInput){
		func(input *meta.RegisterServiceInput) { input.Instance.NodeUID = "forged-node" },
		func(input *meta.RegisterServiceInput) { input.Instance.BootID[0] ^= 1 },
		func(input *meta.RegisterServiceInput) { input.PublicKey[0] ^= 1 },
		func(input *meta.RegisterServiceInput) { input.ProofSignature[0] ^= 1 },
	} {
		forged := cloneRegisterServiceInput(registration)
		mutate(&forged)
		if _, err := d.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlRegisterService, Nonce: registration.ProofNonce, Registration: &forged}); err == nil {
			t.Fatalf("篡改的自身登记身份/签名 %d 被会话接受", i)
		}
	}
	if _, err := d.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlAuthority, Nonce: registration.ProofNonce, Authority: &raftplane.AuthorityRequest{
		Instance: securityInstance(d), PublicKey: d.sessionSigner.PublicKey(), QueueUIDs: []queue.QueueUID{"forged-queue"},
	}}); err == nil {
		t.Fatal("带额外队列权限的D会话应拒绝")
	}
	if err := d.StopExternalService(ctx); err != nil {
		t.Fatalf("D显式停服失败: %v", err)
	}
	serviceProof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.Stop == nil || !d.externalSealed.Load() {
		t.Fatalf("显式停服未持久化Meta Stop或本地封口: service=%+v sealed=%v err=%v", serviceProof.Value.Service, d.externalSealed.Load(), err)
	}
	if err := bootstrapper.BootstrapDataService(ctx); err == nil {
		t.Fatal("已显式停服并封口的D不得重新引导服务")
	}
}

func TestRF3DataServiceBootstrapRejectsLostQuorum(t *testing.T) {
	network := newProcessNetwork(t, 4)
	b := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 3))
	c := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 2, 3))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 3, 3))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var leader *Runtime
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		leaders := 0
		for _, candidate := range []*Runtime{b, c} {
			status := candidate.MetaStatus()
			if status.Ready && status.Leader {
				leader = candidate
				leaders++
			}
		}
		if leaders == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("B/C 未形成唯一 Meta leader: %v", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if leader == nil || !leader.MetaStatus().Ready || !leader.MetaStatus().Leader {
		t.Fatalf("B/C 未形成唯一 Meta leader: B=%+v C=%+v", b.MetaStatus(), c.MetaStatus())
	}
	dPeer := network.peers[3]
	enroll := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "rf3-service-enroll-d", Principal: "test", Reason: "RF3 D服务引导测试"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: dPeer.Endpoint},
			Binding: meta.CertificateBinding{SAN: dPeer.SAN, Fingerprint: dPeer.Fingerprint}, FaultDomain: dPeer.FaultDomain}}
	proposal, err := leader.meta.Load().Propose(ctx, enroll)
	if err != nil {
		t.Fatalf("登记D失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("登记D未Applied: %+v", outcome)
	}
	receipt, err := d.localInitReceipt(ctx, [16]byte{1})
	if err != nil {
		t.Fatalf("D无法形成真实初始化回执: %v", err)
	}
	activation, err := leader.ActivateDataNode(ctx, meta.AdminContext{ActionID: "rf3-service-activate-d", Principal: "test", Reason: "D初始化挑战"}, receipt)
	if err != nil || activation.Code != meta.CodeApplied {
		t.Fatalf("激活D失败: result=%+v err=%v", activation, err)
	}
	claim := waitServiceOwnedForTest(t, ctx, d)
	claimAdmin, claimInput := meta.AdminContext{}, meta.BeginServiceTakeoverInput{}
	audit, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: claim.AuditSequence})
	if err != nil || audit.Value.Audit == nil || audit.Value.Audit.ServiceSessionRequest == nil {
		t.Fatalf("RF3当前Claim缺少原始接管请求审计: audit=%+v err=%v", audit.Value.Audit, err)
	}
	claimAdmin = audit.Value.Audit.Context
	claimInput = audit.Value.Audit.ServiceSessionRequest.Clone()
	follower := b
	if follower == leader {
		follower = c
	}
	if _, err := follower.BeginServiceTakeover(ctx, claimAdmin, claimInput); err == nil {
		t.Fatal("Meta follower不得确认接管历史")
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: leader.options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterInspect, Resource: resource},
		{Permission: meta.PermissionCredentialManage, Resource: resource},
	}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	security, err := leader.BootstrapSecurity(ctx, meta.BootstrapSecurityInput{Credential: credential, Role: role})
	if err != nil {
		t.Fatalf("初始化Meta安全状态失败: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, security.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Meta安全初始化未Applied: %+v", outcome)
	}
	bootstrapper, ok := any(d).(dataServiceBootstrapper)
	if !ok {
		t.Fatal("data-only Runtime 缺少 BootstrapDataService 接口")
	}
	if err := bootstrapper.BootstrapDataService(ctx); err != nil {
		t.Fatalf("RF3 ACTIVE D 首次登记/安装失败: %v", err)
	}
	serviceProof, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(d)})
	if err != nil || serviceProof.Value.Service == nil || serviceProof.Value.Service.ManagementInstall == nil {
		t.Fatalf("RF3 leader 未持久化D安装回执: service=%+v err=%v", serviceProof.Value.Service, err)
	}
	for i := 0; i < 3; i++ {
		if network.peers[i].NodeUID != string(leader.options.NodeUID) && network.proxies[i] != nil {
			// A本就离线；屏蔽其余非leader入口，同时切断已有代理连接。
			network.proxies[i].setBlocked(true)
		}
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), time.Second)
	defer shortCancel()
	if err := bootstrapper.BootstrapDataService(shortCtx); err == nil {
		t.Fatal("RF3失去多数派后D的显式服务刷新应失败")
	}
	claimCtx, claimCancel := context.WithTimeout(context.Background(), time.Second)
	defer claimCancel()
	if _, err := leader.BeginServiceTakeover(claimCtx, claimAdmin, claimInput); err == nil {
		t.Fatal("失去多数派后不得用缓存历史确认接管")
	}
	if d.meta.Load() != nil || d.options.Public != nil || len(d.groups) != 0 {
		t.Fatalf("D服务引导不得创建本地Meta、Public或分区组: meta=%v public=%v groups=%d", d.meta.Load(), d.options.Public != nil, len(d.groups))
	}
}

func TestStopExternalServiceTimesOutWithoutStopReceipt(t *testing.T) {
	r := &Runtime{options: Options{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", NodeUID: "node-a"}, bootID: [16]byte{1}, ctx: context.Background()}
	if err := r.initializeSecurity(); err != nil {
		t.Fatal(err)
	}
	close(r.serviceDone)
	r.registered.Store(true)
	r.externalWG.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := r.StopExternalService(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("待处理外部操作应使停服等待超时，得到 %v", err)
	}
	if !r.externalSealed.Load() {
		t.Fatal("超时后仍应保持外部永久封口")
	}
	r.externalWG.Done()
}

func TestInstallReceiptMemoryCacheKeepsOnlyLatestReceipt(t *testing.T) {
	r := &Runtime{installAcks: make(map[string]meta.ServiceInstallReceipt)}
	r.rememberInstallReceipt(meta.ServiceInstallReceipt{Use: meta.AuthorityManagement, SecurityEpoch: 1, ReadIndex: 10})
	r.rememberInstallReceipt(meta.ServiceInstallReceipt{Use: meta.AuthorityManagement, SecurityEpoch: 2, ReadIndex: 20})
	if len(r.installAcks) != 1 {
		t.Fatalf("安装回执内存缓存应只保留最新项: %d", len(r.installAcks))
	}
	latest, ok := r.latestInstallReceipt()
	if !ok || latest.SecurityEpoch != 2 || latest.ReadIndex != 20 {
		t.Fatalf("最新安装回执丢失: %+v ok=%v", latest, ok)
	}
	r.rememberInstallReceipt(meta.ServiceInstallReceipt{Use: meta.AuthorityManagement, SecurityEpoch: 1, ReadIndex: 99})
	latest, ok = r.latestInstallReceipt()
	if !ok || latest.SecurityEpoch != 2 || latest.ReadIndex != 20 {
		t.Fatalf("同用途旧epoch回执使缓存回退: %+v ok=%v", latest, ok)
	}
	r.rememberInstallReceipt(meta.ServiceInstallReceipt{Use: meta.AuthorityManagement, SecurityEpoch: 2, ReadIndex: 19})
	latest, ok = r.latestInstallReceipt()
	if !ok || latest.ReadIndex != 20 {
		t.Fatalf("同用途旧read回执使缓存回退: %+v ok=%v", latest, ok)
	}
}

func TestInstallReceiptMemoryCacheSeparatesUsesAndActionIDs(t *testing.T) {
	r := &Runtime{installAcks: make(map[string]meta.ServiceInstallReceipt)}
	instance := meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	management := meta.ServiceInstallReceipt{Use: meta.AuthorityManagement, SecurityEpoch: 3, SecurityDigest: [32]byte{4}, ReadIndex: 30, Instance: instance}
	management.Signature = []byte{7}
	data := management
	data.Use = meta.AuthorityData
	r.rememberInstallReceipt(management)
	r.rememberInstallReceipt(data)
	if len(r.installAcks) != 2 {
		t.Fatalf("管理与数据用途必须独立缓存: %d", len(r.installAcks))
	}
	gotManagement, okManagement := r.latestInstallReceiptForUse(meta.AuthorityManagement)
	gotData, okData := r.latestInstallReceiptForUse(meta.AuthorityData)
	if !okManagement || gotManagement.Use != meta.AuthorityManagement || !okData || gotData.Use != meta.AuthorityData {
		t.Fatalf("双用途回执互相覆盖: mgmt=%+v/%v data=%+v/%v", gotManagement, okManagement, gotData, okData)
	}

	for _, stale := range []meta.ServiceInstallReceipt{{Use: meta.AuthorityManagement, SecurityEpoch: 4, ReadIndex: 29}, {Use: meta.AuthorityManagement, SecurityEpoch: 2, ReadIndex: 40}} {
		r.rememberInstallReceipt(stale)
	}
	latest, _ := r.latestInstallReceipt()
	if latest.SecurityEpoch != 3 || latest.ReadIndex != 30 {
		t.Fatal("缓存发生版本或读取回退", latest)
	}
	management.Signature[0] = 8
	latest.Signature[0] = 9
	if detached, _ := r.latestInstallReceipt(); len(detached.Signature) != 1 || detached.Signature[0] != 7 {
		t.Fatal("安装缓存共享签名片")
	}
	if serviceInstallActionID(instance, management) == serviceInstallActionID(instance, data) {
		t.Fatal("相同epoch/read的不同用途安装ActionID产生别名")
	}
	r.rememberInstallReceipt(meta.ServiceInstallReceipt{Use: meta.AuthorityUse(3), SecurityEpoch: 9, ReadIndex: 90})
	if len(r.installAcks) != 2 {
		t.Fatalf("无效用途不应进入安装回执缓存: %d", len(r.installAcks))
	}
}

func TestPendingPolicyCommandCacheHasFixedEntryBudget(t *testing.T) {
	r := &Runtime{pendingPolicyCommands: make(map[string]meta.Command, maxPendingPolicyCommands)}
	for i := 0; i < maxPendingPolicyCommands; i++ {
		r.pendingPolicyCommands[fmt.Sprintf("pending-%d", i)] = meta.Command{}
	}
	if err := r.cachePendingPolicyCommand("new", meta.Command{}); err == nil {
		t.Fatal("达到待定策略命令上限后不能继续增长缓存")
	}
	if len(r.pendingPolicyCommands) != maxPendingPolicyCommands {
		t.Fatalf("拒绝超限命令后缓存数量变化: %d", len(r.pendingPolicyCommands))
	}
}

func TestRuntimeCloseContinuesAfterLocalSealWhenMetaIsUnavailable(t *testing.T) {
	r := &Runtime{options: Options{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", NodeUID: "node-a"}, bootID: [16]byte{1}}
	if err := r.initializeSecurity(); err != nil {
		t.Fatal(err)
	}
	close(r.serviceDone)
	r.registered.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx, r.cancel = ctx, cancel
	r.done = make(chan struct{})
	r.coordDone = make(chan struct{})
	r.unreachableDone = make(chan struct{})
	close(r.done)
	close(r.coordDone)
	close(r.unreachableDone)

	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
	defer closeCancel()
	if err := r.Close(closeCtx); err != nil {
		t.Fatalf("Meta不可用时本地已封口并join，Close仍应完成资源关闭: %v", err)
	}
	if !r.externalSealed.Load() || !r.operationsClosed || !r.metaClosed {
		t.Fatal("Close未完成本地永久封口和资源收拢")
	}
}

func TestServiceRegistrationWaitsForActiveNodeWithoutConsumingFirstReceipt(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal("打开Runtime真实节点状态库失败", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := &Runtime{options: cloneOptions(options), bootID: [16]byte{7}, nodeState: state, dataState: state.db, routes: newRouteRegistry(), ctx: ctx, cancel: cancel,
		done: make(chan struct{}), coordDone: make(chan struct{}), unreachableDone: make(chan struct{}), openSlots: make(chan struct{}, 4),
		groups: make(map[logcodec.Scope]*managedGroup), unreachable: make(chan unreachableReport, 1)}
	if err := r.initializeSecurity(); err != nil {
		t.Fatal(err)
	}
	if err := r.startNetworkAndMeta(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		r.cancel()
		if r.externalCancel != nil {
			r.externalCancel()
		}
		close(r.serviceDone)
		close(r.done)
		close(r.coordDone)
		close(r.unreachableDone)
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer closeCancel()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("清理测试Runtime失败: %v", err)
		}
	})
	for !r.MetaStatus().Ready || !r.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("Meta未就绪为leader: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer key.Discard()
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: clusterResource}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	bootstrap, err := r.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "register-node-race-bootstrap", Principal: "system:bootstrap", Reason: "准备登记重试测试", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, bootstrap.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Bootstrap失败: %+v", outcome)
	}
	proof, err := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: options.NodeUID})
	if err != nil || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeJoining {
		t.Fatalf("期望 Genesis JOINING 节点: proof=%+v err=%v", proof, err)
	}
	stableNonce := r.registrationNonce
	action := securityAction("service-register", securityInstance(r))
	registrationErr := r.registerService(ctx)
	receipt, receiptErr := r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: action})
	if receiptErr != nil {
		t.Fatal(receiptErr)
	}
	if !errors.Is(registrationErr, auth.ErrAuthorityUnavailable) || receipt.Value.Found {
		t.Fatalf("JOINING 必须在提交稳定action前等待，不能消耗首次回执: err=%v receipt=%+v", registrationErr, receipt.Value.Action)
	}
	if r.pendingRegistration != nil {
		t.Fatal("JOINING 等待不得建立候选登记")
	}
	if err := r.ensureInitialNodes(ctx); err != nil {
		t.Fatalf("INIT_PROBE/CAS 激活失败: %v", err)
	}
	if err := r.reconcileServiceBootstrap(ctx); err != nil {
		t.Fatalf("ACTIVE 后未完成当前Boot签名接管并持久化Claim: %v", err)
	}
	owned := waitServiceOwnedForTest(t, ctx, r)
	if err := r.registerService(ctx); err != nil {
		t.Fatalf("ACTIVE 后同 boot 登记失败: %v", err)
	}
	if claim := r.serviceClaim.Load(); claim == nil || *claim != owned.Claim {
		t.Fatal("首次服务登记未绑定本机持久化的当前Claim")
	}
	if r.registrationNonce != stableNonce {
		t.Fatal("同boot登记重试更换了稳定ProofNonce")
	}
	receipt, receiptErr = r.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: action})
	if receiptErr != nil || !receipt.Value.Found || receipt.Value.Action == nil || receipt.Value.Action.FirstResult.Code != meta.CodeApplied {
		t.Fatalf("ACTIVE 后首次回执必须成功: receipt=%+v err=%v", receipt.Value.Action, receiptErr)
	}
	service, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryService, Instance: securityInstance(r)})
	if err != nil || !service.Value.Found || service.Value.Service == nil || service.Value.Service.ID != securityInstance(r) || service.Value.Service.PublicKey != r.sessionSigner.PublicKey() || service.Value.Service.RegisteredPosition != receipt.Value.Action.FirstResult.AppliedPosition {
		t.Fatalf("登记必须绑定原 boot、公钥与首次提交位置: service=%+v err=%v", service.Value.Service, err)
	}
}

func TestRuntimeRegistersInstallsAuthorityAndRefreshesWithoutStableWALWrites(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Second)
	defer cancel()
	r, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer closeCancel()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭测试Runtime失败: %v", closeErr)
		}
	})
	for !r.MetaStatus().Ready || !r.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("Meta未就绪为leader: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionClusterInspect, Resource: resource}, {Permission: meta.PermissionCredentialManage, Resource: resource}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := r.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "authority-integration-bootstrap", Principal: "system:bootstrap", Reason: "验证boot authority刷新", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("Bootstrap失败: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatalf("Bootstrap未完成: %v", ctx.Err())
	}
	rawKey := key.Reveal()
	if rawKey == "" {
		t.Fatal("新建key未能一次性Reveal")
	}
	var session auth.Session
	for {
		if r.registered.Load() && r.authInstalled.Load() {
			session, err = r.AuthenticateAPIKey(rawKey)
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("登记、完整authority安装或认证未就绪: registered=%v installed=%v err=%v", r.registered.Load(), r.authInstalled.Load(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if session.Principal() != "root" {
		t.Fatalf("认证主体错误: %q", session.Principal())
	}
	proof, err := r.ReadMetaAuthorized(ctx, session, metastore.Query{Kind: metastore.QueryMeta})
	if err != nil || !proof.Value.Found {
		t.Fatalf("真实Meta owner授权读取失败: found=%v err=%v", proof.Value.Found, err)
	}
	// 等待所有启动期Meta命令停止增长，再观察两个TTL/3刷新周期。
	stableSince := time.Now()
	lastApplied := r.MetaStatus().AppliedIndex
	for time.Since(stableSince) < 500*time.Millisecond {
		select {
		case <-ctx.Done():
			t.Fatalf("等待启动期Meta命令稳定超时: %v", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
		current := r.MetaStatus().AppliedIndex
		if current != lastApplied {
			lastApplied = current
			stableSince = time.Now()
		}
	}
	baseline := r.MetaStatus().AppliedIndex
	timer := time.NewTimer(2 * auth.MaxTTL)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatalf("等待稳定authority刷新超时: %v", ctx.Err())
	case <-timer.C:
	}
	if got := r.MetaStatus().AppliedIndex; got != baseline {
		t.Fatalf("稳定期authority刷新产生了WAL写入: applied before=%d after=%d", baseline, got)
	}
}
