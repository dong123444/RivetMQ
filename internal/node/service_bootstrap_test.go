package node

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func newBootstrapTestRuntime(t *testing.T, options Options, boot [16]byte, withState bool) *Runtime {
	t.Helper()
	r := &Runtime{options: options, bootID: boot}
	if withState {
		state, err := openNodeState(options)
		if err != nil {
			t.Fatal(err)
		}
		r.nodeState = state
		t.Cleanup(func() { _ = state.Close() })
	}
	if err := r.initializeSecurity(); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestInitializeSecurityKeepsManagementAuthorityUnboundBeforeClaim(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	r := newBootstrapTestRuntime(t, options, [16]byte{1}, false)
	if r.authGate.Load() != nil || r.managementAuthority == nil || r.sessionSigner == nil {
		t.Fatalf("preclaim必须只有签名器和稳定未绑定管理对象: gate=%v authority=%v signer=%v", r.authGate.Load(), r.managementAuthority != nil, r.sessionSigner != nil)
	}
	if _, err := r.managementAuthority.Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("未绑定管理对象必须拒权: %v", err)
	}
}

func TestServiceBootstrapBindsOnlyPersistedCurrentBootClaim(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	r := newBootstrapTestRuntime(t, options, [16]byte{7}, true)
	admin := meta.AdminContext{ActionID: "runtime-start-7", Principal: "test", Reason: "测试固定接管"}
	input := meta.BeginServiceTakeoverInput{NodeUID: options.NodeUID, Start: meta.ServiceStartProof{
		Identity: meta.ServiceBootIdentity{NodeUID: options.NodeUID, BootID: r.bootID}, PublicKey: r.sessionSigner.PublicKey(), Nonce: [16]byte{8}},
		Receipt: meta.InitReceipt{NodeUID: options.NodeUID, Revision: 1, Endpoints: meta.EndpointSet{Client: "127.0.0.1:6001", Admin: "127.0.0.1:6002", Raft: "127.0.0.1:7001"},
			Binding: meta.CertificateBinding{SAN: "node.test", Fingerprint: [32]byte{4}}, BootID: r.bootID, Nonce: [16]byte{9}, Capacity: 1}}
	signed, err := r.sessionSigner.SignServiceStart(options.ClusterUID, options.MetaGroupUID, admin, input)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &signed})
	if err != nil {
		t.Fatal(err)
	}
	intent := serviceStartIntent{Boot: signed.Start.Identity, Command: signed, Admin: admin, Fingerprint: fingerprint}
	if err := r.nodeState.SaveStartIntent(intent); err != nil {
		t.Fatal(err)
	}
	owned := ownedServiceClaim{Claim: meta.ServiceClaim{ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Instance: meta.ServiceInstanceID{NodeUID: options.NodeUID, ServiceEpoch: 1, BootID: r.bootID}, PublicKey: r.sessionSigner.PublicKey(),
		ActionID: admin.ActionID, Position: queue.Position{Index: 2}}, ActionFingerprint: fingerprint, AuditSequence: 1}
	if err := r.nodeState.SaveOwnedClaim(owned); err != nil {
		t.Fatal(err)
	}
	const readers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, readers)
	gateCh := make(chan *auth.Gate, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.reconcileServiceBootstrap(context.Background()); err != nil {
				errCh <- err
				return
			}
			gateCh <- r.authGate.Load()
		}()
	}
	wg.Wait()
	close(errCh)
	close(gateCh)
	for err := range errCh {
		t.Errorf("并发重复bootstrap未能幂等绑定: %v", err)
	}
	var boundGate *auth.Gate
	for gate := range gateCh {
		if gate == nil {
			t.Fatal("并发bootstrap读取到了未发布的Gate")
		}
		if boundGate == nil {
			boundGate = gate
		} else if boundGate != gate {
			t.Fatal("并发bootstrap发布了可替换Gate")
		}
	}
	if boundGate == nil || r.serviceClaim.Load() == nil || *r.serviceClaim.Load() != owned.Claim {
		t.Fatal("已持久、当前Boot的OwnedClaim必须绑定一次最终管理Gate")
	}
	if data := r.dataGate.Load(); data == nil || data == boundGate {
		t.Fatal("同一Claim必须建立独立DATA Gate，不能复用管理Gate")
	} else if _, err := data.Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatal("DATA资格安装前不能因管理Gate绑定而取得权限", err)
	}
	if err := r.managementAuthority.Bind(boundGate); err != nil {
		t.Fatalf("同一个最终Gate应幂等绑定: %v", err)
	}
	if _, err := r.managementAuthority.Authenticate("invalid"); !errors.Is(err, auth.ErrAuthorityUnavailable) {
		t.Fatalf("绑定Claim尚未安装authority proof，必须继续拒权: %v", err)
	}
}

func TestServiceBootstrapDoesNotReplayPriorBootIntent(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	old := nodeStateTestIntent(t, options, 1, nil)
	if err := state.SaveStartIntent(old); err != nil {
		t.Fatal(err)
	}
	r := &Runtime{options: options, bootID: [16]byte{2}, nodeState: state}
	if err := r.initializeSecurity(); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileServiceBootstrap(context.Background()); !errors.Is(err, errServiceBootstrapOldIntent) {
		t.Fatalf("旧Boot未决意图必须只报告，不得重放: %v", err)
	}
	current, hasIntent, _, hasOwned, err := state.ReadCurrent()
	if err != nil || !hasIntent || hasOwned || current.Fingerprint != old.Fingerprint {
		t.Fatalf("拒绝旧Boot重放不得改变持久记录: intent=%+v hasIntent=%v hasOwned=%v err=%v", current, hasIntent, hasOwned, err)
	}
	_ = state.Close()
}

func TestServiceBootstrapReportsMissingOwnStartControlWithoutOpeningGate(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	r := newBootstrapTestRuntime(t, options, [16]byte{3}, true)
	if err := r.reconcileServiceBootstrap(context.Background()); !errors.Is(err, errServiceBootstrapClaimUnavailable) {
		t.Fatalf("缺少真实OwnStart控制时应显式报告阻塞: %v", err)
	}
	if r.authGate.Load() != nil || r.serviceClaim.Load() != nil {
		t.Fatal("没有权威Claim不能打开或推导管理Gate")
	}
}

func TestServiceBootstrapCannotPublishAfterUnregisteredSeal(t *testing.T) {
	options := testNodeOptions(t)
	r := newBootstrapTestRuntime(t, options, [16]byte{11}, false)
	close(r.serviceDone)
	if _, err := r.sealExternalAndJoin(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.managementAuthority.Authenticate("invalid"); !errors.Is(err, auth.ErrServiceSealed) {
		t.Fatal("未登记节点关闭后稳定管理对象仍未永久封口", err)
	}
	claim := meta.ServiceClaim{ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Instance: meta.ServiceInstanceID{NodeUID: options.NodeUID, ServiceEpoch: 1, BootID: r.bootID}, PublicKey: r.sessionSigner.PublicKey(), ActionID: "late-owned", Position: queue.Position{Index: 2}}
	if err := r.bindOwnedManagementClaim(ownedServiceClaim{Claim: claim, ActionFingerprint: [32]byte{1}, AuditSequence: 1}); err == nil {
		t.Fatal("关闭后迟到的启动确认仍发布Gate")
	}
	if r.authGate.Load() != nil || r.dataGate.Load() != nil {
		t.Fatal("关闭后出现新Gate")
	}
}

func TestServiceBootstrapWorkersJoinBlockedStateRead(t *testing.T) {
	for _, kind := range []string{"combined", "data"} {
		t.Run(kind, func(t *testing.T) {
			options := testNodeOptions(t)
			options.DataDir = shortNodeRoot(t)
			r := newBootstrapTestRuntime(t, options, [16]byte{12}, true)
			r.ctx, r.cancel = context.WithCancel(context.Background())
			defer r.cancel()
			defer r.externalCancel()
			// 持有真实节点状态锁，让启动任务进入不可伪造完成的本地读取等待。
			r.nodeState.mu.Lock()
			released := false
			defer func() {
				if !released {
					r.nodeState.mu.Unlock()
				}
			}()
			if kind == "data" {
				go r.dataAuthorityWorker()
			} else {
				go r.serviceWorker()
			}
			deadline := time.NewTimer(2 * time.Second)
			defer deadline.Stop()
			for {
				if !r.serviceStartMu.TryLock() {
					break
				}
				r.serviceStartMu.Unlock()
				select {
				case <-deadline.C:
					t.Fatal("启动任务未进入状态读取")
				case <-time.After(time.Millisecond):
				}
			}
			r.externalSealed.Store(true)
			r.externalCancel()
			select {
			case <-r.serviceDone:
				t.Fatal("启动读取未退出就提前报告worker完成")
			case <-time.After(20 * time.Millisecond):
			}
			r.nodeState.mu.Unlock()
			released = true
			select {
			case <-r.serviceDone:
			case <-time.After(2 * time.Second):
				t.Fatal("读取解除后worker未真实退出")
			}
			if r.authGate.Load() != nil || r.dataGate.Load() != nil || r.serviceClaim.Load() != nil {
				t.Fatal("取消后发布了新的Claim/Gate")
			}
		})
	}
}
