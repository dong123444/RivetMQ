package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

var (
	errServiceBootstrapClaimUnavailable = errors.New("service bootstrap is blocked: authenticated OwnStart control is unavailable")
	errServiceBootstrapOldIntent        = errors.New("service bootstrap is blocked: prior-boot intent requires authoritative resolution")
	errServiceBootstrapRejected         = errors.New("统一启动原Action已被权威拒绝，保留原意图并停止调度")
)

// serviceBootstrapWorker只推进本进程的固定启动意图；业务写入不经过此重试循环。
func (r *Runtime) serviceBootstrapWorker(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil || r.externalSealed.Load() || r.closing.Load() {
			return
		}
		attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := r.reconcileServiceBootstrap(attempt)
		cancel()
		var rejected nodeStateRejectedError
		if err == nil || errors.Is(err, errServiceBootstrapRejected) || errors.Is(err, errNodeStatePoisoned) || errors.Is(err, ErrExternalSealed) || errors.As(err, &rejected) {
			return
		}
		// reconcile内先查原Action；只有当前Boot持久原请求允许原样发送。
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// reconcileServiceBootstrap 先确认原Action，再提交当前Boot冻结请求；可信Owned落盘后才发布最终Gate。
func (r *Runtime) reconcileServiceBootstrap(ctx context.Context) error {
	if r == nil || ctx == nil || ctx.Err() != nil || r.nodeState == nil || r.sessionSigner == nil || r.managementAuthority == nil {
		return auth.ErrAuthorityUnavailable
	}
	r.serviceStartMu.Lock()
	defer r.serviceStartMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	intent, hasIntent, owned, hasOwned, err := r.nodeState.ReadCurrent()
	if err != nil {
		return err
	}
	if hasOwned && owned.Claim.Instance.NodeUID == r.options.NodeUID && owned.Claim.Instance.BootID == r.bootID && owned.Claim.PublicKey == r.sessionSigner.PublicKey() {
		return r.bindOwnedManagementClaim(owned)
	}
	if r.client == nil || r.ctx == nil {
		if hasIntent && intent.Boot.BootID != r.bootID {
			return errServiceBootstrapOldIntent
		}
		return errServiceBootstrapClaimUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if hasIntent && intent.Boot.BootID != r.bootID {
		request, response, err := r.queryServiceStart(ctx, intent, raftplane.ServiceLifecycleOwnClaimResult)
		if err != nil {
			return err
		}
		if err := r.nodeState.ResolvePreviousStart(request, response, meta.ServiceBootIdentity{NodeUID: r.options.NodeUID, BootID: r.bootID}); err != nil {
			return err
		}
		intent, hasIntent, owned, hasOwned, err = r.nodeState.ReadCurrent()
		if err != nil {
			return err
		}
	}
	if !hasIntent {
		var expectedEpoch uint64
		var expectedBoot [16]byte
		if hasOwned {
			expectedEpoch, expectedBoot = owned.Claim.Instance.ServiceEpoch, owned.Claim.Instance.BootID
		}
		admin := meta.AdminContext{ActionID: securityAction("service-start", meta.ServiceInstanceID{NodeUID: r.options.NodeUID, BootID: r.bootID}), Principal: "node:" + string(r.options.NodeUID), Reason: "统一服务启动"}
		input, err := r.PrepareServiceStart(ctx, admin, expectedEpoch, expectedBoot)
		if err != nil {
			return err
		}
		fingerprint, err := meta.AdminFingerprint(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input})
		if err != nil {
			return err
		}
		intent = serviceStartIntent{Boot: input.Start.Identity, Command: input, Admin: admin, Fingerprint: fingerprint}
		if err := r.nodeState.SaveStartIntent(intent); err != nil {
			return err
		}
	}
	if intent.Boot.BootID != r.bootID || intent.Command.Start.PublicKey != r.sessionSigner.PublicKey() {
		return errServiceBootstrapOldIntent
	}
	_, response, err := r.queryServiceStart(ctx, intent, raftplane.ServiceLifecycleOwnClaimResult)
	if err != nil {
		return err
	}
	if !response.ActionProof.Value.Found {
		// 唯一允许的未知结果重试是本进程同一持久启动请求；不改Action、签名或前代CAS。
		_, response, err = r.queryServiceStart(ctx, intent, raftplane.ServiceLifecycleOwnStart)
		if err != nil {
			return err
		}
	}
	action := response.ActionProof.Value.Action
	if action != nil && action.FirstResult.Code != meta.CodeApplied {
		return fmt.Errorf("%w: %s", errServiceBootstrapRejected, action.FirstResult.Code)
	}
	if action == nil || response.ClaimProof == nil || response.ClaimProof.Value.Audit == nil || response.ClaimProof.Value.Audit.AfterServiceSession == nil {
		return fmt.Errorf("统一启动原Action未应用，停止接管且保留原意图: %v", action)
	}
	session := response.ClaimProof.Value.Audit.AfterServiceSession
	owned = ownedServiceClaim{Claim: meta.ServiceClaim{ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Instance: session.Instance, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}, ActionFingerprint: action.Fingerprint, AuditSequence: action.AuditSequence}
	if err := r.nodeState.SaveOwnedClaim(owned); err != nil {
		return err
	}
	return r.bindOwnedManagementClaim(owned)
}

func (r *Runtime) queryServiceStart(ctx context.Context, intent serviceStartIntent, kind string) (raftplane.ServiceLifecycleRequest, raftplane.ServiceLifecycleResponse, error) {
	var leader string
	var replica uint64
	if runner := r.meta.Load(); runner != nil {
		status := runner.Status()
		if !status.Ready || status.Fault != nil {
			return raftplane.ServiceLifecycleRequest{}, raftplane.ServiceLifecycleResponse{}, errServiceBootstrapClaimUnavailable
		}
		replica, leader = status.LeaderID, r.peerForReplica(status.LeaderID)
	} else {
		bootstrap, err := r.ReadNodeBootstrap(ctx)
		if err != nil {
			return raftplane.ServiceLifecycleRequest{}, raftplane.ServiceLifecycleResponse{}, err
		}
		if bootstrap.Proof == nil {
			return raftplane.ServiceLifecycleRequest{}, raftplane.ServiceLifecycleResponse{}, errServiceBootstrapClaimUnavailable
		}
		replica, leader = bootstrap.Proof.ReplicaID, bootstrap.FromNodeUID
	}
	if replica == 0 || leader == "" || r.metaReplica(meta.NodeUID(leader)) != replica {
		return raftplane.ServiceLifecycleRequest{}, raftplane.ServiceLifecycleResponse{}, errServiceBootstrapClaimUnavailable
	}
	nonce := intent.Command.Start.Nonce
	if kind == raftplane.ServiceLifecycleOwnClaimResult {
		if _, err := rand.Read(nonce[:]); err != nil {
			return raftplane.ServiceLifecycleRequest{}, raftplane.ServiceLifecycleResponse{}, err
		}
	}
	request := raftplane.ServiceLifecycleRequest{Kind: kind, Admin: intent.Admin, Takeover: intent.Command.Clone(), ExpectedFingerprint: intent.Fingerprint, Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: leader, ControllerReplicaID: replica, FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}}
	if leader == string(r.options.NodeUID) {
		peer, ok := r.trustedPeer(leader)
		if !ok {
			return request, raftplane.ServiceLifecycleResponse{}, auth.ErrAuthorityUnavailable
		}
		response, err := r.HandleServiceLifecycle(ctx, peer, request)
		return request, response, err
	}
	response, err := r.client.ServiceLifecycle(ctx, request)
	return request, response, err
}

func (r *Runtime) bindOwnedManagementClaim(owned ownedServiceClaim) error {
	claim := owned.Claim
	if r == nil || r.sessionSigner == nil || r.managementAuthority == nil || claim.Validate() != nil ||
		claim.ClusterUID != r.options.ClusterUID || claim.MetaGroupUID != r.options.MetaGroupUID ||
		claim.Instance.NodeUID != r.options.NodeUID || claim.Instance.BootID != r.bootID || claim.PublicKey != r.sessionSigner.PublicKey() ||
		owned.ActionFingerprint == ([32]byte{}) || owned.AuditSequence == 0 {
		return auth.ErrAuthorityUnavailable
	}
	r.serviceBootstrapMu.Lock()
	defer r.serviceBootstrapMu.Unlock()
	if r.externalSealed.Load() || r.closing.Load() {
		return ErrExternalSealed
	}
	if current := r.serviceClaim.Load(); current != nil {
		if *current != claim || r.authGate.Load() == nil || r.dataGate.Load() == nil {
			return auth.ErrAuthorityUnavailable
		}
		return nil
	}
	if r.authGate.Load() != nil || r.dataGate.Load() != nil {
		return auth.ErrAuthorityUnavailable
	}
	identity := auth.InstanceIdentity{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: r.options.ClusterUID,
		MetaGroupUID: r.options.MetaGroupUID, Instance: claim.Instance, PublicKey: claim.PublicKey}
	gate, err := auth.NewGate(identity, auth.DefaultLimits(), time.Now)
	if err != nil {
		return err
	}
	dataIdentity := identity
	dataIdentity.Use = meta.AuthorityData
	dataGate, err := auth.NewGate(dataIdentity, auth.DefaultLimits(), time.Now)
	if err != nil {
		return err
	}
	if err := r.managementAuthority.Bind(gate); err != nil {
		return err
	}
	// serviceBootstrapMu覆盖校验、Bind和唯一发布；初始化阶段的nil Store早于启动并发。
	if !r.authGate.CompareAndSwap(nil, gate) {
		return auth.ErrAuthorityUnavailable
	}
	// DATA只建立固定身份，必须另装当前grant及真实target资格后才可使用。
	if !r.dataGate.CompareAndSwap(nil, dataGate) {
		return auth.ErrAuthorityUnavailable
	}
	claimCopy := claim
	r.serviceClaim.Store(&claimCopy)
	return nil
}

// closeAuthorityGates与唯一发布锁协作；两用途同时永久封口，超时也必须join封口任务。
func (r *Runtime) closeAuthorityGates(ctx context.Context) error {
	r.dataAuthorityInstalled.Store(false)
	r.serviceBootstrapMu.Lock()
	provider, management, data := r.managementAuthority, r.authGate.Load(), r.dataGate.Load()
	r.serviceBootstrapMu.Unlock()
	var tasks []func() error
	if provider != nil {
		tasks = append(tasks, func() error { return provider.Close(ctx) })
	} else if management != nil {
		tasks = append(tasks, func() error { return management.CloseAdmission(ctx) })
	}
	if data != nil {
		tasks = append(tasks, func() error { return data.CloseAdmission(ctx) })
	}
	results := make(chan error, len(tasks))
	for _, task := range tasks {
		go func(fn func() error) { results <- fn() }(task)
	}
	var err error
	for range tasks {
		err = errors.Join(err, <-results)
	}
	return err
}
