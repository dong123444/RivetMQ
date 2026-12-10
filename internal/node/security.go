package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const securityRefreshSlots = 4

const (
	maxPendingInstallCommands = 64
	maxPendingPolicyCommands  = 2048
	maxCachedSecurityCommand  = 4 << 10
)

// authorityResourceProjection只指导是否补做完整proof读取，最终授权仍由AuthGate执行。
type authorityResourceProjection struct {
	found          bool
	tombstone      bool
	mode           queue.QueueMode
	lifecycleEpoch uint64
	bindings       map[queue.PartitionUID]queue.OwnerGroupUID
}

var (
	ErrExternalNotReady = errors.New("AUTHORITY_UNAVAILABLE: 服务实例未完成登记和完整 authority proof 安装")
	ErrExternalSealed   = auth.ErrServiceSealed
)

// securityTestHooks 只供同包故障测试在启动测试节点前设置，生产默认均为空。
var securityTestHooks struct {
	AfterServiceRegistration            func(meta.ServiceInstanceID)
	AfterGateInstallBeforeAck           func(uint64, [32]byte)
	AfterInstallAck                     func(meta.ServiceInstallReceipt)
	BeforePolicyObservation             func(queue.QueueUID, queue.PartitionUID, meta.ActionID)
	AfterExternalSealJoinBeforeStopSign func(meta.ServiceInstanceID)
	AfterNodeSessionWriteResult         func(meta.Command, meta.Result)
	AfterDataActivationResult           func(meta.Command, meta.Result) error
	AfterBootstrapCandidateRead         func(meta.NodeUID, string, time.Duration, error)
}

func (r *Runtime) initializeSecurity() error {
	if r == nil {
		return ErrExternalNotReady
	}
	signer, err := auth.NewSessionSigner()
	if err != nil {
		return err
	}
	var registrationNonce [16]byte
	if _, err := rand.Read(registrationNonce[:]); err != nil {
		return err
	}
	// 管理对象在claim前固定Boot；最终管理Gate由统一启动链路获得真实claim后绑定。
	authority, err := auth.NewManagementAuthority(auth.ManagementBootBinding{ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Boot: meta.ServiceBootIdentity{NodeUID: r.options.NodeUID, BootID: r.bootID}, PublicKey: signer.PublicKey()})
	if err != nil {
		return err
	}
	r.managementAuthority = authority
	r.sessionSigner = signer
	r.authGate.Store(nil)
	r.registrationNonce = registrationNonce
	r.refreshSlots = make(chan struct{}, securityRefreshSlots)
	r.managementProofSlot = make(chan struct{}, 1)
	r.dataAuthoritySlot = make(chan struct{}, 1)
	r.ownDataGrantSlot = make(chan struct{}, 1)
	r.serviceDone = make(chan struct{})
	r.externalCtx, r.externalCancel = context.WithCancel(context.Background())
	r.externalActive = make(map[uint64]struct{})
	r.externalJoined = make(chan struct{})
	r.desiredResources = make(map[queue.QueueUID]struct{})
	r.resourceRefs = make(map[queue.QueueUID]uint32)
	r.authorityProjection = make(map[queue.QueueUID]authorityResourceProjection)
	r.installAcks = make(map[string]meta.ServiceInstallReceipt)
	r.pendingInstallCommands = make(map[string]meta.Command)
	r.pendingPolicyCommands = make(map[string]meta.Command)
	return nil
}

func (r *Runtime) externalReady() error {
	return r.externalReadyForUse(meta.AuthorityManagement)
}

func (r *Runtime) externalReadyForUse(use meta.AuthorityUse) error {
	if r == nil || r.sessionSigner == nil || r.externalSealed.Load() || r.closing.Load() {
		return ErrExternalSealed
	}
	if !r.registered.Load() {
		return ErrExternalNotReady
	}
	switch use {
	case meta.AuthorityManagement:
		if r.authGate.Load() == nil || !r.authInstalled.Load() {
			return ErrExternalNotReady
		}
	case meta.AuthorityData:
		if r.dataGate.Load() == nil || !r.dataAuthorityInstalled.Load() {
			return ErrExternalNotReady
		}
	default:
		return auth.ErrPermissionDenied
	}
	return nil
}

func (r *Runtime) beginDataOperation(ctx context.Context) (func(), context.Context, error) {
	return r.beginExternalOperationForUse(ctx, meta.AuthorityData)
}

func (r *Runtime) dataGroup(scope logcodec.Scope) (*managedGroup, error) {
	return r.externalGroupForUse(scope, meta.AuthorityData)
}

func (r *Runtime) beginExternalOperation(ctx context.Context) (func(), context.Context, error) {
	return r.beginExternalOperationForUse(ctx, meta.AuthorityManagement)
}

func (r *Runtime) beginExternalOperationForUse(ctx context.Context, use meta.AuthorityUse) (func(), context.Context, error) {
	if ctx == nil {
		return nil, nil, errors.New("external operation context 不能为空")
	}
	if err := r.externalReadyForUse(use); err != nil {
		return nil, nil, err
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, nil, err
	}
	r.externalMu.Lock()
	if r.externalSealed.Load() {
		r.externalMu.Unlock()
		done()
		return nil, nil, ErrExternalSealed
	}
	if len(r.externalActive) >= auth.MaxWaitTickets {
		r.externalMu.Unlock()
		done()
		return nil, nil, auth.ErrResourceLimit
	}
	r.externalSeq++
	if r.externalSeq == 0 {
		r.externalMu.Unlock()
		done()
		return nil, nil, errors.New("external operation sequence exhausted")
	}
	seq := r.externalSeq
	r.externalActive[seq] = struct{}{}
	r.externalWG.Add(1)
	r.externalMu.Unlock()
	joined := func() {
		r.externalMu.Lock()
		delete(r.externalActive, seq)
		r.externalMu.Unlock()
		r.externalWG.Done()
		done()
	}
	opCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.externalCtx, cancel)
	return func() { stop(); cancel(); joined() }, opCtx, nil
}

func (r *Runtime) externalGroup(scope logcodec.Scope) (*managedGroup, error) {
	return r.externalGroupForUse(scope, meta.AuthorityManagement)
}

func (r *Runtime) externalGroupForUse(scope logcodec.Scope, use meta.AuthorityUse) (*managedGroup, error) {
	if err := r.externalReadyForUse(use); err != nil {
		return nil, err
	}
	if scope.ClusterUID != string(r.options.ClusterUID) {
		return nil, auth.ErrPermissionDenied
	}
	r.groupsMu.RLock()
	group := r.groups[scope]
	closed := group == nil || group.closed || group.retiring.Load()
	r.groupsMu.RUnlock()
	if closed {
		return nil, auth.ErrAuthorityUnavailable
	}
	return group, nil
}

func (r *Runtime) isGroupOpen(group *managedGroup) bool {
	if r == nil || group == nil {
		return false
	}
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	return !group.closed && !group.retiring.Load()
}

// dataAuthorityQueueUIDs只反映本机实际托管职责；管理查询引用不产生DATA授权申请。
func (r *Runtime) dataAuthorityQueueUIDs() ([]queue.QueueUID, error) {
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	resources := make(map[queue.QueueUID]struct{})
	for _, group := range r.groups {
		if !group.closed && group.queueUID != "" {
			resources[group.queueUID] = struct{}{}
		}
	}
	if len(resources) > auth.MaxAuthorityResources {
		return nil, auth.ErrResourceLimit
	}
	out := make([]queue.QueueUID, 0, len(resources))
	for uid := range resources {
		out = append(out, uid)
	}
	slices.Sort(out)
	return out, nil
}

func (r *Runtime) authorityQueueUIDs() ([]queue.QueueUID, error) {
	// 同时持有时固定 resourceMu -> groupsMu 顺序；managed groups 与临时引用
	// 优先，合法的持续Meta目标仅占剩余预算。
	r.resourceMu.Lock()
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	defer r.resourceMu.Unlock()
	resources := make(map[queue.QueueUID]struct{})
	for _, group := range r.groups {
		if !group.closed && group.queueUID != "" {
			resources[group.queueUID] = struct{}{}
		}
	}
	if len(resources) > auth.MaxAuthorityResources {
		return nil, auth.ErrResourceLimit
	}
	refs := make([]queue.QueueUID, 0, len(r.resourceRefs))
	for uid := range r.resourceRefs {
		refs = append(refs, uid)
	}
	slices.Sort(refs)
	for _, uid := range refs {
		if _, exists := resources[uid]; exists {
			continue
		}
		if len(resources) == auth.MaxAuthorityResources {
			// 并发拓扑增长时保全实际managed group的proof，超额临时请求随后会被owner拒绝。
			delete(r.resourceRefs, uid)
			continue
		}
		resources[uid] = struct{}{}
	}
	desired := make([]queue.QueueUID, 0, len(r.desiredResources))
	for uid := range r.desiredResources {
		desired = append(desired, uid)
	}
	slices.Sort(desired)
	for _, uid := range desired {
		if _, exists := resources[uid]; exists {
			continue
		}
		if len(resources) == auth.MaxAuthorityResources {
			delete(r.desiredResources, uid)
			continue
		}
		resources[uid] = struct{}{}
	}
	out := make([]queue.QueueUID, 0, len(resources))
	for uid := range resources {
		out = append(out, uid)
	}
	slices.Sort(out)
	return out, nil
}

// reserveAuthorityResource 为一次Meta权限刷新保留UID；拒绝路径可立即释放，
// 最终owner授权且对象存在时才将其提升为持续desired资源。
func (r *Runtime) reserveAuthorityResource(uid queue.QueueUID) (func(bool), error) {
	if uid == "" {
		return nil, auth.ErrPermissionDenied
	}
	r.resourceMu.Lock()
	r.groupsMu.RLock()
	if r.resourceRefs == nil {
		r.resourceRefs = make(map[queue.QueueUID]uint32)
	}
	if r.desiredResources == nil {
		r.desiredResources = make(map[queue.QueueUID]struct{})
	}
	groups := make(map[queue.QueueUID]struct{})
	for _, group := range r.groups {
		if !group.closed && group.queueUID != "" {
			groups[group.queueUID] = struct{}{}
		}
	}
	if _, covered := groups[uid]; covered {
		r.groupsMu.RUnlock()
		r.resourceMu.Unlock()
		return func(bool) {}, nil
	}
	union := make(map[queue.QueueUID]struct{}, len(groups)+len(r.desiredResources)+len(r.resourceRefs)+1)
	for q := range groups {
		union[q] = struct{}{}
	}
	for q := range r.desiredResources {
		union[q] = struct{}{}
	}
	for q := range r.resourceRefs {
		union[q] = struct{}{}
	}
	if len(union) > auth.MaxAuthorityResources {
		r.groupsMu.RUnlock()
		r.resourceMu.Unlock()
		return nil, auth.ErrResourceLimit
	}
	if _, exists := union[uid]; !exists && len(union) >= auth.MaxAuthorityResources {
		r.groupsMu.RUnlock()
		r.resourceMu.Unlock()
		return nil, auth.ErrResourceLimit
	}
	r.resourceRefs[uid]++
	r.groupsMu.RUnlock()
	r.resourceMu.Unlock()
	var once sync.Once
	return func(keep bool) {
		once.Do(func() {
			r.resourceMu.Lock()
			r.groupsMu.RLock()
			if n := r.resourceRefs[uid]; n <= 1 {
				delete(r.resourceRefs, uid)
			} else {
				r.resourceRefs[uid] = n - 1
			}
			if keep {
				covered := false
				for _, group := range r.groups {
					if !group.closed && group.queueUID == uid {
						covered = true
						break
					}
				}
				if !covered {
					union := make(map[queue.QueueUID]struct{}, len(r.desiredResources)+len(r.resourceRefs))
					for q := range r.desiredResources {
						union[q] = struct{}{}
					}
					for q := range r.resourceRefs {
						union[q] = struct{}{}
					}
					for _, group := range r.groups {
						if !group.closed && group.queueUID != "" {
							union[group.queueUID] = struct{}{}
						}
					}
					if _, exists := union[uid]; exists || len(union) < auth.MaxAuthorityResources {
						r.desiredResources[uid] = struct{}{}
					}
				}
			}
			r.groupsMu.RUnlock()
			r.resourceMu.Unlock()
		})
	}, nil
}

func (r *Runtime) hasAuthorityResource(uid queue.QueueUID) bool {
	if uid == "" {
		return false
	}
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	if _, ok := r.desiredResources[uid]; ok {
		return true
	}
	if r.resourceRefs[uid] != 0 {
		return true
	}
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	for _, group := range r.groups {
		if !group.closed && group.queueUID == uid {
			return true
		}
	}
	return false
}

func (r *Runtime) rememberAuthorityProjection(snapshot auth.Snapshot, readIndex uint64) {
	projection := projectAuthorityResources(snapshot)
	r.resourceMu.Lock()
	r.authorityProjection = projection
	r.authorityReadIndex = readIndex
	r.resourceMu.Unlock()
}

func projectAuthorityResources(snapshot auth.Snapshot) map[queue.QueueUID]authorityResourceProjection {
	projection := make(map[queue.QueueUID]authorityResourceProjection, len(snapshot.Resources))
	for _, resource := range snapshot.Resources {
		bindings := make(map[queue.PartitionUID]queue.OwnerGroupUID, len(resource.Bindings))
		for _, binding := range resource.Bindings {
			bindings[binding.PartitionUID] = binding.OwnerGroupUID
		}
		projection[resource.QueueUID] = authorityResourceProjection{found: resource.Found, tombstone: resource.Tombstone,
			mode: resource.Mode, lifecycleEpoch: resource.LifecycleEpoch, bindings: bindings}
	}
	return projection
}

func (r *Runtime) rememberDataAuthorityProjection(snapshot auth.Snapshot, readIndex uint64) {
	projection := projectAuthorityResources(snapshot)
	r.resourceMu.Lock()
	r.dataAuthorityProjection = projection
	r.dataAuthorityReadIndex = readIndex
	r.resourceMu.Unlock()
}

func (r *Runtime) dataGroupNeedsAuthorityRefresh(group *managedGroup) bool {
	if group == nil {
		return true
	}
	r.resourceMu.Lock()
	projection, ok := r.dataAuthorityProjection[group.queueUID]
	readIndex := r.dataAuthorityReadIndex
	r.resourceMu.Unlock()
	if !ok || readIndex == 0 || !projection.found || projection.tombstone || projection.mode == queue.ModeCreating || projection.mode == queue.ModeDeleted {
		return true
	}
	owner, ok := projection.bindings[group.plan.scope.PartitionUID]
	return !ok || owner != group.plan.scope.OwnerGroupUID
}

func (r *Runtime) ensureDataGroupAuthority(ctx context.Context, group *managedGroup) error {
	if r.dataAuthorityInstalled.Load() && !r.dataGroupNeedsAuthorityRefresh(group) {
		return nil
	}
	queues, err := r.dataAuthorityQueueUIDs()
	if err != nil {
		return err
	}
	if err := r.refreshDataAuthority(ctx, queues); err != nil {
		return err
	}
	if !r.dataAuthorityInstalled.Load() || r.dataGroupNeedsAuthorityRefresh(group) {
		return auth.ErrAuthorityUnavailable
	}
	return nil
}

func (r *Runtime) acquireRefreshSlot(ctx context.Context) (func(), error) {
	if r == nil || r.refreshSlots == nil {
		return nil, auth.ErrResourceLimit
	}
	select {
	case r.refreshSlots <- struct{}{}:
		return func() { <-r.refreshSlots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, ErrExternalSealed
	}
}

func (r *Runtime) refreshAuthorityWithSlot(ctx context.Context) error {
	release, err := r.acquireRefreshSlot(ctx)
	if err != nil {
		return err
	}
	defer release()
	return r.refreshAuthority(ctx)
}

func (r *Runtime) serviceWorker() {
	defer close(r.serviceDone)
	workers := 7
	done := make(chan struct{}, workers)
	go func() { defer func() { done <- struct{}{} }(); r.serviceBootstrapWorker(r.externalCtx) }()
	go func() { defer func() { done <- struct{}{} }(); r.registrationRefreshWorker() }()
	go func() { defer func() { done <- struct{}{} }(); r.enforcementWorker() }()
	go func() { defer func() { done <- struct{}{} }(); r.policyWorker() }()
	go func() { defer func() { done <- struct{}{} }(); r.serviceDataCoordinationWorker() }()
	go func() { defer func() { done <- struct{}{} }(); r.enrollmentWorker() }()
	go func() { defer func() { done <- struct{}{} }(); r.serviceRetirementWorker() }()
	<-r.externalCtx.Done()
	for i := 0; i < workers; i++ {
		<-done
	}
}

// dataAuthorityWorker自动推进当前进程的登记和管理安装，复用持久原动作确认路径。
// 协议夹具暂停自动服务时仍只续期已确认版本，不替测试发送新的安装动作。
func (r *Runtime) dataAuthorityWorker() {
	defer close(r.serviceDone)
	policyDone := make(chan struct{})
	go func() { defer close(policyDone); r.policyWorker() }()
	defer func() { <-policyDone }()
	coordinationDone := make(chan struct{})
	go func() { defer close(coordinationDone); r.serviceDataCoordinationWorker() }()
	defer func() { <-coordinationDone }()
	bootstrapCtx, cancelBootstrap := context.WithCancel(r.externalCtx)
	bootstrapDone := make(chan struct{})
	go func() {
		defer close(bootstrapDone)
		r.serviceBootstrapWorker(bootstrapCtx)
	}()
	defer func() {
		cancelBootstrap()
		<-bootstrapDone
	}()
	ticker := time.NewTicker(auth.MaxTTL / 3)
	defer ticker.Stop()
	for {
		select {
		case <-r.externalCtx.Done():
			return
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		}
		if r.externalSealed.Load() || r.closing.Load() {
			return
		}
		if !r.serviceDataPausedForTest.Load() {
			ctx, cancel := context.WithTimeout(r.externalCtx, 4*time.Second)
			// 显式API和后台共用dataServiceSlots及原请求日志；UNKNOWN只查原动作，
			// 不能因为下一次tick到来而另发登记或安装。
			_ = r.BootstrapDataService(ctx)
			cancel()
			continue
		}
		if !r.dataRenewEnabled.Load() || !r.registered.Load() || !r.authInstalled.Load() {
			continue
		}
		r.resourceMu.Lock()
		hasPending := len(r.pendingInstallCommands) != 0
		r.resourceMu.Unlock()
		if hasPending {
			continue
		}
		select {
		case r.dataServiceSlots <- struct{}{}:
		default:
			continue
		}
		func() {
			defer func() { <-r.dataServiceSlots }()
			// 显式引导可能刚释放槽；再次检查待确认状态，不能替它重放UNKNOWN。
			r.resourceMu.Lock()
			hasPending := len(r.pendingInstallCommands) != 0
			r.resourceMu.Unlock()
			if hasPending || r.externalSealed.Load() || r.closing.Load() || !r.dataRenewEnabled.Load() || !r.registered.Load() || !r.authInstalled.Load() {
				return
			}
			ctx, cancel := r.runtimeContext(r.externalCtx)
			defer cancel()
			ctx, stop := context.WithTimeout(ctx, 2*auth.MaxTTL/3)
			defer stop()
			// 失败只等下个tick；不注册、签名安装、提交回执或变更pending。
			_ = r.refreshAuthorityMode(ctx, false)
		}()
	}
}

func (r *Runtime) registrationRefreshWorker() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastRefresh := time.Time{}
	for {
		if !r.registered.Load() {
			ctx, cancel := context.WithTimeout(r.externalCtx, 4*time.Second)
			release, err := r.acquireRefreshSlot(ctx)
			if err == nil {
				err = r.registerService(ctx)
				release()
			}
			cancel()
			if err == nil {
				lastRefresh = time.Time{}
			}
		} else if lastRefresh.IsZero() || time.Since(lastRefresh) >= auth.MaxTTL/3 {
			ctx, cancel := context.WithTimeout(r.externalCtx, 4*time.Second)
			release, err := r.acquireRefreshSlot(ctx)
			if err == nil {
				lastRefresh = time.Now()
				err = r.refreshAuthority(ctx)
				release()
			}
			cancel()
		}
		select {
		case <-r.externalCtx.Done():
			return
		case <-tick.C:
		}
	}
}

func (r *Runtime) enforcementWorker() {
	r.runPeriodicSecurityTask(r.reconcileSecurityEnforcements)
}

func (r *Runtime) policyWorker() {
	r.runPeriodicSecurityTask(func(ctx context.Context) error {
		if localMetaReplica(r.options) == 0 && (r.serviceDataPausedForTest.Load() || !r.registered.Load()) {
			return auth.ErrAuthorityUnavailable
		}
		return r.reconcilePolicyRollouts(ctx)
	})
}

func (r *Runtime) runPeriodicSecurityTask(task func(context.Context) error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.externalCtx.Done():
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(r.externalCtx, 4*time.Second)
		release, err := r.acquireRefreshSlot(ctx)
		if err == nil {
			_ = task(ctx)
			release()
		}
		cancel()
	}
}

func securityAction(operation string, instance meta.ServiceInstanceID, fields ...string) meta.ActionID {
	values := []string{string(instance.NodeUID), fmt.Sprintf("%x", instance.BootID)}
	values = append(values, fields...)
	return internalActionID(operation, values...)
}

func securityInstance(r *Runtime) meta.ServiceInstanceID {
	if r != nil {
		if claim := r.serviceClaim.Load(); claim != nil {
			return claim.Instance
		}
	}
	return meta.ServiceInstanceID{NodeUID: r.options.NodeUID, BootID: r.bootID}
}
