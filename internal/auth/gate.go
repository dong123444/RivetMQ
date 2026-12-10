package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

var (
	ErrAuthorityUnavailable = errors.New("AUTHORITY_UNAVAILABLE")
	ErrUnauthenticated      = errors.New("UNAUTHENTICATED")
	ErrPermissionDenied     = errors.New("PERMISSION_DENIED")
	ErrResourceLimit        = errors.New("RESOURCE_LIMIT")
	ErrServiceSealed        = errors.New("SERVICE_SEALED")
	dummySecretHash         = sha256.Sum256([]byte("rivetmq.auth.unknown-key-dummy.v1"))
)

type installedProof struct {
	snapshot       Snapshot
	expires        time.Time
	read           uint64
	term           uint64
	sequence       uint64
	resourceDigest [32]byte
}

// Gate 原子发布 authority proof，并在同一把短锁内做最终接纳。
type Gate struct {
	mu            sync.Mutex
	identity      InstanceIdentity
	limits        Limits
	now           func() time.Time
	sequence      uint64
	pending       *ProofRequest
	installed     *installedProof
	sealed        atomic.Bool
	active        int
	waiters       map[*WaitTicket]struct{}
	sealedReceipt *meta.ServiceStopReceipt
	// DATA高水位跨证明撤销保留，禁止历史授权在较新读取中复活。
	dataGrantPosition queue.Position
	dataGrantDigest   [32]byte
	dataGrantRevoked  bool
}

// String 避免门禁日志打印快照、credential hash 或实例公钥。
func (g *Gate) String() string { return "Gate{[REDACTED]}" }

// GoString 同样保护 fmt %#v 输出。
func (g *Gate) GoString() string { return g.String() }

// NewGate 创建绑定单一服务 boot 的门禁。
func NewGate(identity InstanceIdentity, limits Limits, now func() time.Time) (*Gate, error) {
	if !identityClaimMatches(identity) {
		return nil, ErrAuthorityUnavailable
	}
	if err := identity.Instance.Validate(); err != nil || identity.ClusterUID == "" || identity.MetaGroupUID == "" || identity.PublicKey == ([32]byte{}) {
		return nil, errors.New("门禁实例身份无效")
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	return &Gate{identity: identity, limits: limits, now: now, waiters: make(map[*WaitTicket]struct{})}, nil
}

// BeginProof 只允许一个未完成 authority 请求，并捕获本地单调起始时刻。
func (g *Gate) BeginProof(queueUIDs []queue.QueueUID) (ProofRequest, error) {
	if len(queueUIDs) > g.limits.AuthorityResources {
		return ProofRequest{}, ErrResourceLimit
	}
	copyUIDs := append([]queue.QueueUID(nil), queueUIDs...)
	sort.Slice(copyUIDs, func(i, j int) bool { return copyUIDs[i] < copyUIDs[j] })
	for i, uid := range copyUIDs {
		if uid == "" || i > 0 && copyUIDs[i-1] == uid {
			return ProofRequest{}, ErrAuthorityUnavailable
		}
	}
	started := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sealed.Load() {
		return ProofRequest{}, ErrServiceSealed
	}
	if g.pending != nil {
		return ProofRequest{}, ErrResourceLimit
	}
	if g.sequence == ^uint64(0) {
		return ProofRequest{}, ErrResourceLimit
	}
	g.sequence++
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], g.sequence)
	copy(id[8:], g.identity.Instance.BootID[8:])
	request := ProofRequest{id: id, instance: g.identity, queueUIDs: copyUIDs, sequence: g.sequence, started: started}
	g.pending = &request
	return request, nil
}

// CancelProof 取消尚未完成的请求但保留 sequence 高水位。
func (g *Gate) CancelProof(request ProofRequest) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pending == nil || g.pending.id != request.id || g.pending.sequence != request.sequence {
		return ErrAuthorityUnavailable
	}
	g.pending = nil
	return nil
}

// Install 校验完整 proof 后发布门禁快照。签名/clone/digest 应在锁外完成。
func (g *Gate) Install(request ProofRequest, proof AuthorityProof) (meta.ServiceInstallReceipt, error) {
	var empty meta.ServiceInstallReceipt
	if proof.RequestID != request.id || request.instance != g.identity || request.sequence == 0 || request.id == ([16]byte{}) {
		return empty, ErrAuthorityUnavailable
	}
	failCurrent := func() {
		g.mu.Lock()
		if g.pending != nil && g.pending.id == request.id && g.pending.sequence == request.sequence {
			g.pending = nil
		}
		g.mu.Unlock()
	}
	if g.identity.Claim != (meta.ServiceClaim{}) && (proof.Claim != g.identity.Claim || proof.Use != g.identity.Use) {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	if err := proof.Snapshot.ValidateBudget(request.queueUIDs, g.limits); err != nil {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	snapshot := proof.Snapshot.Clone()
	if err := snapshot.ValidateWithLimits(g.identity, request.queueUIDs, g.limits); err != nil {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	resourceDigest, err := snapshot.ResourceDigest()
	if err != nil {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	resourceByUID := make(map[queue.QueueUID]AuthResource, len(snapshot.Resources))
	for _, resource := range snapshot.Resources {
		resourceByUID[resource.QueueUID] = resource
	}
	if proof.ClusterUID != g.identity.ClusterUID || proof.MetaGroupUID != g.identity.MetaGroupUID || proof.ReplicaID == 0 || proof.RunID == ([16]byte{}) || proof.ReadIndex == 0 || proof.AppliedIndex < proof.ReadIndex || proof.CommitIndex < proof.AppliedIndex || proof.ObservedTerm == 0 || proof.ReadIndex < snapshot.Instance.RegisteredPosition.Index || snapshot.ServiceSession != nil && proof.ReadIndex < snapshot.ServiceSession.ClaimPosition.Index {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	if snapshot.DataGrant != nil && snapshot.DataGrant.Position.Index > proof.ReadIndex {
		failCurrent()
		return empty, ErrAuthorityUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sealed.Load() || g.pending == nil || g.pending.id != request.id || g.pending.sequence != request.sequence || request.instance != g.identity {
		return empty, ErrAuthorityUnavailable
	}
	finish := func() {
		if g.pending != nil && g.pending.id == request.id && g.pending.sequence == request.sequence {
			g.pending = nil
		}
	}
	now := g.now()
	age := now.Sub(request.started)
	if age < 0 || age >= g.limits.TTL {
		finish()
		g.invalidateWaitersLocked()
		return empty, ErrAuthorityUnavailable
	}
	if grant := snapshot.DataGrant; grant != nil {
		order := grant.Position.Compare(g.dataGrantPosition)
		if order < 0 || order == 0 && (grant.Digest != g.dataGrantDigest || g.dataGrantRevoked) {
			finish()
			return empty, ErrAuthorityUnavailable
		}
	}
	if old := g.installed; old != nil {
		if previous := old.snapshot.ServiceSession; previous != nil && (snapshot.ServiceSession == nil || *previous != *snapshot.ServiceSession) {
			finish()
			return empty, ErrAuthorityUnavailable
		}

		if snapshot.Security.Epoch < old.snapshot.Security.Epoch || proof.ReadIndex < old.read || proof.ObservedTerm < old.term {
			finish()
			return empty, ErrAuthorityUnavailable
		}
		if snapshot.Security.Epoch == old.snapshot.Security.Epoch && snapshot.Security.Digest != old.snapshot.Security.Digest {
			finish()
			return empty, ErrAuthorityUnavailable
		}
		if proof.ReadIndex == old.read {
			if !reflect.DeepEqual(snapshot.DataGrant, old.snapshot.DataGrant) {
				finish()
				return empty, ErrAuthorityUnavailable
			}
			if snapshot.Security.Epoch != old.snapshot.Security.Epoch || snapshot.Security.Digest != old.snapshot.Security.Digest ||
				!preservesInstalledResources(old.snapshot.Resources, resourceByUID) {
				finish()
				return empty, ErrAuthorityUnavailable
			}
		}
	}
	if g.installed == nil || snapshot.Security.Epoch != g.installed.snapshot.Security.Epoch || resourceDigest != g.installed.resourceDigest {
		g.invalidateWaitersLocked()
	}
	if grant := snapshot.DataGrant; grant != nil {
		g.dataGrantPosition, g.dataGrantDigest = grant.Position, grant.Digest
		g.dataGrantRevoked = false
	} else if g.dataGrantPosition.Index != 0 {
		// 缺少当前grant是明确撤销，较新proof也不能复用同一历史授权。
		g.dataGrantRevoked = true
	}
	g.installed = &installedProof{snapshot: snapshot, expires: request.started.Add(g.limits.TTL), read: proof.ReadIndex, term: proof.ObservedTerm, sequence: request.sequence, resourceDigest: resourceDigest}
	g.pending = nil
	return meta.ServiceInstallReceipt{Claim: g.identity.Claim, Use: g.identity.Use, ClusterUID: g.identity.ClusterUID, Instance: g.identity.Instance, PublicKey: g.identity.PublicKey, SecurityEpoch: snapshot.Security.Epoch, SecurityDigest: snapshot.Security.Digest, ReadIndex: proof.ReadIndex, AppliedIndex: proof.AppliedIndex, CommitIndex: proof.CommitIndex, Nonce: proof.RequestID}, nil
}

// preservesInstalledResources 仅允许保留所有旧资源原样并扩展集合。
func preservesInstalledResources(old []AuthResource, next map[queue.QueueUID]AuthResource) bool {
	if len(next) < len(old) {
		return false
	}
	for _, resource := range old {
		candidate, found := next[resource.QueueUID]
		if !found || !reflect.DeepEqual(resource, candidate) {
			return false
		}
	}
	return true
}

// Authenticate 从当前完整快照认证，不保存 raw secret。
func (g *Gate) Authenticate(raw string) (Session, error) {
	id, actual, err := ParseAPIKey(raw)
	if err != nil {
		actual = [32]byte{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expireWaitersLocked()
	if g.sealed.Load() {
		return Session{}, ErrServiceSealed
	}
	if g.installed == nil || !g.now().Before(g.installed.expires) {
		if g.installed != nil && !g.now().Before(g.installed.expires) {
			g.invalidateWaitersLocked()
		}
		return Session{}, ErrAuthorityUnavailable
	}
	credential, found := findCredential(g.installed.snapshot.Credentials, meta.KeyID(id))
	expected := dummySecretHash
	if found {
		expected = credential.SecretHash
	}
	matched := VerifySecret(expected, actual)
	if !found || !matched || credential.Status != meta.CredentialActive || credential.SecurityEpoch > g.installed.snapshot.Security.Epoch {
		return Session{}, ErrUnauthenticated
	}
	return Session{keyID: credential.ID, principal: credential.Principal, securityEpoch: g.installed.snapshot.Security.Epoch, credentialRevision: credential.Revision, instance: g.identity.Instance, claim: g.identity.Claim}, nil
}

// CheckSession 只检查session当前是否有效，不做任何资源授权。
func (g *Gate) CheckSession(session Session) error {
	if g == nil {
		return ErrAuthorityUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.checkSessionLocked(session)
}

func (g *Gate) checkSessionLocked(session Session) error {
	g.expireWaitersLocked()
	if g.sealed.Load() {
		return ErrServiceSealed
	}
	installed := g.validInstalledLocked()
	if installed == nil {
		return ErrAuthorityUnavailable
	}
	if g.identity.Claim != (meta.ServiceClaim{}) && session.claim != g.identity.Claim {
		return ErrUnauthenticated
	}
	if session.keyID == "" || session.instance != g.identity.Instance || session.principal == "" || session.securityEpoch != installed.snapshot.Security.Epoch {
		return ErrUnauthenticated
	}
	credential, found := findCredential(installed.snapshot.Credentials, session.keyID)
	if !found || credential.Status != meta.CredentialActive || credential.Revision != session.credentialRevision || credential.Principal != session.principal || credential.SecurityEpoch > installed.snapshot.Security.Epoch {
		return ErrUnauthenticated
	}
	return nil
}

// Admit 在锁内重验权限并同步执行短 append callback。
func (g *Gate) Admit(session Session, admission Admission, appendCallback func() error) error {
	if appendCallback == nil {
		return ErrAuthorityUnavailable
	}
	if admission.Scope == ScopeDelivery {
		return ErrPermissionDenied
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expireWaitersLocked()
	if g.sealed.Load() {
		return ErrServiceSealed
	}
	installed := g.validInstalledLocked()
	if installed == nil {
		return ErrAuthorityUnavailable
	}
	if err := CheckAdmission(installed.snapshot, session, admission, g.identity); err != nil {
		return err
	}
	g.active++
	defer func() { g.active-- }()
	if err := appendCallback(); err != nil {
		return err
	}
	return nil
}

// lockContext 以 TryLock 轮询响应取消，不为每次等待额外创建常驻 goroutine。
func lockContext(ctx context.Context, mutex *sync.Mutex) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mutex.TryLock() {
			if err := ctx.Err(); err != nil {
				mutex.Unlock()
				return err
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Release 在敏感结果释放前再次核对当前权限。
func (g *Gate) Release(session Session, request ResourceRequest, release func() error) error {
	if g == nil || release == nil {
		return ErrAuthorityUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.releaseLocked(session, request, release)
}

func (g *Gate) releaseLocked(session Session, request ResourceRequest, release func() error) error {
	g.expireWaitersLocked()
	if g.sealed.Load() {
		return ErrServiceSealed
	}
	installed := g.validInstalledLocked()
	if installed == nil {
		return ErrAuthorityUnavailable
	}
	if request.Cluster {
		if request.Scope != ScopeCluster || len(request.QueueUIDs) != 0 || request.PartitionUID != "" || request.OwnerGroupUID != "" || request.LifecycleEpoch != 0 || request.Operation != "" {
			return ErrPermissionDenied
		}
		if err := CheckAdmission(installed.snapshot, session, Admission{Scope: ScopeCluster, Permission: request.Permission}, g.identity); err != nil {
			return err
		}
	} else if len(request.QueueUIDs) == 0 {
		return ErrPermissionDenied
	} else {
		if request.Scope == ScopeDelivery {
			if len(request.QueueUIDs) != 1 || request.Operation != "" || request.Permission != Permission(meta.PermissionQueueConsume) || request.PartitionUID == "" || request.OwnerGroupUID == "" || request.LifecycleEpoch == 0 {
				return ErrPermissionDenied
			}
		} else if request.Scope == ScopeMeta {
			if request.PartitionUID != "" || request.OwnerGroupUID != "" || request.LifecycleEpoch != 0 || request.Operation != "" {
				return ErrPermissionDenied
			}
		} else if request.Scope != ScopeData {
			return ErrPermissionDenied
		}
		for _, uid := range request.QueueUIDs {
			scope := request.Scope
			admission := Admission{Scope: scope, QueueUID: uid, OwnerGroupUID: request.OwnerGroupUID, PartitionUID: request.PartitionUID, LifecycleEpoch: request.LifecycleEpoch, Operation: request.Operation, Permission: request.Permission}
			if err := CheckAdmission(installed.snapshot, session, admission, g.identity); err != nil {
				return err
			}
		}
	}
	g.active++
	defer func() { g.active-- }()
	return release()
}

// ReleaseDataExecution在同一权限锁内验证捕获的grant、目标和敏感释放权限。
func (g *Gate) ReleaseDataExecution(session Session, request ResourceRequest, expected queue.ServiceExecution, release func() error) error {
	if g == nil || release == nil {
		return ErrAuthorityUnavailable
	}
	if expected.Validate() != nil || request.Cluster || (request.Scope != ScopeData && request.Scope != ScopeDelivery) || len(request.QueueUIDs) != 1 || request.QueueUIDs[0] != expected.Target.QueueUID || request.PartitionUID != expected.Target.PartitionUID || request.OwnerGroupUID != expected.Target.OwnerGroupUID || request.LifecycleEpoch != expected.Target.LifecycleEpoch {
		return ErrPermissionDenied
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	current, err := g.dataExecutionLocked(session, expected.Target)
	if err != nil {
		return err
	}
	if current != expected {
		return ErrAuthorityUnavailable
	}
	return g.releaseLocked(session, request, release)
}

// CloseAdmission先永久封口，再等待持有同一接纳锁的真实回调退出。
// 不依赖已安装证明，不产生Stop收据；超时后可继续等待，但不能重新开放。
func (g *Gate) CloseAdmission(ctx context.Context) error {
	if g == nil {
		return ErrAuthorityUnavailable
	}
	g.sealed.Store(true)
	if ctx == nil {
		ctx = context.Background()
	}
	if err := lockContext(ctx, &g.mu); err != nil {
		return err
	}
	defer g.mu.Unlock()
	g.invalidateWaitersLocked()
	g.pending = nil
	return ctx.Err()
}

// Seal 永久关闭 gate；node 负责额外排空真实外部服务生命周期。
func (g *Gate) Seal(ctx context.Context) (meta.ServiceStopReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := g.CloseAdmission(ctx); err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	if err := lockContext(ctx, &g.mu); err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	defer g.mu.Unlock()
	g.invalidateWaitersLocked()
	g.pending = nil
	if err := ctx.Err(); err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	if g.sealedReceipt != nil {
		return g.sealedReceipt.Clone(), nil
	}
	if g.installed == nil || g.active != 0 {
		return meta.ServiceStopReceipt{}, ErrAuthorityUnavailable
	}
	receipt := meta.ServiceStopReceipt{Claim: g.identity.Claim, ClusterUID: g.identity.ClusterUID, Instance: g.identity.Instance, PublicKey: g.identity.PublicKey, ReadIndex: g.installed.read, Nonce: nonce}
	g.sealedReceipt = &receipt
	return receipt.Clone(), nil
}

// expireWaitersLocked 使本地 TTL 已过期的等待票据失效。
func (g *Gate) expireWaitersLocked() {
	if g.installed == nil || g.now().Before(g.installed.expires) {
		return
	}
	g.invalidateWaitersLocked()
}

func (g *Gate) invalidateWaitersLocked() {
	for ticket := range g.waiters {
		ticket.invalidateLocked()
	}
	clear(g.waiters)
}

// ActiveOperations 返回 Gate 同步门禁内当前 callback 数量，供 node 生命周期排空使用。
func (g *Gate) ActiveOperations() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active
}

// InstalledStatus返回证明是否曾安装以及该证明当前是否仍有效。
// DATA target只提供服务端诊断使用，不授予凭据或业务权限。
func (g *Gate) InstalledStatus() (installed, current bool, targets []queue.ServiceTarget) {
	if g == nil {
		return false, false, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	installed = g.installed != nil
	proof := g.validInstalledLocked()
	if proof == nil || g.sealed.Load() {
		return installed, false, nil
	}
	current = true
	if g.identity.Use == meta.AuthorityData && proof.snapshot.DataGrant != nil {
		targets = append([]queue.ServiceTarget(nil), proof.snapshot.DataGrant.Targets...)
	}
	return installed, current, targets
}

func (g *Gate) validInstalledLocked() *installedProof {
	if g.installed == nil {
		return nil
	}
	if age := g.now().Sub(g.installed.expires.Add(-g.limits.TTL)); age < 0 || age >= g.limits.TTL {
		g.invalidateWaitersLocked()
		return nil
	}
	return g.installed
}

// identityClaimMatches不允许部分新身份借旧投影进入管理provider。
func identityClaimMatches(i InstanceIdentity) bool {
	return i.Claim.Validate() == nil && (i.Use == meta.AuthorityManagement || i.Use == meta.AuthorityData) && i.Claim.ClusterUID == i.ClusterUID && i.Claim.MetaGroupUID == i.MetaGroupUID && i.Claim.Instance == i.Instance && i.Claim.PublicKey == i.PublicKey
}

// ExecutionClaim只返回当前证明及凭据同时有效的固定服务来源。
func (g *Gate) ExecutionClaim(s Session) (meta.ServiceClaim, error) {
	if g == nil {
		return meta.ServiceClaim{}, ErrAuthorityUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !identityClaimMatches(g.identity) {
		return meta.ServiceClaim{}, ErrAuthorityUnavailable
	}
	if err := g.checkSessionLocked(s); err != nil {
		return meta.ServiceClaim{}, err
	}
	return g.identity.Claim, nil
}

// DataExecution捕获当前DATA证明中的确定执行来源；调用方仍须在最终接纳点检查操作权限和生命周期。
// 返回值不延长证明TTL，也不能替代Data组持久marker/capability的apply检查。
func (g *Gate) DataExecution(session Session, target queue.ServiceTarget) (queue.ServiceExecution, error) {
	if g == nil {
		return queue.ServiceExecution{}, ErrAuthorityUnavailable
	}
	if target.Validate() != nil {
		return queue.ServiceExecution{}, ErrPermissionDenied
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.dataExecutionLocked(session, target)
}

// DataTargetReady只供服务端发布当前可服务提示，不授予凭据或业务权限。
func (g *Gate) DataTargetReady(target queue.ServiceTarget) bool {
	if g == nil || target.Validate() != nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	installed := g.validInstalledLocked()
	if g.sealed.Load() || installed == nil || g.identity.Use != meta.AuthorityData || installed.snapshot.DataGrant == nil {
		return false
	}
	resource, found := findResource(installed.snapshot.Resources, target.QueueUID)
	if !found || !resource.Found || resource.Tombstone || resource.Mode != queue.ModeActive || resource.LifecycleEpoch != target.LifecycleEpoch || !resourceBindingMatches(resource, target.PartitionUID, target.OwnerGroupUID) {
		return false
	}
	for _, current := range installed.snapshot.DataGrant.Targets {
		if current == target {
			return true
		}
	}
	return false
}

// dataExecutionLocked只在持有Gate锁时调用，避免最终append复检时重入同一把锁。
func (g *Gate) dataExecutionLocked(session Session, target queue.ServiceTarget) (queue.ServiceExecution, error) {
	if err := g.checkSessionLocked(session); err != nil {
		return queue.ServiceExecution{}, err
	}
	if g.identity.Use != meta.AuthorityData {
		return queue.ServiceExecution{}, ErrPermissionDenied
	}
	grant := g.installed.snapshot.DataGrant
	if grant == nil {
		return queue.ServiceExecution{}, ErrAuthorityUnavailable
	}
	resource, found := findResource(g.installed.snapshot.Resources, target.QueueUID)
	if !found || !resource.Found || resource.Tombstone || resource.Mode == queue.ModeCreating || resource.Mode == queue.ModeDeleted || resource.LifecycleEpoch != target.LifecycleEpoch || !resourceBindingMatches(resource, target.PartitionUID, target.OwnerGroupUID) {
		return queue.ServiceExecution{}, ErrPermissionDenied
	}
	allowed := false
	for _, t := range grant.Targets {
		if t == target {
			allowed = true
			break
		}
	}
	if !allowed {
		return queue.ServiceExecution{}, ErrPermissionDenied
	}
	claim := g.identity.Claim
	execution := queue.ServiceExecution{Token: queue.ServiceToken{ClusterUID: string(claim.ClusterUID), MetaGroupUID: string(claim.MetaGroupUID), NodeUID: string(claim.Instance.NodeUID), Epoch: claim.Instance.ServiceEpoch, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey}, ClaimActionID: string(claim.ActionID), ClaimPosition: claim.Position, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: target}
	return execution, nil
}

// AdmitDataExecution把固定DATA来源、当前grant和业务权限的最终复检放在同一锁内。
func (g *Gate) AdmitDataExecution(session Session, admission Admission, expected queue.ServiceExecution, appendCallback func() error) error {
	if g == nil || appendCallback == nil {
		return ErrAuthorityUnavailable
	}
	if expected.Validate() != nil || admission.Scope != ScopeData || admission.QueueUID != expected.Target.QueueUID || admission.PartitionUID != expected.Target.PartitionUID || admission.OwnerGroupUID != expected.Target.OwnerGroupUID || admission.LifecycleEpoch != expected.Target.LifecycleEpoch {
		return ErrPermissionDenied
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	current, err := g.dataExecutionLocked(session, expected.Target)
	if err != nil {
		return err
	}
	if current != expected {
		return ErrAuthorityUnavailable
	}
	if err := CheckAdmission(g.installed.snapshot, session, admission, g.identity); err != nil {
		return err
	}
	g.active++
	defer func() { g.active-- }()
	return appendCallback()
}
