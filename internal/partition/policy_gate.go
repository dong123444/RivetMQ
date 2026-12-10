package partition

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

var ErrMetadataUnavailable = errors.New("METADATA_UNAVAILABLE")

const maxPolicyTTL = 30 * time.Second

// PolicyProof 是已由 Meta owner 验证过的完整普通队列策略投影。
type PolicyProof struct {
	Scope              logcodec.Scope
	DefinitionRevision uint64
	Policy             queue.TaskPolicySnapshot
	MetaIndex          uint64
	RunID              [16]byte
	Term               uint64
	LeaderSession      uint64
}

// PolicyRequest 绑定一次 Meta 策略读取的本地起点和数据 owner 任期。
type PolicyRequest struct {
	gate          *PolicyGate
	sequence      uint64
	nonce         [16]byte
	started       time.Time
	scope         logcodec.Scope
	runID         [16]byte
	term          uint64
	leaderSession uint64
}

func (r PolicyRequest) Scope() logcodec.Scope { return r.scope }
func (r PolicyRequest) RunID() [16]byte       { return r.runID }
func (r PolicyRequest) Term() uint64          { return r.term }
func (r PolicyRequest) LeaderSession() uint64 { return r.leaderSession }
func (r PolicyRequest) Sequence() uint64      { return r.sequence }

type installedPolicy struct {
	proof      PolicyProof
	started    time.Time
	expires    time.Time
	generation uint64
}

// PolicyGate 为普通策略提供独立的30秒内存租约。
type PolicyGate struct {
	mu        sync.Mutex
	scope     logcodec.Scope
	now       func() time.Time
	sequence  atomic.Uint64
	highWater uint64
	installed *installedPolicy
}

func NewPolicyGate(scope logcodec.Scope, now func() time.Time) (*PolicyGate, error) {
	if scope.ClusterUID == "" || scope.QueueUID == "" || scope.PartitionUID == "" || scope.OwnerGroupUID == "" {
		return nil, errors.New("PolicyGate scope 无效")
	}
	if now == nil {
		now = time.Now
	}
	return &PolicyGate{scope: scope, now: now}, nil
}

// Begin 在发起 Meta 查询前捕获单调时钟起点和当前 owner 代数。
func (g *PolicyGate) Begin(status Status) (PolicyRequest, error) {
	if g == nil || !status.Enabled || !status.Ready || !status.Leader || status.RunID == ([16]byte{}) || status.Term == 0 || status.LeaderSession == 0 {
		return PolicyRequest{}, ErrMetadataUnavailable
	}
	sequence := g.sequence.Add(1)
	if sequence == 0 {
		return PolicyRequest{}, ErrMetadataUnavailable
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return PolicyRequest{}, err
	}
	return PolicyRequest{gate: g, sequence: sequence, nonce: nonce, started: g.now(), scope: g.scope, runID: status.RunID, term: status.Term, leaderSession: status.LeaderSession}, nil
}

// Install 仅在真实 owner 串行点安装与本地请求同代的完整策略。
func (g *PolicyGate) Install(request PolicyRequest, proof PolicyProof, actual Status) error {
	if g == nil || request.gate != g || request.sequence == 0 || request.nonce == ([16]byte{}) || request.scope != g.scope || request.started.IsZero() {
		return ErrMetadataUnavailable
	}
	if proof.Scope != g.scope || proof.RunID != request.runID || proof.Term != request.term || proof.LeaderSession != request.leaderSession || proof.DefinitionRevision == 0 || proof.MetaIndex == 0 || proof.Policy.Validate() != nil {
		return ErrMetadataUnavailable
	}
	if !statusMatches(actual, request.runID, request.term, request.leaderSession) || actual.RunID != proof.RunID || actual.Term != proof.Term || actual.LeaderSession != proof.LeaderSession {
		return ErrMetadataUnavailable
	}
	deadline := request.started.Add(maxPolicyTTL)
	if now := g.now(); now.Before(request.started) || !now.Before(deadline) {
		return ErrMetadataUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if request.sequence != g.sequence.Load() {
		return ErrMetadataUnavailable
	}
	now := g.now()
	if now.Before(request.started) || !now.Before(deadline) {
		return ErrMetadataUnavailable
	}
	if request.sequence <= g.highWater {
		return ErrMetadataUnavailable
	}
	generation := request.sequence
	if old := g.installed; old != nil {
		if proof.MetaIndex < old.proof.MetaIndex || proof.DefinitionRevision < old.proof.DefinitionRevision {
			return ErrMetadataUnavailable
		}
		if proof.DefinitionRevision == old.proof.DefinitionRevision && proof.Policy != old.proof.Policy {
			return ErrMetadataUnavailable
		}
		// 逻辑代数只在策略、owner身份变化或租约中断时更换；普通有效续期保留代数，避免误拒绝在途候选。
		if !now.Before(old.started) && now.Before(old.expires) &&
			proof.Scope == old.proof.Scope &&
			proof.DefinitionRevision == old.proof.DefinitionRevision &&
			proof.Policy == old.proof.Policy &&
			proof.RunID == old.proof.RunID &&
			proof.Term == old.proof.Term &&
			proof.LeaderSession == old.proof.LeaderSession {
			generation = old.generation
		}
	}
	g.highWater = request.sequence
	g.installed = &installedPolicy{proof: proof, started: request.started, expires: deadline, generation: generation}
	return nil
}

func statusMatches(status Status, runID [16]byte, term, leaderSession uint64) bool {
	return status.Enabled && status.Ready && status.Leader && status.RunID == runID && status.Term == term && status.LeaderSession == leaderSession
}

func (g *PolicyGate) candidate(status Status) (PolicyProof, uint64, error) {
	if g == nil {
		return PolicyProof{}, 0, ErrMetadataUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	installed := g.installed
	if installed == nil || g.now().Before(installed.started) || !g.now().Before(installed.expires) || !statusMatches(status, installed.proof.RunID, installed.proof.Term, installed.proof.LeaderSession) {
		return PolicyProof{}, 0, ErrMetadataUnavailable
	}
	return installed.proof, installed.generation, nil
}

// admit 在真实 owner append 点原子复核代数和租约，callback 只准同步 RawNode.Propose。
func (g *PolicyGate) admit(generation uint64, status Status, append func() error) error {
	if g == nil || append == nil {
		return ErrMetadataUnavailable
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	installed := g.installed
	if installed == nil || installed.generation != generation || g.now().Before(installed.started) || !g.now().Before(installed.expires) || !statusMatches(status, installed.proof.RunID, installed.proof.Term, installed.proof.LeaderSession) {
		return ErrMetadataUnavailable
	}
	return append()
}

// BeginPolicy 在外部发起 Meta 查询前固定本地请求起点。
func (r *Runner) BeginPolicy() (PolicyRequest, error) {
	if r == nil {
		return PolicyRequest{}, ErrMetadataUnavailable
	}
	return r.policyGate.Begin(r.Status())
}

// PolicyReady仅投影当前实际owner任期内仍有效的发布策略，不延长租约或授予写权限。
// 真实接纳仍需在owner中重新检查策略及代数。
func (r *Runner) PolicyReady() bool {
	if r == nil {
		return false
	}
	_, _, err := r.policyGate.candidate(r.Status())
	return err == nil
}

// InstallPolicy 把经 Meta 验证的策略 proof 排入真实 owner 串行安装。
func (r *Runner) InstallPolicy(ctx context.Context, request PolicyRequest, proof PolicyProof) error {
	if r == nil {
		return ErrMetadataUnavailable
	}
	if ctx == nil {
		return ErrMetadataUnavailable
	}
	_, err := r.call(ownerRequest{kind: requestPolicyInstall, policyRequest: request, policyProof: proof, ctx: ctx})
	return err
}
