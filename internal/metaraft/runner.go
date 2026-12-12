package metaraft

import (
	"context"
	"errors"
	"fmt"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	raft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"math"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errNotLeader         = errors.New("MetaRaft副本不是已就绪 leader")
	errUnknown           = errors.New("UNKNOWN: 命令可能已提交")
	errClosed            = errors.New("MetaRaft副本已关闭")
	errResourceBlocked   = errors.New("MetaRaft资源门禁暂时拒绝提议")
	ErrBootstrapMismatch = errors.New("MetaRaft启动清单与已提交Genesis不匹配")
	ErrNotLeader         = errNotLeader
	ErrUnknown           = errUnknown
	ErrClosed            = errClosed
	ErrNotAdmitted       = errors.New("提议尚未被接纳")
	ErrResourceBlocked   = errResourceBlocked
)

// Transport 将已经复制校验的 Raft 消息交给有界传输队列。
type Transport interface {
	TrySend(metastore.Identity, [16]byte, uint64, raftpb.Message) bool
}

// Options 配置一个独立的 MetaRaft 副本。
type Options struct {
	DataDir                     string
	Identity                    metastore.Identity
	BootstrapDigest             [32]byte
	InitialCatalog              *meta.InitialCatalog
	Transport                   Transport
	ManualTicks                 bool
	TickInterval                time.Duration
	ElectionTick, HeartbeatTick int
	Limits                      Limits
	Hook                        metastore.Hook
	ManagementAuthority         *auth.ManagementAuthority
}

// Outcome 是已提交提议的确定结果，或提交状态未知的错误。
type Outcome struct {
	Result meta.Result
	Err    error
}

// Proposal 标识被本机 Raft 接纳的提议及其异步结果。
type Proposal struct {
	Origin metalog.Origin
	Done   <-chan Outcome
}
type runnerCommand interface{ isRunnerCommand() }
type proposeCommand struct {
	ctx       context.Context
	cmd       meta.Command
	gate      *acceptanceGate
	reply     chan proposeReply
	security  bool
	session   auth.Session
	admission auth.Admission
}
type acceptanceGate struct {
	mu    sync.Mutex
	state uint8
}
type proposeReply struct {
	proposal Proposal
	err      error
}
type stepCommand struct {
	ctx   context.Context
	msg   raftpb.Message
	reply chan error
}
type peerStepCommand struct {
	ctx           context.Context
	peer          PeerContext
	expectedRun   [16]byte
	expectedEpoch uint64
	msg           raftpb.Message
	reply         chan error
}
type tickCommand struct {
	ctx   context.Context
	reply chan error
}
type campaignCommand struct {
	ctx   context.Context
	reply chan error
}
type linearReadCommand struct {
	ctx       context.Context
	read      ReadRequest
	startedAt time.Duration
	reply     chan readReply
}
type localReadCommand struct {
	ctx   context.Context
	query metastore.Query
	reply chan localReadReply
}
type cancelReadCommand struct{ reply chan readReply }
type outboundFailureCommand struct {
	peer  uint64
	epoch uint64
}
type closeCommand struct{ reply chan error }

func (proposeCommand) isRunnerCommand()         {}
func (stepCommand) isRunnerCommand()            {}
func (peerStepCommand) isRunnerCommand()        {}
func (tickCommand) isRunnerCommand()            {}
func (campaignCommand) isRunnerCommand()        {}
func (linearReadCommand) isRunnerCommand()      {}
func (localReadCommand) isRunnerCommand()       {}
func (cancelReadCommand) isRunnerCommand()      {}
func (outboundFailureCommand) isRunnerCommand() {}
func (closeCommand) isRunnerCommand()           {}

type readReply struct {
	proof ReadProof
	err   error
}
type localReadReply struct {
	read LocalRead
	err  error
}
type pendingProposal struct {
	done  chan Outcome
	bytes uint64
	ctx   context.Context
}
type pendingRead struct {
	requestID            [16]byte
	sequence             uint64
	runID                [16]byte
	session, epoch, term uint64
	startedAt            time.Duration
	ctx                  context.Context
	query                metastore.Query
	readIndex            uint64
	reply                chan readReply
}
type transportItem struct {
	peer  uint64
	epoch uint64
	msg   raftpb.Message
}
type limitedStorage struct{ storage *raft.MemoryStorage }

func (s limitedStorage) InitialState() (raftpb.HardState, raftpb.ConfState, error) {
	return s.storage.InitialState()
}
func (s limitedStorage) Entries(lo, hi, maxSize uint64) ([]raftpb.Entry, error) {
	if hi-lo > 256 {
		hi = lo + 256
	}
	return s.storage.Entries(lo, hi, maxSize)
}
func (s limitedStorage) Term(i uint64) (uint64, error)      { return s.storage.Term(i) }
func (s limitedStorage) LastIndex() (uint64, error)         { return s.storage.LastIndex() }
func (s limitedStorage) FirstIndex() (uint64, error)        { return s.storage.FirstIndex() }
func (s limitedStorage) Snapshot() (raftpb.Snapshot, error) { return s.storage.Snapshot() }

// Runner 是拥有 RawNode 和本机派生状态的单 owner。
type Runner struct {
	options                                 Options
	identity                                metastore.Identity
	directory                               *metastore.Directory
	wal                                     metastore.RaftLogStore
	store                                   *metastore.StateStore
	memory                                  *raft.MemoryStorage
	raw                                     *raft.RawNode
	commands                                chan runnerCommand
	transportQueue                          chan transportItem
	transportDone, tickDone, ownerDone      chan struct{}
	closeOnce                               sync.Once
	ioWG                                    sync.WaitGroup
	closeRequest                            chan struct{}
	stopOwner                               chan struct{}
	closeResult                             chan struct{}
	closeErr                                error
	statusMu                                sync.RWMutex
	status                                  Status
	processStartedAt                        time.Time
	guardFault                              atomic.Pointer[metastore.Fault]
	waiterMu                                sync.Mutex
	proposalWaiters                         map[chan Outcome]struct{}
	readWaiters                             map[chan readReply]struct{}
	runID                                   [16]byte
	epoch, leaderSession, sequence          uint64
	electionTermHighwater, localElections   uint64
	quorumReadIndex, quorumTerm             uint64
	quorumLeaderSession, quorumEpoch        uint64
	quorumRequestStarted                    time.Duration
	wireEpoch                               atomic.Uint64
	observedLeader, observedTerm            uint64
	genesisProposed, genesisReady, closing  bool
	resourceBlocked                         bool
	bootstrapApplied                        int
	pendingProposals                        map[uint64]pendingProposal
	pendingReads                            map[uint64]*pendingRead
	pendingBytes, appliedIndex, appliedTerm uint64
	persistedIndex                          uint64
	recoveryCommit                          uint64
	recoveringPreparedCatalog               bool
	confState                               raftpb.ConfState
	fault                                   *metastore.Fault
	// 调用方取消后，Raft 内部 ReadIndex 仍占槽，直到匹配 ReadState 或切主。
	readReservations map[uint64][48]byte
}

// Open 打开并从完整 WAL 恢复独立 MetaRaft 副本。
func Open(o Options) (*Runner, error) {
	if o.InitialCatalog != nil {
		clone := o.InitialCatalog.Clone()
		o.InitialCatalog = &clone
	}
	if o.DataDir == "" {
		return nil, errors.New("MetaRaft数据目录不能为空")
	}
	if e := o.Identity.Validate(); e != nil {
		return nil, fmt.Errorf("MetaRaft身份无效: %w", e)
	}
	if o.InitialCatalog != nil {
		if e := validateInitialCatalogForIdentity(*o.InitialCatalog, o.Identity, o.BootstrapDigest); e != nil {
			return nil, e
		}
	}
	var limitErr error
	o.Limits, limitErr = normalizeRuntimeLimits(o.Limits)
	if limitErr != nil {
		return nil, limitErr
	}
	if o.ElectionTick == 0 {
		o.ElectionTick = 10
	}
	if o.HeartbeatTick == 0 {
		o.HeartbeatTick = 1
	}
	if o.HeartbeatTick <= 0 || o.ElectionTick <= o.HeartbeatTick {
		return nil, errors.New("MetaRaft选举/心跳 tick 配置无效")
	}
	if o.TickInterval == 0 {
		o.TickInterval = 100 * time.Millisecond
	}
	if o.TickInterval < 0 {
		return nil, errors.New("MetaRaft tick 间隔不能为负数")
	}
	l := o.Limits
	if l.InboxCapacity <= 0 || l.MaxPendingProposals <= 0 || l.MaxPendingReads <= 0 || l.MaxMessageEntries != 256 || l.MaxPendingBytes == 0 || l.MaxUncommittedBytes == 0 || l.MaxMessageBytes == 0 || l.OperationTimeout <= 0 {
		return nil, errors.New("MetaRaft运行时资源上限无效")
	}
	d, e := metastore.OpenDirectory(o.DataDir, o.Identity, l.Store)
	if e != nil {
		return nil, e
	}
	fail := func(e error, w metastore.RaftLogStore, s *metastore.StateStore) (*Runner, error) {
		if s != nil {
			_ = s.Close()
		}
		if w != nil {
			_ = w.Close()
		}
		_ = d.Close()
		return nil, e
	}
	w, rec, e := metastore.OpenWAL(d, o.Hook)
	if e != nil {
		return fail(e, nil, nil)
	}
	if e = validateRecoveredLog(o.Identity, rec); e != nil {
		return fail(&metastore.Fault{Code: metastore.FaultCorrupt, Cause: e}, w, nil)
	}
	if e = validateRecoveredBootstrap(rec, o.BootstrapDigest); e != nil {
		return fail(e, w, nil)
	}
	preparedCatalog, e := validateRecoveredInitialCatalog(rec, o.InitialCatalog, o.Identity, o.BootstrapDigest)
	if e != nil {
		return fail(e, w, nil)
	}
	s, e := metastore.OpenFreshState(d.RunDir()+string(os.PathSeparator)+"state.db", o.Identity, o.Hook)
	if e != nil {
		return fail(e, w, nil)
	}
	m := raft.NewMemoryStorage()
	if len(rec.Entries) > 0 {
		if e = m.Append(rec.Entries); e != nil {
			return fail(e, w, s)
		}
	}
	if !raft.IsEmptyHardState(rec.HardState) {
		if e = m.SetHardState(rec.HardState); e != nil {
			return fail(e, w, s)
		}
	}
	st, e := s.Meta()
	if e != nil {
		return fail(e, w, s)
	}
	lastIndex, e := m.LastIndex()
	if e != nil {
		return fail(e, w, s)
	}
	raw, e := raft.NewRawNode(&raft.Config{ID: o.Identity.ReplicaID, ElectionTick: o.ElectionTick, HeartbeatTick: o.HeartbeatTick, Storage: limitedStorage{m}, Applied: st.AppliedIndex, MaxSizePerMsg: 1 << 20, MaxCommittedSizePerReady: 1 << 20, MaxUncommittedEntriesSize: l.MaxUncommittedBytes, MaxInflightMsgs: 256, CheckQuorum: true, PreVote: true, ReadOnlyOption: raft.ReadOnlySafe, DisableProposalForwarding: true})
	if e != nil {
		return fail(e, w, s)
	}
	if rec.New {
		peers := make([]raft.Peer, 0, len(o.Identity.InitialPeers))
		for _, p := range o.Identity.InitialPeers {
			peers = append(peers, raft.Peer{ID: p.ReplicaID})
		}
		if e = raw.Bootstrap(peers); e != nil {
			return fail(e, w, s)
		}
	}
	r := &Runner{options: o, identity: o.Identity.Clone(), directory: d, wal: w, store: s, memory: m, raw: raw, commands: make(chan runnerCommand, l.InboxCapacity), transportQueue: make(chan transportItem, l.InboxCapacity), transportDone: make(chan struct{}), tickDone: make(chan struct{}), ownerDone: make(chan struct{}), closeRequest: make(chan struct{}), stopOwner: make(chan struct{}), closeResult: make(chan struct{}), runID: d.RunID(), epoch: 1, processStartedAt: time.Now(), electionTermHighwater: rec.HardState.Term, pendingProposals: make(map[uint64]pendingProposal), pendingReads: make(map[uint64]*pendingRead), proposalWaiters: make(map[chan Outcome]struct{}), readWaiters: make(map[chan readReply]struct{}), appliedIndex: st.AppliedIndex, appliedTerm: st.AppliedTerm, persistedIndex: lastIndex, confState: st.ConfState}
	r.wireEpoch.Store(1)
	r.recoveryCommit = rec.HardState.Commit
	r.readReservations = make(map[uint64][48]byte)
	if preparedCatalog {
		// 在任何调用方取得副本前重放，目录缺失或固定身份不符时拒绝打开。
		r.recoveringPreparedCatalog = true
		e = r.drainReady()
		r.recoveringPreparedCatalog = false
		if e == nil && (!r.genesisReady || r.recoveryCommit != 0) {
			e = ErrBootstrapMismatch
		}
		if e == nil {
			e = r.guardCall(metastore.FaultApply, "validate_initial_catalog", func() error { return validatePreparedControlCatalog(s, *o.InitialCatalog) })
		}
		if e != nil {
			r.ioWG.Wait()
			return fail(e, w, s)
		}
	}
	r.updateStatus()
	go r.transportWorker()
	go r.ownerLoop()
	if !o.ManualTicks {
		go r.tickWorker()
	}
	return r, nil
}
func normalizeRuntimeLimits(x Limits) (Limits, error) {
	d := DefaultLimits()
	if x.InboxCapacity == 0 {
		x.InboxCapacity = d.InboxCapacity
	}
	if x.MaxPendingProposals == 0 {
		x.MaxPendingProposals = d.MaxPendingProposals
	}
	if x.MaxPendingReads == 0 {
		x.MaxPendingReads = d.MaxPendingReads
	}
	if x.MaxMessageEntries == 0 {
		x.MaxMessageEntries = d.MaxMessageEntries
	}
	if x.MaxPendingBytes == 0 {
		x.MaxPendingBytes = d.MaxPendingBytes
	}
	if x.MaxUncommittedBytes == 0 {
		x.MaxUncommittedBytes = d.MaxUncommittedBytes
	}
	if x.MaxMessageBytes == 0 {
		x.MaxMessageBytes = d.MaxMessageBytes
	}
	if x.OperationTimeout == 0 {
		x.OperationTimeout = d.OperationTimeout
	}
	var err error
	x.Store, err = x.Store.Normalize()
	if err != nil {
		return Limits{}, err
	}
	if x.InboxCapacity < 0 || x.MaxPendingProposals < 0 || x.MaxPendingReads < 0 || x.MaxMessageEntries < 0 || x.MaxMessageEntries != 256 || x.MaxPendingBytes == 0 || x.MaxUncommittedBytes == 0 || x.MaxMessageBytes == 0 || x.OperationTimeout < 0 {
		return Limits{}, errors.New("MetaRaft运行时资源上限无效")
	}
	return x, nil
}

func (r *Runner) tickWorker() {
	defer close(r.tickDone)
	t := time.NewTicker(r.options.TickInterval)
	defer t.Stop()
	tick := tickCommand{ctx: context.Background(), reply: make(chan error, 1)}
	for {
		select {
		case <-t.C:
			if r.enqueue(tick) != nil {
				continue
			}
			// WAL 重放或持久化暂阻 owner 时，最多保留一个自动 tick，给业务命令留出队列空间。
			select {
			case <-tick.reply:
			case <-r.closeRequest:
				return
			}
		case <-r.closeRequest:
			return
		}
	}
}
func (r *Runner) transportWorker() {
	defer close(r.transportDone)
	for {
		select {
		case item := <-r.transportQueue:
			if item.epoch != r.wireEpoch.Load() || r.guardFault.Load() != nil || r.closingRequested() {
				continue
			}
			if r.options.Transport == nil {
				continue
			}
			_, ok := r.peerIdentity(item.peer)
			if !ok || !r.options.Transport.TrySend(r.identity.Clone(), r.runID, item.epoch, cloneRaftMessage(item.msg)) {
				_ = r.enqueue(outboundFailureCommand{peer: item.peer, epoch: item.epoch})
			}
		case <-r.closeRequest:
			return
		}
	}
}
func (r *Runner) peerIdentity(replica uint64) (metastore.Identity, bool) {
	for _, p := range r.identity.InitialPeers {
		if p.ReplicaID == replica {
			id := r.identity.Clone()
			id.NodeUID = p.NodeUID
			id.ReplicaID = p.ReplicaID
			return id, true
		}
	}
	return metastore.Identity{}, false
}
func (r *Runner) enqueue(c runnerCommand) error {
	select {
	case <-r.ownerDone:
		return errClosed
	case r.commands <- c:
		return nil
	default:
		return errors.New("MetaRaft owner inbox 已满")
	}
}
func contextError(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context 不能为空")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (r *Runner) ownerLoop() {
	defer close(r.ownerDone)
	defer func() {
		close(r.closeRequest)
		<-r.transportDone
		if !r.options.ManualTicks {
			<-r.tickDone
		}
		r.ioWG.Wait()
		err := errors.Join(r.store.Close(), r.wal.Close(), r.directory.Close())
		r.closeErr = err
		close(r.closeResult)
	}()
	cancelPoll := time.NewTicker(10 * time.Millisecond)
	defer cancelPoll.Stop()
	for {
		select {
		case raw := <-r.commands:
			if fault := r.checkActive(); fault != nil {
				switch c := raw.(type) {
				case closeCommand:
					r.closing = true
					r.failPending(errUnknown)
					r.updateStatus()
					c.reply <- nil
					return
				case proposeCommand:
					c.reply <- proposeReply{err: fault}
				case stepCommand, peerStepCommand, tickCommand, campaignCommand:
					commandReply(raw) <- fault
				case linearReadCommand:
					c.reply <- readReply{err: fault}
				case localReadCommand:
					c.reply <- localReadReply{err: fault}
				case cancelReadCommand:
					r.cancelReadByReply(c.reply, context.Canceled)
				}
				continue
			}
			switch c := raw.(type) {
			case proposeCommand:
				r.handlePropose(c)
			case stepCommand:
				if e := contextError(c.ctx); e != nil {
					c.reply <- e
				} else {
					c.reply <- r.handleStep(c.msg)
				}
			case peerStepCommand:
				if e := contextError(c.ctx); e != nil {
					c.reply <- e
				} else {
					c.reply <- r.handlePeerStep(c)
				}
			case tickCommand:
				if e := contextError(c.ctx); e != nil {
					c.reply <- e
				} else {
					r.raw.Tick()
					c.reply <- r.drainReady()
				}
			case campaignCommand:
				if e := contextError(c.ctx); e != nil {
					c.reply <- e
				} else {
					c.reply <- r.raw.Campaign()
					_ = r.drainReady()
				}
			case linearReadCommand:
				r.handleLinearRead(c)
			case localReadCommand:
				r.handleLocalRead(c)
			case cancelReadCommand:
				r.cancelReadByReply(c.reply, context.Canceled)
			case outboundFailureCommand:
				if c.epoch == 0 || c.epoch == r.epoch {
					r.raw.ReportUnreachable(c.peer)
					_ = r.drainReady()
				}
			case closeCommand:
				r.closing = true
				r.epoch++
				r.wireEpoch.Store(r.epoch)
				r.updateStatus()
				r.failPending(errors.Join(errUnknown, errClosed))
				r.updateStatus()
				c.reply <- nil
				return
			}
			if !r.closing {
				r.expireCanceledProposals()
				_ = r.drainReady()
			}
		case <-cancelPoll.C:
			r.expireCanceledProposals()
			r.expireCanceledReads()
		case <-r.stopOwner:
			r.closing = true
			r.epoch++
			r.wireEpoch.Store(r.epoch)
			r.updateStatus()
			r.failPending(errors.Join(errUnknown, errClosed))
			r.updateStatus()
			return
		}
	}
}

func (r *Runner) handlePropose(c proposeCommand) {
	if e := contextError(c.ctx); e != nil {
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errors.Join(ErrNotAdmitted, e)}
		return
	}
	bs := r.raw.BasicStatus()
	if r.closing || r.fault != nil || bs.Lead != r.identity.ReplicaID || !r.genesisApplied() {
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errNotLeader}
		return
	}
	if len(r.pendingProposals) >= r.options.Limits.MaxPendingProposals {
		r.updateStatus()
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errors.Join(ErrNotAdmitted, errResourceBlocked)}
		return
	}
	if r.sequence == math.MaxUint64 {
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errors.New("MetaRaft本机序号耗尽")}
		return
	}
	if c.security {
		if r.options.ManagementAuthority == nil {
			c.gate.mu.Lock()
			c.gate.state = 2
			c.gate.mu.Unlock()
			c.reply <- proposeReply{err: ErrNotAdmitted}
			return
		}
		claim, err := r.options.ManagementAuthority.ExecutionClaim(c.session)
		if err != nil {
			c.gate.mu.Lock()
			c.gate.state = 2
			c.gate.mu.Unlock()
			c.reply <- proposeReply{err: err}
			return
		}
		// provider只绑定一次固定Gate；编码前取来源，追加时仍须通过同一Gate的Admit。
		c.cmd.ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}
	}
	r.sequence++
	origin := metalog.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.runID, Sequence: r.sequence}
	frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID}, Origin: origin, Command: c.cmd}
	data, e := metalog.Encode(frame)
	if e != nil {
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: e}
		return
	}
	n := uint64(len(data))
	if n > r.options.Limits.MaxPendingBytes-r.pendingBytes {
		r.updateStatus()
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errors.Join(ErrNotAdmitted, errResourceBlocked)}
		return
	}
	done := make(chan Outcome, 1)
	last, err := r.memory.LastIndex()
	if err != nil || last == math.MaxUint64 || !r.readyWithinLogLimits([]raftpb.Entry{{Type: raftpb.EntryNormal, Index: last + 1, Data: data}}) {
		r.resourceBlocked = true
		r.updateStatus()
		c.gate.mu.Lock()
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: errors.Join(ErrNotAdmitted, errResourceBlocked, err)}
		return
	}
	c.gate.mu.Lock()
	if c.gate.state != 0 || contextError(c.ctx) != nil {
		c.gate.state = 2
		c.gate.mu.Unlock()
		c.reply <- proposeReply{err: contextError(c.ctx)}
		return
	}
	if c.security {
		admission, ok := metaCommandAdmission(c.cmd)
		if !ok || !sameMetaAdmission(admission, c.admission) {
			c.gate.state = 2
			c.gate.mu.Unlock()
			c.reply <- proposeReply{err: ErrNotAdmitted}
			return
		}
		c.admission = admission
	}
	appendProposal := func() error {
		// 管理Gate可能在callback 开始前等待锁；等待期间重查取消、关闭、故障和 owner 状态。
		if err := contextError(c.ctx); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if r.closingRequested() || r.closing || r.fault != nil || r.guardFault.Load() != nil {
			return ErrNotAdmitted
		}
		status := r.raw.BasicStatus()
		if status.Lead != r.identity.ReplicaID || !r.genesisApplied() {
			return errNotLeader
		}
		if err := contextError(c.ctx); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		if r.closingRequested() || r.guardFault.Load() != nil {
			return ErrNotAdmitted
		}
		return r.raw.Propose(data)
	}
	if c.security {
		if r.options.ManagementAuthority == nil {
			e = ErrNotAdmitted
		} else {
			e = r.options.ManagementAuthority.Admit(c.session, c.admission, appendProposal)
		}
	} else {
		e = appendProposal()
	}
	if e == nil {
		c.gate.state = 1
	} else {
		c.gate.state = 2
	}
	c.gate.mu.Unlock()
	if e != nil {
		c.reply <- proposeReply{err: e}
		return
	}
	r.pendingProposals[origin.Sequence] = pendingProposal{done: done, bytes: n, ctx: c.ctx}
	r.pendingBytes += n
	r.waiterMu.Lock()
	r.proposalWaiters[done] = struct{}{}
	r.waiterMu.Unlock()
	r.updateStatus()
	c.reply <- proposeReply{proposal: Proposal{Origin: origin, Done: done}}
}

func (r *Runner) handleStep(m raftpb.Message) error {
	if r.closing || r.fault != nil {
		return errClosed
	}
	if e := validateMessage(m, r.identity, r.options.Limits); e != nil {
		return e
	}
	if e := r.raw.Step(m); e != nil {
		return e
	}
	return r.drainReady()
}
func validateMessage(m raftpb.Message, id metastore.Identity, l Limits) error {
	// 此传输层不接收异步 storage 消息或 snapshot，先拒绝嵌套字段再计算尺寸。
	if len(m.Responses) != 0 || m.Snapshot != nil {
		return errors.New("MetaRaft拒绝异步响应或快照字段")
	}
	if m.To != id.ReplicaID || m.From == 0 {
		return errors.New("Raft消息接收方或发送方无效")
	}
	known := false
	for _, p := range id.InitialPeers {
		if p.ReplicaID == m.From {
			known = true
			break
		}
	}
	if !known {
		return errors.New("Raft消息发送方不属于固定初始成员")
	}
	if len(m.Entries) > l.MaxMessageEntries || len(m.Context) > 64 || uint64(m.Size()) > l.MaxMessageBytes {
		return errors.New("Raft消息超过硬上限")
	}
	switch m.Type {
	case raftpb.MsgApp, raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp, raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
	case raftpb.MsgSnap:
		return errors.New("MetaRaft 不支持 Snapshot 消息")
	default:
		return errors.New("MetaRaft拒绝该类外部 Raft 消息")
	}
	return nil
}

func (r *Runner) drainReady() error {
	if e := r.checkActive(); e != nil {
		return e
	}
	for r.raw.HasReady() {
		if e := r.checkActive(); e != nil {
			return e
		}
		rd := r.raw.Ready()
		if !raft.IsEmptySnap(rd.Snapshot) {
			return r.stopWithFault(metastore.FaultUnsupported, errors.New("MetaRaft不支持 Snapshot"))
		}
		if len(rd.Entries) > 256 {
			return r.stopWithFault(metastore.FaultResource, errors.New("Ready entries 超过 256 条"))
		}
		if !r.readyWithinLogLimits(rd.Entries) {
			return r.stopWithFault(metastore.FaultResource, errors.New("MetaRaft最终日志达到资源上限"))
		}
		for _, e := range rd.Entries {
			if len(e.Data) > 0 && uint64(len(e.Data)) > r.options.Limits.MaxMessageBytes {
				return r.stopWithFault(metastore.FaultResource, errors.New("entry 超出消息字节上限"))
			}
		}
		if e := validateReadyEntries(r.identity, rd.Entries); e != nil {
			return r.stopWithFault(metastore.FaultCorrupt, e)
		}
		if e := r.guardCall(metastore.FaultIO, "persist_wal", func() error { return r.wal.Persist(rd.HardState, rd.Entries) }); e != nil {
			return r.stopWithFault(metastore.FaultIO, e)
		}
		if len(rd.Entries) > 0 {
			last := rd.Entries[len(rd.Entries)-1].Index
			// 合法高 term 后缀覆盖可以缩短日志，发布实际持久尾部。
			r.persistedIndex = last
		}
		if e := r.memory.Append(rd.Entries); e != nil {
			return r.stopWithFault(metastore.FaultCorrupt, e)
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			if e := r.memory.SetHardState(rd.HardState); e != nil {
				return r.stopWithFault(metastore.FaultCorrupt, e)
			}
		}
		if e := r.checkActive(); e != nil {
			return e
		}
		r.observePersistedHardState(rd.HardState)
		if rd.SoftState != nil {
			bs := r.raw.BasicStatus()
			r.observeLeader(rd.SoftState.Lead, rd.SoftState.RaftState, bs.Term)
		}
		for _, state := range rd.ReadStates {
			r.registerReadState(state)
		}
		for _, m := range rd.Messages {
			if m.Type == raftpb.MsgSnap {
				r.raw.ReportUnreachable(m.To)
				continue
			}
			parts := []raftpb.Message{m}
			if m.Type == raftpb.MsgApp && (len(m.Entries) > r.options.Limits.MaxMessageEntries || uint64(m.Size()) > r.options.Limits.MaxMessageBytes) {
				var splitErr error
				parts, splitErr = splitMetaAppend(m, r.options.Limits.MaxMessageBytes, r.options.Limits.MaxMessageEntries)
				if splitErr != nil {
					r.raw.ReportUnreachable(m.To)
					continue
				}
			}
			valid := true
			for _, part := range parts {
				if len(part.Entries) > r.options.Limits.MaxMessageEntries || len(part.Context) > 64 || uint64(part.Size()) > r.options.Limits.MaxMessageBytes {
					valid = false
					break
				}
			}
			if !valid {
				r.raw.ReportUnreachable(m.To)
				continue
			}
			for _, part := range parts {
				select {
				case r.transportQueue <- transportItem{peer: part.To, epoch: r.epoch, msg: cloneRaftMessage(part)}:
				default:
					r.raw.ReportUnreachable(part.To)
				}
			}
		}
		for _, entry := range rd.CommittedEntries {
			if e := r.applyCommitted(entry); e != nil {
				return r.stopWithFault(metastore.FaultApply, e)
			}
		}
		if e := r.deliverReadyReads(); e != nil {
			return r.stopWithFault(metastore.FaultApply, e)
		}
		if r.options.Hook != nil {
			if e := r.guardCall(metastore.FaultIO, string(metastore.BeforeAdvance), func() error { return r.options.Hook(metastore.BeforeAdvance) }); e != nil {
				return r.stopWithFault(metastore.FaultIO, e)
			}
		}
		if e := r.checkActive(); e != nil {
			return e
		}
		r.raw.Advance(rd)
		r.updateStatus()
		if r.raw.BasicStatus().Lead == r.identity.ReplicaID && !r.genesisApplied() && !r.genesisProposed {
			r.proposeGenesis()
		}
	}
	return nil
}

func (r *Runner) observePersistedHardState(hardState raftpb.HardState) {
	if raft.IsEmptyHardState(hardState) || hardState.Term <= r.electionTermHighwater {
		return
	}
	if hardState.Vote == r.identity.ReplicaID && r.localElections < math.MaxUint64 {
		r.localElections++
	}
	r.electionTermHighwater = hardState.Term
}

func (r *Runner) expireCanceledProposals() {
	for sequence, pending := range r.pendingProposals {
		if pending.ctx != nil && pending.ctx.Err() != nil {
			r.resolveProposal(pending.done, Outcome{Err: errUnknown})
			delete(r.pendingProposals, sequence)
			r.pendingBytes -= pending.bytes
		}
	}
	if len(r.pendingProposals) == 0 {
		r.pendingBytes = 0
	}
	r.updateStatus()
}

func (r *Runner) readyWithinLogLimits(incoming []raftpb.Entry) bool {
	if len(incoming) == 0 {
		return true
	}
	first, err := r.memory.FirstIndex()
	if err != nil {
		return false
	}
	last, err := r.memory.LastIndex()
	if err != nil {
		return false
	}
	cut := incoming[0].Index
	if cut < first || cut > last+1 {
		return false
	}
	limits := r.options.Limits.Store
	if cut-first+uint64(len(incoming)) > uint64(limits.MaxLogEntries) {
		return false
	}
	// 正常追加沿用已同步的 WAL 计量，避免每次提议拷贝并遍历完整日志。
	if usage, ok := r.wal.(interface{ LogUsage() (int, int64) }); ok && first == 1 && cut == last+1 {
		n, used := usage.LogUsage()
		if uint64(n) != last || used < 0 || used > limits.MaxLogBytes {
			return false
		}
		remaining := limits.MaxLogBytes - used
		for _, entry := range incoming {
			remaining -= metastore.LogEntryBytes(entry)
			if remaining < 0 {
				return false
			}
		}
		return true
	}
	var prefix []raftpb.Entry
	if cut > first {
		prefix, err = r.memory.Entries(first, cut, math.MaxUint64)
		if err != nil {
			return false
		}
	}
	// 高 term 覆盖未提交后缀时，只保留截断点之前的预算占用。
	remaining := limits.MaxLogBytes
	for _, entries := range [][]raftpb.Entry{prefix, incoming} {
		for _, entry := range entries {
			remaining -= metastore.LogEntryBytes(entry)
			if remaining < 0 {
				return false
			}
		}
	}
	return true
}

func (r *Runner) proposeGenesis() {
	r.genesisProposed = true
	var catalog *meta.InitialCatalog
	if r.options.InitialCatalog != nil {
		clone := r.options.InitialCatalog.Clone()
		catalog = &clone
	}
	frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID}, InitialPeers: r.identity.PeerIDs(), Command: meta.Command{Kind: meta.CmdGenesis, ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, Genesis: &meta.GenesisInput{FormatVersion: 1, BootstrapDigest: r.options.BootstrapDigest, InitialCatalog: catalog}}}
	b, e := metalog.Encode(frame)
	if e != nil || r.raw.Propose(b) != nil {
		r.genesisProposed = false
	}
}
func (r *Runner) applyCommitted(e raftpb.Entry) error {
	if e.Index != r.appliedIndex+1 || e.Term == 0 || (r.appliedTerm != 0 && e.Term < r.appliedTerm) {
		return errors.New("CommittedEntry 位置或 term 不连续")
	}
	var conf *raftpb.ConfState
	switch e.Type {
	case raftpb.EntryConfChange:
		var cc raftpb.ConfChange
		if err := cc.Unmarshal(e.Data); err != nil {
			return err
		}
		if err := r.validateBootstrapChange(cc); err != nil {
			return err
		}
		conf = r.raw.ApplyConfChange(cc)
	case raftpb.EntryConfChangeV2:
		return errors.New("MetaRaft不支持 ConfChangeV2")
	case raftpb.EntryNormal:
		if len(e.Data) == 0 {
			if err := r.guardCall(metastore.FaultApply, "apply_noop", func() error { return r.store.Advance(e.Index, e.Term, nil) }); err != nil {
				return err
			}
		} else {
			f, err := metalog.Decode(e.Data)
			if err != nil {
				return err
			}
			if f.Scope.ClusterUID != r.identity.ClusterUID || f.Scope.MetaGroupUID != r.identity.MetaGroupUID {
				return errors.New("MetaRaft entry scope 不匹配")
			}
			if f.Command.Kind == meta.CmdGenesis {
				if f.Origin != (metalog.Origin{}) || !equalReplicaIDs(f.InitialPeers, r.identity.PeerIDs()) {
					return errors.New("Genesis 帧与 WAL identity 不匹配")
				}
				if f.Command.Genesis.BootstrapDigest != r.options.BootstrapDigest {
					return ErrBootstrapMismatch
				}
				if r.options.InitialCatalog != nil {
					catalog := f.Command.Genesis.InitialCatalog
					allowPrepared := r.recoveringPreparedCatalog && e.Index <= r.recoveryCommit && catalog == nil
					if !allowPrepared && (catalog == nil || !reflect.DeepEqual(catalog, r.options.InitialCatalog) || validateInitialCatalogForIdentity(*catalog, r.identity, r.options.BootstrapDigest) != nil) {
						return ErrBootstrapMismatch
					}
				}
			} else if f.Origin.ReplicaID == 0 || f.Origin.RunID == ([16]byte{}) || f.Origin.Sequence == 0 {
				return errors.New("提议帧 Origin 无效")
			}
			var result meta.Result
			err = r.guardCall(metastore.FaultApply, "apply_command", func() error {
				var applyErr error
				result, applyErr = r.store.ApplyCommand(e.Index, e.Term, f.Command)
				return applyErr
			})
			if err != nil {
				return err
			}
			if f.Command.Kind == meta.CmdGenesis {
				r.genesisReady = true
			}
			if f.Origin.ReplicaID == r.identity.ReplicaID && f.Origin.RunID == r.runID {
				if p, ok := r.pendingProposals[f.Origin.Sequence]; ok {
					if r.options.Hook != nil {
						if err = r.guardCall(metastore.FaultIO, string(metastore.BeforeCompletion), func() error { return r.options.Hook(metastore.BeforeCompletion) }); err != nil {
							return err
						}
					}
					if cause := contextError(p.ctx); cause != nil {
						r.resolveProposal(p.done, Outcome{Err: errors.Join(errUnknown, cause)})
					} else if r.closingRequested() {
						r.resolveProposal(p.done, Outcome{Err: errors.Join(errUnknown, errClosed)})
					} else {
						r.resolveProposal(p.done, Outcome{Result: result})
					}
					delete(r.pendingProposals, f.Origin.Sequence)
					r.pendingBytes -= p.bytes
				}
			}
		}
	default:
		return errors.New("WAL 含未知 entry 类型")
	}
	if conf != nil {
		if err := r.guardCall(metastore.FaultApply, "apply_conf_change", func() error { return r.store.Advance(e.Index, e.Term, conf) }); err != nil {
			return err
		}
		r.confState = cloneMetaConfState(*conf)
	}
	if r.recoveryCommit != 0 && e.Index == r.recoveryCommit {
		if err := r.guardProgress(metastore.FaultApply, "validate_recovery", r.store.ValidateRecoveryWithProgress); err != nil {
			return err
		}
		r.recoveryCommit = 0
	}
	r.appliedIndex = e.Index
	r.appliedTerm = e.Term
	return nil
}
func (r *Runner) validateBootstrapChange(cc raftpb.ConfChange) error {
	peers := r.identity.PeerIDs()
	if r.genesisReady || r.bootstrapApplied >= len(peers) || cc.Type != raftpb.ConfChangeAddNode || cc.NodeID != peers[r.bootstrapApplied] || len(cc.Context) != 0 {
		return errors.New("MetaRaft ConfChange 与固定 bootstrap 序列不匹配")
	}
	r.bootstrapApplied++
	return nil
}
func equalReplicaIDs(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func (r *Runner) observeLeader(lead uint64, state raft.StateType, term uint64) {
	if lead != r.observedLeader || term != r.observedTerm {
		r.observedLeader, r.observedTerm = lead, term
		r.leaderSession++
		r.failPending(errUnknown)
	}
	_ = state
}
func (r *Runner) failPending(err error) {
	for seq, p := range r.pendingProposals {
		r.resolveProposal(p.done, Outcome{Err: err})
		delete(r.pendingProposals, seq)
	}
	r.pendingBytes = 0
	for seq := range r.pendingReads {
		r.cancelRead(seq, err)
	}
	clear(r.readReservations)
}
func (r *Runner) resolveProposal(done chan Outcome, outcome Outcome) {
	r.waiterMu.Lock()
	defer r.waiterMu.Unlock()
	if _, ok := r.proposalWaiters[done]; !ok {
		return
	}
	delete(r.proposalWaiters, done)
	done <- outcome
	close(done)
}

func (r *Runner) failAllWaiters(err error) {
	r.waiterMu.Lock()
	defer r.waiterMu.Unlock()
	for done := range r.proposalWaiters {
		done <- Outcome{Err: err}
		close(done)
		delete(r.proposalWaiters, done)
	}
	for reply := range r.readWaiters {
		reply <- readReply{err: err}
		delete(r.readWaiters, reply)
	}
}

// guardCall 将可能阻塞的本地 I/O 放在独立调用栈中，由 owner 外的计时器停用服务。
func commandReply(command runnerCommand) chan error {
	switch c := command.(type) {
	case stepCommand:
		return c.reply
	case peerStepCommand:
		return c.reply
	case tickCommand:
		return c.reply
	case campaignCommand:
		return c.reply
	default:
		return nil
	}
}

func (r *Runner) tick(ctx context.Context) error {
	if r == nil {
		return errClosed
	}
	if e := contextError(ctx); e != nil {
		return e
	}
	reply := make(chan error, 1)
	if e := r.enqueue(tickCommand{ctx: ctx, reply: reply}); e != nil {
		return e
	}
	select {
	case e := <-reply:
		return e
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ownerDone:
		return errClosed
	}
}

// Propose 向当前已就绪的 MetaRaft leader 提交命令。
func (r *Runner) Propose(ctx context.Context, c meta.Command) (Proposal, error) {
	if r == nil {
		return Proposal{}, errClosed
	}
	if e := contextError(ctx); e != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, e)
	}
	if !boundedFrameCommand(c, metalog.MaxPayloadBytes) {
		return Proposal{}, errors.New("MetaRaft命令帧超过 8 MiB 上限")
	}
	if e := c.Validate(); e != nil {
		return Proposal{}, e
	}
	gate := &acceptanceGate{}
	reply := make(chan proposeReply, 1)
	if e := r.enqueue(proposeCommand{ctx: ctx, cmd: c.Clone(), gate: gate, reply: reply}); e != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, e)
	}
	select {
	case v := <-reply:
		return v.proposal, v.err
	case <-ctx.Done():
		gate.mu.Lock()
		if gate.state == 0 {
			gate.state = 2
		}
		accepted := gate.state == 1
		gate.mu.Unlock()
		if accepted {
			return Proposal{}, errUnknown
		}
		return Proposal{}, errors.Join(ErrNotAdmitted, ctx.Err())
	case <-r.ownerDone:
		return Proposal{}, errClosed
	}
}

// Step 校验并接纳一个来自初始成员的 Raft 消息。
func (r *Runner) Step(ctx context.Context, m raftpb.Message) error {
	if r == nil {
		return errClosed
	}
	if e := contextError(ctx); e != nil {
		return e
	}
	if e := validateMessage(m, r.identity, r.options.Limits); e != nil {
		return e
	}
	m = cloneRaftMessage(m)
	reply := make(chan error, 1)
	if e := r.enqueue(stepCommand{ctx: ctx, msg: m, reply: reply}); e != nil {
		return e
	}
	select {
	case e := <-reply:
		return e
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ownerDone:
		return errClosed
	}
}

func boundedFrameCommand(command meta.Command, limit int) bool {
	budget := int64(limit - 1024)
	var visit func(reflect.Value) bool
	visit = func(value reflect.Value) bool {
		if !value.IsValid() {
			return true
		}
		if budget < 0 {
			return false
		}
		budget -= 12
		switch value.Kind() {
		case reflect.Interface, reflect.Pointer:
			if value.IsNil() {
				return true
			}
			return visit(value.Elem())
		case reflect.String:
			raw := value.String()
			if int64(len(raw)) > budget {
				return false
			}
			budget -= int64(len(raw))
			for i := 0; i < len(raw); i++ {
				if raw[i] == '"' || raw[i] == '\\' {
					budget--
				} else if raw[i] < 0x20 {
					budget -= 5
				}
				if budget < 0 {
					return false
				}
			}
		case reflect.Slice, reflect.Array:
			if value.Len() > limit/4 {
				return false
			}
			for i := 0; i < value.Len(); i++ {
				if !visit(value.Index(i)) {
					return false
				}
			}
		case reflect.Struct:
			for i := 0; i < value.NumField(); i++ {
				if value.Type().Field(i).PkgPath == "" && !visit(value.Field(i)) {
					return false
				}
			}
		}
		return budget >= 0
	}
	return visit(reflect.ValueOf(command))
}

// Tick 推进一次手动时钟。
func (r *Runner) Tick(ctx context.Context) error { return r.tick(ctx) }

// Campaign 请求当前副本开始选举。
func (r *Runner) Campaign(ctx context.Context) error {
	if r == nil {
		return errClosed
	}
	if e := contextError(ctx); e != nil {
		return e
	}
	reply := make(chan error, 1)
	if e := r.enqueue(campaignCommand{ctx: ctx, reply: reply}); e != nil {
		return e
	}
	select {
	case e := <-reply:
		return e
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ownerDone:
		return errClosed
	}
}

// ReadLinearizable 通过当前 leader 的 quorum ReadIndex 读取状态。
func (r *Runner) ReadLinearizable(ctx context.Context, q ReadRequest) (ReadProof, error) {
	if r == nil {
		return ReadProof{}, errClosed
	}
	if e := contextError(ctx); e != nil {
		return ReadProof{}, e
	}
	reply := make(chan readReply, 1)
	startedAt := time.Since(r.processStartedAt)
	if e := r.enqueue(linearReadCommand{ctx: ctx, read: q, startedAt: startedAt, reply: reply}); e != nil {
		return ReadProof{}, e
	}
	select {
	case v := <-reply:
		return v.proof, v.err
	case <-ctx.Done():
		_ = r.enqueue(cancelReadCommand{reply: reply})
		return ReadProof{}, ctx.Err()
	case <-r.ownerDone:
		return ReadProof{}, errClosed
	}
}

// BootstrapCandidate只读取store已提交的有限握手候选；不排入owner或提供授权证明。
func (r *Runner) BootstrapCandidate(ctx context.Context, uid meta.NodeUID) (metastore.BootstrapCandidate, bool, error) {
	if e := contextError(ctx); e != nil {
		return metastore.BootstrapCandidate{}, false, e
	}
	if r == nil || r.store == nil || !r.Status().Enabled {
		return metastore.BootstrapCandidate{}, false, errClosed
	}
	return r.store.ReadBootstrapCandidate(uid)
}

// ReadLocal读取本机已应用状态，不提供线性一致性证明。
func (r *Runner) ReadLocal(ctx context.Context, q metastore.Query) (LocalRead, error) {
	if r == nil {
		return LocalRead{}, errClosed
	}
	if e := contextError(ctx); e != nil {
		return LocalRead{}, e
	}
	reply := make(chan localReadReply, 1)
	if e := r.enqueue(localReadCommand{ctx: ctx, query: q, reply: reply}); e != nil {
		return LocalRead{}, e
	}
	select {
	case v := <-reply:
		return v.read, v.err
	case <-ctx.Done():
		return LocalRead{}, ctx.Err()
	case <-r.ownerDone:
		return LocalRead{}, errClosed
	}
}

// Close 等待 owner、传输 worker 和本机持久资源真实退出。
func (r *Runner) Close(ctx context.Context) error {
	if r == nil {
		return errors.New("Runner 为空")
	}
	if e := contextError(ctx); e != nil {
		return e
	}
	r.closeOnce.Do(func() {
		close(r.stopOwner)
		r.statusMu.Lock()
		r.status.Enabled = false
		r.status.Ready = false
		r.statusMu.Unlock()
	})
	select {
	case <-r.ownerDone:
		<-r.closeResult
		return r.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
