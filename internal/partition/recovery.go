package partition

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type recoveryResources struct {
	directory             *storage.Directory
	log                   storage.RaftLogStore
	state                 *storage.StateStore
	body                  *storage.BodyStore
	catalog               *storage.BodyCatalog
	node                  *raft.RawNode
	memory                *raft.MemoryStorage
	anchor                walpb.Snapshot
	snapshotRoots         map[[16]byte]storage.BodyProtection
	snapshotRootManifests map[[16]byte]storage.SnapshotManifest
}

// rawFromLog以权威锚点及连续后缀恢复内存；应用进度从已验证的S开始。
func rawFromLog(replicaID uint64, recovered storage.RecoveredLog) (*raft.RawNode, *raft.MemoryStorage, error) {
	return rawFromSnapshotLog(replicaID, recovered, 10, 1)
}

func rawFromSnapshotLog(replicaID uint64, recovered storage.RecoveredLog, electionTick, heartbeatTick int, snapshotData ...[]byte) (*raft.RawNode, *raft.MemoryStorage, error) {
	if _, err := storage.ValidateSnapshotSuffix(recovered.Anchor, recovered.HardState, recovered.Entries); err != nil {
		return nil, nil, err
	}
	memory := raft.NewMemoryStorage()
	if recovered.Anchor.Index != 0 {
		if recovered.Anchor.ConfState == nil {
			return nil, nil, storage.ErrSnapshotFormat
		}
		var data []byte
		if len(snapshotData) != 0 {
			data = append([]byte(nil), snapshotData[0]...)
		}
		if err := memory.ApplySnapshot(raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: recovered.Anchor.Index, Term: recovered.Anchor.Term, ConfState: *recovered.Anchor.ConfState}}); err != nil {
			return nil, nil, err
		}
	}
	if err := memory.Append(recovered.Entries); err != nil {
		return nil, nil, fmt.Errorf("装载WAL entries: %w", err)
	}
	if err := memory.SetHardState(recovered.HardState); err != nil {
		return nil, nil, fmt.Errorf("装载WAL HardState: %w", err)
	}
	node, err := configuredRawNodeApplied(replicaID, memory, electionTick, heartbeatTick, recovered.Anchor.Index)
	if err != nil {
		return nil, nil, err
	}
	return node, memory, nil
}

// recoverResources 从完整WAL重建全新的派生状态；失败时关闭所有已取得的资源。
func recoverResources(dataDir string, id storage.Identity, hook storage.Hook, electionTick, heartbeatTick int) (*recoveryResources, error) {
	directory, err := storage.OpenDirectory(dataDir, id)
	if err != nil {
		return nil, err
	}
	res := &recoveryResources{directory: directory, snapshotRoots: make(map[[16]byte]storage.BodyProtection), snapshotRootManifests: make(map[[16]byte]storage.SnapshotManifest)}
	fail := func(cause error) (*recoveryResources, error) {
		if res.catalog != nil {
			cause = errors.Join(cause, res.catalog.BlockGC())
		}
		return nil, errors.Join(cause, closeRecoveryResources(res))
	}
	var recovered storage.RecoveredLog
	res.log, recovered, err = storage.OpenWAL(directory, hook)
	if err != nil {
		return fail(err)
	}
	res.anchor = recovered.Anchor
	var snapshotData []byte
	if recovered.Anchor.Index != 0 {
		if recovered.Anchor.ConfState == nil {
			return fail(storage.ErrSnapshotFormat)
		}
		key, keyErr := storage.SnapshotLookupKey(directory.Identity().Scope, recovered.Anchor.Index, recovered.Anchor.Term, *recovered.Anchor.ConfState)
		if keyErr != nil {
			return fail(keyErr)
		}
		snapshotData = []byte(key)
	}
	res.node, res.memory, err = rawFromSnapshotLog(id.ReplicaID, recovered, electionTick, heartbeatTick, snapshotData)
	if err != nil {
		return fail(&storage.Fault{Code: storage.FaultCorrupt, Path: directory.WALDir(), Cause: err})
	}
	if recovered.New && id.Join == nil {
		peers := make([]raft.Peer, 0, len(id.InitialPeers))
		for _, peerID := range id.InitialPeers {
			peers = append(peers, raft.Peer{ID: peerID})
		}
		if err = res.node.Bootstrap(peers); err != nil {
			return fail(err)
		}
	}
	repo, err := storage.OpenSnapshotRepository(directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return fail(err)
	}
	statePath, bodyDir := filepath.Join(directory.RunDir(), "state.db"), filepath.Join(directory.RunDir(), "body")
	var stores storage.CatalogStores
	var storesErr error
	if recovered.Anchor.Index != 0 {
		manifest, lookupErr := repo.Lookup(context.Background(), recovered.Anchor.Index, recovered.Anchor.Term, *recovered.Anchor.ConfState)
		if lookupErr != nil {
			return fail(lookupErr)
		}
		if manifest == nil {
			return fail(&storage.Fault{Code: storage.FaultCorrupt, Path: directory.WALDir(), Cause: storage.ErrSnapshotMissing})
		}
		stores, storesErr = repo.Restore(context.Background(), statePath, bodyDir, *manifest, hook)
	} else {
		stores, storesErr = storage.OpenFreshCatalogStores(statePath, bodyDir, directory.Identity(), storage.DefaultBodyCatalogLimits(), hook)
	}
	// error检查之前接管部分资源；失败仍走原关闭顺序与guard保留合同。
	res.state, res.body, res.catalog = stores.State, stores.Body, stores.Catalog
	if storesErr != nil {
		return fail(storesErr)
	}
	if err = replayCommitted(res, id); err != nil {
		return fail(err)
	}
	if err = res.state.RebuildCommittedView(); err != nil {
		return fail(err)
	}
	meta, err := res.state.Meta()
	if err != nil {
		return fail(err)
	}
	if id.Join != nil && meta.GenesisPosition.Index != 0 && meta.GenesisPosition.Index != id.Join.GenesisIndex {
		return fail(&storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("恢复Genesis位置不符合副本加入来源")})
	}
	targetCommit := recovered.HardState.Commit
	if recovered.New {
		hardState, _, stateErr := res.memory.InitialState()
		if stateErr != nil {
			return fail(stateErr)
		}
		targetCommit = hardState.Commit
	}
	if meta.AppliedIndex != targetCommit {
		return fail(&storage.Fault{Code: storage.FaultCorrupt, Path: directory.WALDir(), LastTrustedIndex: meta.AppliedIndex, Cause: fmt.Errorf("应用位置%d未达到commit %d", meta.AppliedIndex, targetCommit)})
	}
	// 确认整个已提交后缀可重放之后，才续办上次中断的退役。
	if recovered.Anchor.Index != 0 {
		if err = repo.ResumeRetirements(context.Background(), recovered.Anchor); err != nil {
			return fail(err)
		}
	}
	if err = rebuildSnapshotRoots(res, repo); err != nil {
		return fail(err)
	}
	if err = res.catalog.CompleteRebuild(); err != nil {
		return fail(err)
	}
	if err = storage.ReleasedWALPrefix(res.log).Reclaim(context.Background(), repo); err != nil {
		return fail(err)
	}
	return res, nil
}

// 重建所有保留manifest的根和完整仓库库存；历史state不参与最新锚点恢复。
func rebuildSnapshotRoots(res *recoveryResources, repo *storage.SnapshotRepository) error {
	bodies, err := repo.InventoryBodies(context.Background())
	if err != nil {
		return err
	}
	inventory := make(map[[16]byte]storage.SnapshotBody, len(bodies))
	for _, body := range bodies {
		if err = res.catalog.RegisterSealed(body); err != nil {
			return err
		}
		inventory[body.SegmentID] = body
	}
	candidates, err := repo.Candidates(context.Background())
	if err != nil {
		return err
	}
	for _, candidate := range candidates {
		manifest, e := storage.DecodeSnapshotManifest(candidate.Manifest)
		if e != nil {
			return e
		}
		if manifest.Scope != res.directory.Identity().Scope {
			return storage.ErrSnapshotConflict
		}
		if _, exists := res.snapshotRoots[manifest.Generation]; exists {
			return storage.ErrSnapshotConflict
		}
		for _, body := range manifest.Bodies {
			actual, ok := inventory[body.SegmentID]
			if !ok || actual != body {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: repo.BodyPath(body.SegmentID), Cause: storage.ErrSnapshotConflict}
			}
		}
		root, e := res.catalog.Protect(storage.BodyRootGeneration, snapshotRootIDs(manifest))
		if e != nil {
			return e
		}
		res.snapshotRoots[manifest.Generation] = root
		res.snapshotRootManifests[manifest.Generation] = manifest
	}
	return nil
}

func configuredRawNodeApplied(replicaID uint64, memory *raft.MemoryStorage, electionTick, heartbeatTick int, applied uint64) (*raft.RawNode, error) {
	if replicaID == 0 || electionTick <= heartbeatTick || heartbeatTick <= 0 {
		return nil, errors.New("RawNode配置非法")
	}
	return raft.NewRawNode(&raft.Config{
		ID: replicaID, ElectionTick: electionTick, HeartbeatTick: heartbeatTick,
		Storage: stableEntriesStorage{Storage: memory}, Applied: applied, MaxSizePerMsg: 1024 * 1024,
		MaxInflightMsgs: 64, MaxUncommittedEntriesSize: 32 * 1024 * 1024,
		CheckQuorum: true, PreVote: true, DisableProposalForwarding: true,
		AsyncStorageWrites: false,
	})
}

// stableEntriesStorage限制Raft从内存日志一次读取的稳定批次；MemoryStorage仍由Runner负责追加与压缩。
type stableEntriesStorage struct{ raft.Storage }

func (s stableEntriesStorage) Entries(lo, hi, maxSize uint64) ([]raftpb.Entry, error) {
	if hi > lo && hi-lo > 256 {
		hi = lo + 256
	}
	return s.Storage.Entries(lo, hi, maxSize)
}

func replayCommitted(res *recoveryResources, identity storage.Identity) error {
	for {
		meta, err := res.state.Meta()
		if err != nil {
			return err
		}
		if meta.AppliedIndex >= res.node.Status().Commit {
			return nil
		}
		ready := res.node.Ready()
		if !raft.IsEmptySnap(ready.Snapshot) {
			return &storage.Fault{Code: storage.FaultUnsupported, Path: res.directory.WALDir(), LastTrustedIndex: meta.AppliedIndex, Cause: errors.New("恢复中遇到MsgSnapshot/快照")}
		}
		for _, message := range ready.Messages {
			if message.Type == raftpb.MsgSnap {
				return &storage.Fault{Code: storage.FaultUnsupported, Path: res.directory.WALDir(), LastTrustedIndex: meta.AppliedIndex, Cause: errors.New("恢复期间产生MsgSnapshot")}
			}
		}
		if err = res.log.Persist(ready.HardState, ready.Entries); err != nil {
			return err
		}
		if err = res.memory.Append(ready.Entries); err != nil {
			return err
		}
		if !raft.IsEmptyHardState(ready.HardState) {
			if err = res.memory.SetHardState(ready.HardState); err != nil {
				return err
			}
		}
		for _, entry := range ready.CommittedEntries {
			if entry.Index > res.node.Status().Commit {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: meta.AppliedIndex, Cause: errors.New("Ready提交位置越过HardState.Commit")}
			}
			if err = applyRecoveredEntry(res, identity, entry); err != nil {
				return err
			}
		}
		res.node.Advance(ready)
	}
}

func applyRecoveredEntry(res *recoveryResources, identity storage.Identity, entry raftpb.Entry) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: fmt.Errorf("已提交条目解析或配置应用panic: %v", cause)}
		}
	}()
	switch entry.Type {
	case raftpb.EntryConfChange:
		var change raftpb.ConfChange
		if err := change.Unmarshal(entry.Data); err != nil {
			return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: err}
		}
		conf := res.node.ApplyConfChange(change)
		if conf == nil {
			return errors.New("ApplyConfChange返回空ConfState")
		}
		return res.state.ApplyConfState(entry, *conf)
	case raftpb.EntryConfChangeV2:
		var change raftpb.ConfChangeV2
		if err := change.Unmarshal(entry.Data); err != nil {
			return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: err}
		}
		current, err := res.state.Meta()
		if err != nil {
			return err
		}
		controlled := len(change.Context) != 0 || current.Membership != (queue.ReplicaMembershipRecord{})
		if controlled {
			if err := res.state.CheckReplicaMembershipConfChange(entry); err != nil {
				return err
			}
		}
		conf := res.node.ApplyConfChange(change)
		if conf == nil {
			return errors.New("ApplyConfChangeV2返回空ConfState")
		}
		if controlled {
			_, err := res.state.ApplyReplicaMembershipConfState(entry, *conf)
			return err
		}
		return res.state.ApplyConfState(entry, *conf)
	case raftpb.EntryNormal:
		if len(entry.Data) == 0 {
			return res.state.ApplyNoop(entry)
		}
		frame, err := logcodec.Decode(entry.Data)
		if err != nil {
			return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: err}
		}
		if frame.Scope != identity.Scope {
			return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("entry作用域与identity不一致")}
		}
		switch frame.Kind {
		case logcodec.KindReplicaMembership:
			_, err := res.state.ApplyReplicaMembership(entry, *frame.Membership)
			return err
		case logcodec.KindGenesis:
			if frame.Genesis == nil || len(frame.Genesis.InitialPeers) != len(identity.InitialPeers) {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("Genesis初始成员不匹配")}
			}
			for i := range identity.InitialPeers {
				if frame.Genesis.InitialPeers[i] != identity.InitialPeers[i] {
					return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("Genesis初始成员不匹配")}
				}
			}
			return res.state.ApplyGenesis(entry, *frame.Genesis)
		case logcodec.KindCommand:
			if frame.Command == nil {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("COMMAND帧缺少命令")}
			}
			source, err := dataExecutionSource(frame)
			if err != nil {
				return err
			}
			_, err = res.state.ApplyCommand(entry, *frame.Command, res.body, source)
			return err
		case logcodec.KindBatch:
			if frame.Batch == nil {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("BATCH帧缺少批次命令")}
			}
			source, err := dataExecutionSource(frame)
			if err != nil {
				return err
			}
			_, err = res.state.ApplyBatchCommand(entry, *frame.Batch, res.body, source)
			return err
		case logcodec.KindClaimBatch:
			if frame.Claim == nil {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("CLAIM_BATCH帧缺少领取命令")}
			}
			source, err := dataExecutionSource(frame)
			if err != nil {
				return err
			}
			_, err = res.state.ApplyClaimBatchCommand(entry, *frame.Claim, res.body, source)
			return err
		case logcodec.KindServiceCapability:
			if frame.ServiceCapability == nil {
				return &storage.Fault{Code: storage.FaultCorrupt}
			}
			_, err := res.state.ApplyServiceCapability(entry, *frame.ServiceCapability)
			return err
		case logcodec.KindServiceFence:
			if frame.ServiceFence == nil {
				return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("SERVICE_FENCE帧缺少marker")}
			}
			_, err := res.state.ApplyServiceFence(entry, *frame.ServiceFence)
			return err
		default:
			return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: errors.New("未知日志帧类型")}
		}
	default:
		return &storage.Fault{Code: storage.FaultCorrupt, Path: res.directory.WALDir(), LastTrustedIndex: entry.Index - 1, Cause: fmt.Errorf("未知Raft entry type %d", entry.Type)}
	}
}

func closeRecoveryResources(res *recoveryResources) error {
	if res == nil {
		return nil
	}
	var errs []error
	if res.state != nil {
		errs = append(errs, res.state.Close())
	}
	if res.body != nil {
		errs = append(errs, res.body.Close())
	}
	if res.log != nil {
		errs = append(errs, res.log.Close())
	}
	// 任一资源关闭未确认时，目录锁继续保护旧运行；不为重新打开释放资格。
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if res.directory != nil {
		errs = append(errs, res.directory.Close())
	}
	return errors.Join(errs...)
}
