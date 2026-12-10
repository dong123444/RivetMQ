package partition

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type ReplicaFacts struct {
	Scope           logcodec.Scope
	ReplicaID       uint64
	RunID           [16]byte
	RuntimeEpoch    uint64
	CommitIndex     uint64
	AppliedIndex    uint64
	PersistedIndex  uint64
	GenesisPosition queue.Position
	AppliedTerm     uint64
	GenesisDigest   [32]byte
	ConfState       raftpb.ConfState
	Enabled         bool
	RebuildComplete bool
}

func (r *Runner) ReplicaFacts(ctx context.Context) (ReplicaFacts, error) {
	if r == nil || ctx == nil {
		return ReplicaFacts{}, ErrNotReady
	}
	reply, err := r.call(ownerRequest{kind: requestReplicaFacts, ctx: ctx})
	if err != nil {
		return ReplicaFacts{}, err
	}
	return cloneReplicaFacts(reply.facts), nil
}

func (r *Runner) captureReplicaFacts() (ReplicaFacts, error) {
	state, err := r.state.ReplicaState()
	if err != nil {
		return ReplicaFacts{}, err
	}
	return r.captureReplicaFactsState(state, false)
}

func (r *Runner) captureReplicaFactsState(state storage.ReplicaState, membership bool) (ReplicaFacts, error) {
	raftStatus := r.node.Status()
	if !r.runtime.enabled.Load() || r.resourceBlocked || r.snapshotRebuildPending || state.Meta.GenesisPosition.Index == 0 || state.Meta.AppliedIndex < state.Meta.GenesisPosition.Index || raftStatus.Commit < state.Meta.AppliedIndex || r.persisted < state.Meta.AppliedIndex {
		return ReplicaFacts{}, ErrNotReady
	}
	stats := r.catalog.Stats()
	if stats.Blocked || stats.Rebuilding {
		return ReplicaFacts{}, ErrNotReady
	}
	if !membership && (!sameMembers(state.Meta.ConfState.Voters, r.identity.InitialPeers) || len(state.Meta.ConfState.Learners) != 0 || len(state.Meta.ConfState.VotersOutgoing) != 0 || len(state.Meta.ConfState.LearnersNext) != 0 || state.Meta.ConfState.AutoLeave) {
		return ReplicaFacts{}, ErrNotReady
	}
	digest, err := genesisSemanticDigest(r.identity.Scope, r.identity.InitialPeers)
	if err != nil {
		return ReplicaFacts{}, err
	}
	return ReplicaFacts{
		Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), RuntimeEpoch: r.runtime.epoch(),
		CommitIndex: raftStatus.Commit, AppliedIndex: state.Meta.AppliedIndex, PersistedIndex: r.persisted,
		GenesisPosition: state.Meta.GenesisPosition, AppliedTerm: state.Meta.AppliedTerm, GenesisDigest: digest,
		ConfState: cloneConfState(state.Meta.ConfState), Enabled: true, RebuildComplete: true,
	}, nil
}

func sameMembers(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	left, right := append([]uint64(nil), a...), append([]uint64(nil), b...)
	sort.Slice(left, func(i, j int) bool { return left[i] < left[j] })
	sort.Slice(right, func(i, j int) bool { return right[i] < right[j] })
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func genesisSemanticDigest(scope logcodec.Scope, peers []uint64) ([32]byte, error) {
	if scope.ClusterUID == "" || scope.QueueUID == "" || scope.OwnerGroupUID == "" || scope.PartitionUID == "" {
		return [32]byte{}, errors.New("Genesis scope不完整")
	}
	canonical := append([]uint64(nil), peers...)
	sort.Slice(canonical, func(i, j int) bool { return canonical[i] < canonical[j] })
	if len(canonical) == 0 {
		return [32]byte{}, errors.New("Genesis初始成员为空")
	}
	for i, id := range canonical {
		if id == 0 || i > 0 && canonical[i-1] == id {
			return [32]byte{}, errors.New("Genesis初始成员为零或重复")
		}
	}
	value := struct {
		Domain string
		Scope  logcodec.Scope
		Peers  []uint64
	}{Domain: "RivetMQ/data-genesis-semantic/v1", Scope: scope, Peers: canonical}
	data, err := json.Marshal(value)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}

func cloneReplicaFacts(f ReplicaFacts) ReplicaFacts {
	f.ConfState = cloneConfState(f.ConfState)
	return f
}

func cloneConfState(input raftpb.ConfState) raftpb.ConfState {
	input.Voters = append([]uint64(nil), input.Voters...)
	input.Learners = append([]uint64(nil), input.Learners...)
	input.VotersOutgoing = append([]uint64(nil), input.VotersOutgoing...)
	input.LearnersNext = append([]uint64(nil), input.LearnersNext...)
	return input
}
