package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
)

var errMetaCapabilityUnavailable = errors.New("Meta 格式能力观察不可用")

type metaCapabilitySnapshot struct {
	bootID [16]byte
	runID  [16]byte
	epoch  uint64
	status metaraft.Status
}

type metaCapabilityProbeResult struct {
	response raftplane.MetaCapabilityResponse
	err      error
	fatal    error
}

func metaCapabilityScope(r *Runtime) raftplane.GroupScope {
	return raftplane.GroupScope{Kind: "META", ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID)}
}

func validateMetaCapabilityMembership(peers []metastore.Peer, state raftpb.ConfState, route raftplane.Route, scope raftplane.GroupScope, runID [16]byte, epoch uint64, routes *routeRegistry) bool {
	if len(peers) != 1 && len(peers) != 3 || runID == ([16]byte{}) || epoch == 0 || routes == nil {
		return false
	}
	if len(state.Learners) != 0 || len(state.VotersOutgoing) != 0 || len(state.LearnersNext) != 0 || state.AutoLeave || len(state.Voters) != len(peers) {
		return false
	}
	expected := make(map[uint64]string, len(peers))
	ids := make([]uint64, len(peers))
	nodes := make(map[string]struct{}, len(peers))
	for i, peer := range peers {
		if peer.NodeUID == "" || peer.ReplicaID == 0 {
			return false
		}
		if _, ok := expected[peer.ReplicaID]; ok {
			return false
		}
		if _, ok := nodes[string(peer.NodeUID)]; ok {
			return false
		}
		expected[peer.ReplicaID] = string(peer.NodeUID)
		nodes[string(peer.NodeUID)] = struct{}{}
		ids[i] = peer.ReplicaID
	}
	if !sameReplicaIDs(state.Voters, ids) || route.Scope != scope || len(route.Bindings) != len(expected) {
		return false
	}
	for id, nodeUID := range expected {
		if route.Bindings[id] != nodeUID {
			return false
		}
	}
	return routes.current(scope, runID, epoch)
}

// metaCapabilitySnapshotLocked 不等待 Raft owner，只接受与本机固定 voter 清单一致的已应用状态。
func (r *Runtime) metaCapabilitySnapshot() (metaCapabilitySnapshot, error) {
	if r == nil || r.closing.Load() {
		return metaCapabilitySnapshot{}, metaraft.ErrClosed
	}
	if len(r.options.MetaPeers) != 1 && len(r.options.MetaPeers) != 3 {
		return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
	}
	if r.options.ClusterUID == "" || r.options.MetaGroupUID == "" || r.options.NodeUID == "" || r.bootID == ([16]byte{}) {
		return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
	}
	peers := slices.Clone(r.options.MetaPeers)
	// 以副本 ID 建立唯一且可复核的固定配对。
	for i := range peers {
		if peers[i].NodeUID == "" || peers[i].ReplicaID == 0 {
			return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
		}
		for j := 0; j < i; j++ {
			if peers[j].NodeUID == peers[i].NodeUID || peers[j].ReplicaID == peers[i].ReplicaID {
				return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
			}
		}
	}
	localReplicaID := r.options.MetaIdentity().ReplicaID
	if localReplicaID == 0 {
		return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
	}
	foundLocal := false
	for _, peer := range peers {
		if peer.NodeUID == r.options.NodeUID && peer.ReplicaID == localReplicaID {
			foundLocal = true
		}
	}
	if !foundLocal {
		return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
	}
	metaRunner := r.meta.Load()
	if metaRunner == nil {
		return metaCapabilitySnapshot{}, metaraft.ErrClosed
	}
	state := metaRunner.Status()
	scope := metaCapabilityScope(r)
	route, routeFound := r.routes.resolve(scope)
	if !state.Enabled || !state.Ready || state.Fault != nil ||
		!routeFound || !validateMetaCapabilityMembership(peers, state.ConfState, route, scope, state.RunID, state.Epoch, r.routes) {
		return metaCapabilitySnapshot{}, errMetaCapabilityUnavailable
	}
	return metaCapabilitySnapshot{bootID: r.bootID, runID: state.RunID, epoch: state.Epoch, status: state}, nil
}

func sameMetaCapabilitySnapshot(a, b metaCapabilitySnapshot) bool {
	return a.bootID == b.bootID && a.runID == b.runID && a.epoch == b.epoch &&
		a.status.Ready && b.status.Ready && a.status.Enabled && b.status.Enabled &&
		a.status.Fault == nil && b.status.Fault == nil &&
		sameReplicaIDs(a.status.ConfState.Voters, b.status.ConfState.Voters)
}

// classifyMetaCapabilityProbeError 判断远端单项失败能否安全表示为 UNKNOWN。
func classifyMetaCapabilityProbeError(parentCtx context.Context, probeErr error) (apiv1.MetaFormatProbeReason, bool) {
	if parentCtx == nil || parentCtx.Err() != nil || probeErr == nil {
		return apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, false
	}
	switch {
	case errors.Is(probeErr, raftplane.ErrMetaCapabilityEndpointUnavailable):
		return apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE, true
	case errors.Is(probeErr, raftplane.ErrMetaCapabilityInvalidResponse):
		return apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_INVALID_RESPONSE, true
	case errors.Is(probeErr, context.DeadlineExceeded):
		return apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_TIMEOUT, true
	default:
		return apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_UNREACHABLE, true
	}
}

// HandleMetaCapability 实现 raftplane 的可选节点能力查询 handler。
func (r *Runtime) HandleMetaCapability(ctx context.Context, authenticatedNode string, request raftplane.MetaCapabilityRequest) (raftplane.MetaCapabilityResponse, error) {
	if ctx == nil || authenticatedNode == "" || ctx.Err() != nil || r == nil {
		return raftplane.MetaCapabilityResponse{}, errMetaCapabilityUnavailable
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.MetaCapabilityResponse{}, err
	}
	defer done()
	opCtx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if request.ProtocolVersion != 1 || request.FromBootID == ([16]byte{}) || request.FromRunID == ([16]byte{}) || request.FromEpoch == 0 || request.Nonce == ([16]byte{}) ||
		request.ClusterUID != string(r.options.ClusterUID) || request.MetaGroupUID != string(r.options.MetaGroupUID) ||
		request.FromNodeUID != authenticatedNode || request.ToNodeUID != string(r.options.NodeUID) || request.ToReplicaID != r.options.MetaIdentity().ReplicaID {
		return raftplane.MetaCapabilityResponse{}, errMetaCapabilityUnavailable
	}
	var fromPeerFound bool
	for _, peer := range r.options.MetaPeers {
		if string(peer.NodeUID) == authenticatedNode && peer.ReplicaID == request.FromReplicaID {
			fromPeerFound = true
			break
		}
	}
	if !fromPeerFound {
		return raftplane.MetaCapabilityResponse{}, errMetaCapabilityUnavailable
	}
	snapshot, err := r.metaCapabilitySnapshot()
	if err != nil || opCtx.Err() != nil {
		return raftplane.MetaCapabilityResponse{}, errMetaCapabilityUnavailable
	}
	versions := metalog.SupportedMetaFrameDecodeVersions()
	final, err := r.metaCapabilitySnapshot()
	if err != nil || !sameMetaCapabilitySnapshot(snapshot, final) || opCtx.Err() != nil {
		return raftplane.MetaCapabilityResponse{}, errMetaCapabilityUnavailable
	}
	return raftplane.MetaCapabilityResponse{
		ProtocolVersion:            1,
		ClusterUID:                 string(r.options.ClusterUID),
		MetaGroupUID:               string(r.options.MetaGroupUID),
		NodeUID:                    string(r.options.NodeUID),
		ReplicaID:                  r.options.MetaIdentity().ReplicaID,
		BootID:                     snapshot.bootID,
		RunID:                      snapshot.runID,
		Epoch:                      snapshot.epoch,
		Nonce:                      request.Nonce,
		DecodableMetaFrameVersions: versions,
	}, nil
}

// observeMetaFormatSupport 收集本机和固定 Meta voter 的瞬时格式能力观察。
func (r *Runtime) observeMetaFormatSupport(ctx context.Context) (*apiv1.GetMetaFormatSupportResponse, error) {
	if ctx == nil {
		return nil, errors.New("Meta 格式能力观察 context 不能为空")
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	opCtx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if r.metaCapabilitySlots == nil {
		return nil, errMetaCapabilityUnavailable
	}
	select {
	case r.metaCapabilitySlots <- struct{}{}:
		defer func() { <-r.metaCapabilitySlots }()
	case <-opCtx.Done():
		return nil, opCtx.Err()
	default:
		return nil, auth.ErrResourceLimit
	}
	if err := opCtx.Err(); err != nil {
		return nil, err
	}
	initial, err := r.metaCapabilitySnapshot()
	if err != nil {
		return nil, err
	}
	observedAt := time.Now().UTC()
	if r.client == nil {
		return nil, errMetaCapabilityUnavailable
	}
	peers := slices.Clone(r.options.MetaPeers)
	slices.SortFunc(peers, func(a, b metastore.Peer) int {
		if a.ReplicaID < b.ReplicaID {
			return -1
		}
		if a.ReplicaID > b.ReplicaID {
			return 1
		}
		return 0
	})
	localReplicaID := r.options.MetaIdentity().ReplicaID
	localVersions := metalog.SupportedMetaFrameDecodeVersions()
	if !validCapabilityVersions(localVersions) {
		return nil, errMetaCapabilityUnavailable
	}
	results := make([]*apiv1.MetaVoterFormatSupport, len(peers))
	for i, peer := range peers {
		if peer.NodeUID == r.options.NodeUID && peer.ReplicaID == localReplicaID {
			results[i] = reportedMetaCapabilityVoter(string(peer.NodeUID), peer.ReplicaID, localVersions)
		}
	}

	type probeWork struct {
		index int
		peer  metastore.Peer
	}
	work := make([]probeWork, 0, len(peers)-1)
	for i, peer := range peers {
		if peer.ReplicaID != localReplicaID || peer.NodeUID != r.options.NodeUID {
			work = append(work, probeWork{index: i, peer: peer})
		}
	}
	probeResults := make([]metaCapabilityProbeResult, len(work))
	var workers sync.WaitGroup
	for i := range work {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			peer := work[index].peer
			var nonce [16]byte
			if _, randomErr := rand.Read(nonce[:]); randomErr != nil || nonce == ([16]byte{}) {
				if randomErr == nil {
					randomErr = errors.New("生成 Meta 能力探测 nonce 得到零值")
				}
				probeResults[index].fatal = randomErr
				return
			}
			request := raftplane.MetaCapabilityRequest{ProtocolVersion: 1, ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID),
				FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(peer.NodeUID), FromReplicaID: localReplicaID, ToReplicaID: peer.ReplicaID,
				FromBootID: initial.bootID, FromRunID: initial.runID, FromEpoch: initial.epoch, Nonce: nonce}
			probeResults[index].response, probeResults[index].err = r.client.ProbeMetaCapability(opCtx, request)
		}(i)
	}
	workers.Wait()
	if err := opCtx.Err(); err != nil {
		return nil, err
	}
	for _, result := range probeResults {
		if result.fatal != nil {
			return nil, result.fatal
		}
	}
	partial := false
	for i, result := range probeResults {
		item := work[i]
		if result.err != nil {
			reason, unknown := classifyMetaCapabilityProbeError(opCtx, result.err)
			if !unknown {
				return nil, result.err
			}
			partial = true
			results[item.index] = unknownMetaCapabilityVoter(string(item.peer.NodeUID), item.peer.ReplicaID, reason)
			continue
		}
		response := result.response
		if response.ClusterUID != string(r.options.ClusterUID) || response.MetaGroupUID != string(r.options.MetaGroupUID) ||
			response.NodeUID != string(item.peer.NodeUID) || response.ReplicaID != item.peer.ReplicaID ||
			response.Nonce == ([16]byte{}) || !validCapabilityVersions(response.DecodableMetaFrameVersions) {
			return nil, errMetaCapabilityUnavailable
		}
		results[item.index] = reportedMetaCapabilityVoter(string(item.peer.NodeUID), item.peer.ReplicaID, response.DecodableMetaFrameVersions)
	}
	if opCtx.Err() != nil {
		return nil, opCtx.Err()
	}
	final, err := r.metaCapabilitySnapshot()
	if err != nil || !sameMetaCapabilitySnapshot(initial, final) {
		return nil, errMetaCapabilityUnavailable
	}
	response := &apiv1.GetMetaFormatSupportResponse{
		ClusterUid: string(r.options.ClusterUID), MetaGroupUid: string(r.options.MetaGroupUID),
		Observation: &apiv1.Observation{MetaGroupUid: string(r.options.MetaGroupUID), SourceNodeUid: string(r.options.NodeUID),
			ObservedTerm: final.status.Term, CommitIndex: final.status.CommitIndex, AppliedIndex: final.status.AppliedIndex,
			Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		ObservedAt: observedAt.Format(time.RFC3339Nano), Voters: results, Partial: partial,
	}
	if err := apicontract.ValidateGetMetaFormatSupportResponse(response, string(r.options.ClusterUID)); err != nil {
		return nil, fmt.Errorf("Meta 格式能力响应合同无效: %w", err)
	}
	return response, nil
}

func reportedMetaCapabilityVoter(nodeUID string, replicaID uint64, versions []uint16) *apiv1.MetaVoterFormatSupport {
	converted := make([]uint32, len(versions))
	for i, version := range versions {
		converted[i] = uint32(version)
	}
	return &apiv1.MetaVoterFormatSupport{NodeUid: string(nodeUID), ReplicaId: replicaID,
		State:                      apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED,
		Reason:                     apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE,
		DecodableMetaFrameVersions: converted}
}

func unknownMetaCapabilityVoter(nodeUID string, replicaID uint64, reason apiv1.MetaFormatProbeReason) *apiv1.MetaVoterFormatSupport {
	return &apiv1.MetaVoterFormatSupport{NodeUid: string(nodeUID), ReplicaId: replicaID,
		State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN, Reason: reason}
}

func validCapabilityVersions(versions []uint16) bool {
	if len(versions) == 0 || len(versions) > 32 || versions[0] != 1 {
		return false
	}
	for i, version := range versions {
		if version == 0 || i > 0 && versions[i-1] >= version {
			return false
		}
	}
	return true
}

var _ raftplane.MetaCapabilityHandler = (*Runtime)(nil)
