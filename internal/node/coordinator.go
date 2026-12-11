package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

const maxManagedGroups = 1024

func internalActionID(operation string, fields ...string) meta.ActionID {
	data, _ := json.Marshal(struct {
		Domain, Operation string
		Fields            []string
	}{"rivetmq.node.coordinator-action/v1", operation, fields})
	digest := sha256.Sum256(data)
	return meta.ActionID("sys-" + hex.EncodeToString(digest[:]))
}

func validatePlacementFaultDomains(placements []meta.ReplicaPlacement, nodes []meta.NodeRecord, peers []raftplane.Peer, developmentSingleHost bool) error {
	states := make(map[meta.NodeUID]meta.NodeState, len(nodes))
	for _, node := range nodes {
		if err := node.Validate(); err != nil {
			return err
		}
		if _, exists := states[node.UID]; exists {
			return errors.New("placement中NodeUID重复")
		}
		states[node.UID] = node.State
	}
	domains := make(map[string]struct{}, len(placements))
	seenNodes := make(map[meta.NodeUID]struct{}, len(placements))
	for _, placement := range placements {
		if states[placement.NodeUID] != meta.NodeActive {
			return errors.New("placement节点不是ACTIVE")
		}
		if _, exists := seenNodes[placement.NodeUID]; exists {
			return errors.New("placement节点重复")
		}
		seenNodes[placement.NodeUID] = struct{}{}
		var domain string
		for _, peer := range peers {
			if peer.NodeUID == string(placement.NodeUID) {
				domain = peer.FaultDomain
				break
			}
		}
		if domain == "" {
			if len(placements) == 1 {
				continue
			}
			return errors.New("placement节点缺少固定FaultDomain")
		}
		if _, exists := domains[domain]; exists && !developmentSingleHost {
			return errors.New("RF3 placement未跨FaultDomain")
		}
		domains[domain] = struct{}{}
	}
	return nil
}

func (r *Runtime) coordinator() {
	var initDone chan struct{}
	var initCancel context.CancelFunc
	defer func() {
		if initCancel != nil {
			initCancel()
		}
		if initDone != nil {
			<-initDone
		}
		close(r.coordDone)
	}()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			if initDone != nil {
				select {
				case <-initDone:
					initDone = nil
					initCancel()
					initCancel = nil
				default:
				}
			}
			status := r.MetaStatus()
			if initCancel != nil && (!status.Enabled || !status.Leader) {
				initCancel()
			}
			ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
			if status.Enabled {
				_ = r.reconcileLocalAssignments(ctx)
				if status.Ready {
					_ = r.refreshGates(ctx)
				}
				if status.Leader {
					if initDone == nil {
						// 初始化独立占用有界预算，慢节点不阻塞门禁刷新；同机只运行一轮。
						initCtx, cancelInit := context.WithTimeout(r.ctx, 5*time.Second)
						initCancel = cancelInit
						initDone = make(chan struct{})
						go func(done chan struct{}, workerCtx context.Context) {
							defer close(done)
							_ = r.ensureInitialNodes(workerCtx)
						}(initDone, initCtx)
					}
					if status.Ready {
						_ = r.reconcileKnownCreatingQueues(ctx)
					}
				}
			} else if localMetaReplica(r.options) == 0 && !r.serviceDataPausedForTest.Load() && !r.externalSealed.Load() && r.serviceClaim.Load() != nil {
				if r.reconcileDataAssignments(ctx) == nil {
					_ = r.refreshGates(ctx)
				}
			}
			cancel()
		}
	}
}

func (r *Runtime) reconcileQueue(ctx context.Context, uid queue.QueueUID) error {
	if r == nil {
		return errors.New("Runtime为空")
	}
	metaRunner := r.meta.Load()
	if r.closing.Load() || uid == "" || metaRunner == nil {
		return errors.New("ReconcileQueue参数无效或Runtime已关闭")
	}
	status := metaRunner.Status()
	if !status.Enabled || !status.Leader || !status.Ready {
		return metaraft.ErrNotLeader
	}
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid}, randomNonce())
	if err != nil {
		return err
	}
	if !proof.Value.Found || proof.Value.Topology == nil {
		return errors.New("Queue topology不存在")
	}
	return r.reconcileTopology(ctx, *proof.Value.Topology, true)
}

func randomNonce() (nonce [16]byte) { _, _ = rand.Read(nonce[:]); return }

func (r *Runtime) reconcileTopology(ctx context.Context, topology metastore.QueueTopology, mayMutate bool) error {
	if err := validateTopologyMembers(topology); err != nil {
		return err
	}
	for _, part := range topology.Partitions {
		if hasPlacement(part.Replicas, r.options.NodeUID) {
			if _, err := r.openLocalPartition(ctx, topology, part); err != nil {
				return err
			}
		}
	}
	if topology.Definition.Mode == queue.ModeCreating && mayMutate {
		return r.finishQueueCreation(ctx, topology)
	}
	return nil
}

func validateTopologyMembers(topology metastore.QueueTopology) error {
	q := topology.Definition
	if q.Validate() != nil || len(topology.Partitions) != len(q.Partitions) || len(topology.Nodes) == 0 || len(topology.Nodes) > 64 {
		return errors.New("完整Queue topology不完整或无效")
	}
	if topology.Creation != nil && topology.Creation.Validate() != nil {
		return errors.New("Queue topology CreationRecord无效")
	}
	nodes := make(map[meta.NodeUID]struct{}, len(topology.Nodes))
	for _, node := range topology.Nodes {
		if node.Validate() != nil {
			return errors.New("Queue topology包含无效NodeRecord")
		}
		if _, exists := nodes[node.UID]; exists {
			return errors.New("Queue topology NodeUID重复")
		}
		nodes[node.UID] = struct{}{}
	}
	for index, part := range topology.Partitions {
		if part.ValidateFor(q) != nil || part.UID != q.Partitions[index] {
			return errors.New("Queue topology Partition集合错配")
		}
		for _, placement := range part.Replicas {
			if _, ok := nodes[placement.NodeUID]; !ok {
				return errors.New("Queue placement引用缺失Node")
			}
		}
	}
	if topology.Creation == nil {
		if len(topology.Receipts) != 0 || len(topology.Cutovers) != 0 {
			return errors.New("没有CreationRecord却出现readiness receipt")
		}
		return nil
	}
	targets := make(map[string]meta.ReplicaPlacement)
	epochs := make(map[queue.PartitionUID]uint64, len(topology.Partitions))
	cuts := make(map[queue.PartitionUID]metastore.ReplicaCutoverView, len(topology.Cutovers))
	for _, cut := range topology.Cutovers {
		id := cut.Intent.PartitionUID
		if _, duplicate := cuts[id]; duplicate {
			return errors.New("分区有重复切换证明")
		}
		cuts[id] = cut
	}
	byPart := make(map[queue.PartitionUID][]meta.ReplicaReadiness, len(cuts))
	for _, receipt := range topology.Receipts {
		if _, changed := cuts[receipt.Scope.PartitionUID]; changed {
			byPart[receipt.Scope.PartitionUID] = append(byPart[receipt.Scope.PartitionUID], receipt)
		}
	}
	for _, part := range topology.Partitions {
		replicas, epoch := part.Replicas, part.PlacementEpoch
		if cut, changed := cuts[part.UID]; changed {
			origin, err := meta.DataGenesisFromReadiness(partitionScope(string(cut.Intent.ClusterUID), part), topology.Creation.AttemptID, byPart[part.UID])
			if err != nil || cut.Validate(part, origin) != nil {
				return errors.New("正式放置缺少原创建回执及实际切换证明")
			}
			replicas, epoch = origin.Replicas, origin.PlacementEpoch
			delete(cuts, part.UID)
		}
		epochs[part.UID] = epoch
		for _, placement := range replicas {
			targets[string(part.UID)+"\x00"+fmt.Sprint(placement.ReplicaID)] = placement
		}
	}
	if len(cuts) != 0 {
		return errors.New("切换证明不属于当前队列")
	}
	if uint32(len(targets)) != topology.Creation.TargetCount {
		return errors.New("CreationRecord target count与完整placement不匹配")
	}
	seen := make(map[string]struct{}, len(topology.Receipts))
	for _, receipt := range topology.Receipts {
		key := string(receipt.Scope.PartitionUID) + "\x00" + fmt.Sprint(receipt.ReplicaID)
		placement, ok := targets[key]
		if !ok || receipt.Validate() != nil || receipt.AttemptID != topology.Creation.AttemptID || receipt.Scope.QueueUID != topology.Definition.UID || receipt.NodeUID != placement.NodeUID {
			return errors.New("Queue topology包含不属于当前创建尝试的readiness receipt")
		}
		partIndex := slices.IndexFunc(topology.Partitions, func(part meta.PartitionDefinition) bool { return part.UID == receipt.Scope.PartitionUID })
		if partIndex < 0 || receipt.Scope.ClusterUID == "" || receipt.Scope.OwnerGroupUID != topology.Partitions[partIndex].OwnerGroupUID || receipt.PlacementEpoch != epochs[receipt.Scope.PartitionUID] {
			return errors.New("Queue topology readiness receipt scope与placement不匹配")
		}
		if _, exists := seen[key]; exists {
			return errors.New("Queue topology readiness receipt重复")
		}
		seen[key] = struct{}{}
	}
	return nil
}

func hasPlacement(placements []meta.ReplicaPlacement, node meta.NodeUID) bool {
	for _, p := range placements {
		if p.NodeUID == node {
			return true
		}
	}
	return false
}

func (r *Runtime) openLocalPartition(ctx context.Context, topology metastore.QueueTopology, part meta.PartitionDefinition) (*managedGroup, error) {
	done, operationErr := r.beginOperation(ctx)
	if operationErr != nil {
		return nil, operationErr
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	plan, err := buildPartitionPlan(string(r.options.ClusterUID), string(r.options.NodeUID), topology.Definition, part, topology.Nodes)
	if err != nil {
		return nil, err
	}
	r.groupsMu.RLock()
	existing, count := r.groups[plan.scope], len(r.groups)
	r.groupsMu.RUnlock()
	if existing != nil {
		return existing, nil
	}
	if count >= maxManagedGroups {
		return nil, errors.New("本机managed group达到1024上限")
	}
	select {
	case r.openSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, errors.New("Runtime正在关闭")
	}
	defer func() { <-r.openSlots }()
	if r.closing.Load() || ctx.Err() != nil {
		return nil, errors.New("Runtime正在关闭或调用已取消")
	}
	authGate := r.dataGate.Load()
	if authGate == nil {
		return nil, auth.ErrAuthorityUnavailable
	}
	placementDigest, err := meta.ServiceTargetPlacementDigest(part)
	if err != nil {
		return nil, err
	}
	dataTarget := queue.ServiceTarget{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), QueueUID: topology.Definition.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: topology.Definition.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: placementDigest}
	if err := dataTarget.Validate(); err != nil {
		return nil, err
	}
	gate := newCreationGate(plan.scope, r.options.MetaGroupUID, r.options.NodeUID, plan.identity.ReplicaID, r.bootID, time.Now)
	var routing *replicaMembershipRouting
	var resume partition.ReplicaJoinGate
	var creation partition.CreationGate = gate
	if part.PlacementEpoch > 1 {
		plan, routing, resume, err = r.resumePartitionPlan(ctx, part, plan)
		if err != nil {
			return nil, err
		}
		if resume != nil {
			creation = nil
		}
	}
	directory := partitionDirectoryForIdentity(r.options.DataDir, plan.scope, plan.identity)
	unlock, err := r.lockReplicaOpen(directory)
	if err != nil {
		return nil, err
	}
	defer unlock()
	runner, err := openPartition(partition.Options{DataDir: directory, Identity: plan.identity, Transport: r.transport.Data(), SnapshotTransport: r.transport.Snapshots(), PeerBindings: plan.bindings, CreationGate: creation, JoinGate: resume, AuthGate: authGate, PlacementEpoch: part.PlacementEpoch, DataTarget: dataTarget, ClaimBudget: r.claimBudget, AdmissionLimits: r.admissionLimits, PublishBudget: r.publishBudget, SnapshotBudget: r.snapshotBudget, EventSink: r.publicPartitionEventSink(), OperationObserver: r.publicOperationObserver(), ElectionTick: r.options.RaftElectionTick})
	if err != nil {
		gate.stop()
		return nil, err
	}
	if r.closing.Load() || ctx.Err() != nil || r.ctx.Err() != nil {
		gate.stop()
		closeErr := runner.Close(context.Background())
		if closeErr != nil {
			r.operationMu.Lock()
			r.operationErr = errors.Join(r.operationErr, closeErr)
			r.orphanRunners = append(r.orphanRunners, runner)
			r.operationMu.Unlock()
		}
		return nil, errors.Join(errors.New("Runtime关闭期间分区Runner刚完成Open"), ctx.Err(), r.ctx.Err(), closeErr)
	}
	group := &managedGroup{plan: plan, runner: runner, gate: gate, queueUID: topology.Definition.UID}
	group.membershipRouting.Store(routing)
	r.groupsMu.Lock()
	if existing = r.groups[plan.scope]; existing != nil || len(r.groups) >= maxManagedGroups {
		r.groupsMu.Unlock()
		gate.stop()
		if closeErr := runner.Close(context.Background()); closeErr != nil {
			r.operationMu.Lock()
			r.operationErr = errors.Join(r.operationErr, closeErr)
			r.orphanRunners = append(r.orphanRunners, runner)
			r.operationMu.Unlock()
			return nil, errors.Join(errors.New("并发重复分区Open后的清理失败"), closeErr)
		}
		if existing != nil {
			return existing, nil
		}
		return nil, errors.New("本机managed group达到1024上限")
	}
	r.groups[plan.scope] = group
	r.groupsMu.Unlock()
	r.refreshRoutes()
	return group, nil
}

func (r *Runtime) readMetaWithID(ctx context.Context, query metastore.Query, requestID [16]byte) (metaraft.ReadProof, error) {
	metaRunner := r.meta.Load()
	if metaRunner == nil && (query.Kind == metastore.QueryQueueTopology || query.Kind == metastore.QueryQueueDataRoute) && query.ManagementClaim == (meta.ServiceClaim{}) && query.Authority == nil && query.NodeUID == "" && query.PartitionUID == "" && query.Name == "" && query.ActionID == "" && query.AuditSequence == 0 && query.Cursor == nil && query.WorkflowCursor == nil && query.ReplacementCursor == nil && query.Limit == 0 && query.KeyID == "" && query.RoleID == "" && query.Instance == (meta.ServiceInstanceID{}) {
		if err := query.Validate(); err != nil {
			return metaraft.ReadProof{}, err
		}
		return r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnDataTopology, QueueUID: query.QueueUID}, requestID)
	}
	if requestID == ([16]byte{}) || metaRunner == nil {
		return metaraft.ReadProof{}, errors.New("线性Meta读取身份无效")
	}
	status := metaRunner.Status()
	if !status.Enabled || status.Fault != nil || !status.Ready {
		return metaraft.ReadProof{}, metaraft.ErrNotLeader
	}
	if status.Leader {
		proof, err := metaRunner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: requestID, Query: query})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		return validateReadProof(proof, requestID, r.options.MetaIdentity(), query)
	}
	leader := r.peerForReplica(status.LeaderID)
	if leader == "" {
		return metaraft.ReadProof{}, errors.New("Meta leader不在固定成员表")
	}
	header, err := r.controlHeader(leader, requestID)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	response, err := r.client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlMetaQuery, Nonce: requestID, Query: &query})
	if query.Kind == metastore.QueryQueueDataRoute && errors.Is(err, raftplane.ErrInvalidControlRequest) {
		// 旧 Meta 节点会在执行前拒绝新查询类型，兼容期仍执行完整的线性一致读取。
		query.Kind = metastore.QueryQueueTopology
		response, err = r.client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlMetaQuery, Nonce: requestID, Query: &query})
	}
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if response.Proof == nil || response.BootID == ([16]byte{}) || response.Nonce != requestID {
		return metaraft.ReadProof{}, errors.New("Meta query响应nonce/BootID绑定无效")
	}
	proof, err := validateReadProof(*response.Proof, requestID, r.options.MetaIdentity(), query)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if proof.ReplicaID != status.LeaderID {
		return metaraft.ReadProof{}, errors.New("Meta ReadProof ReplicaID与本次leader目标不匹配")
	}
	if response.BootID == ([16]byte{}) {
		return metaraft.ReadProof{}, errors.New("Meta query响应缺少目标BootID")
	}
	return proof, nil
}

func validateReadProof(proof metaraft.ReadProof, requestID [16]byte, identity metastore.Identity, query metastore.Query) (metaraft.ReadProof, error) {
	if proof.ManagementClaim != query.ManagementClaim || proof.RequestID != requestID || proof.ClusterUID != identity.ClusterUID || proof.MetaGroupUID != identity.MetaGroupUID || proof.ReplicaID == 0 || proof.RunID == ([16]byte{}) || proof.ObservedTerm == 0 || proof.ReadIndex == 0 || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex {
		return metaraft.ReadProof{}, errors.New("Meta ReadProof字段无效")
	}
	if err := query.Validate(); err != nil {
		return metaraft.ReadProof{}, err
	}
	return proof, nil
}

func (r *Runtime) controlHeader(target string, nonce [16]byte) (raftplane.Header, error) {
	if r == nil || r.meta.Load() == nil {
		return raftplane.Header{}, errors.New("本机未运行Meta，不能发送Meta控制请求")
	}
	status := r.meta.Load().Status()
	if !status.Enabled || status.RunID == ([16]byte{}) || status.Epoch == 0 || nonce == ([16]byte{}) {
		return raftplane.Header{}, errors.New("本机Meta控制发送者未运行")
	}
	from, to := r.metaReplica(r.options.NodeUID), r.metaReplica(meta.NodeUID(target))
	if from == 0 || to == 0 {
		return raftplane.Header{}, errors.New("控制目标不在固定Meta成员表")
	}
	return raftplane.Header{Scope: raftplane.GroupScope{Kind: "META", ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID)}, FromNode: string(r.options.NodeUID), ToNode: target, From: from, To: to, BootID: r.bootID, RunID: status.RunID, Nonce: nonce, Epoch: status.Epoch, MetaBootstrapDigest: r.options.metaBootstrapDigest()}, nil
}

func (r *Runtime) peerForReplica(id uint64) string {
	for _, peer := range r.options.MetaPeers {
		if peer.ReplicaID == id {
			return string(peer.NodeUID)
		}
	}
	return ""
}
func (r *Runtime) metaReplica(node meta.NodeUID) uint64 {
	for _, peer := range r.options.MetaPeers {
		if peer.NodeUID == node {
			return peer.ReplicaID
		}
	}
	return 0
}

func (r *Runtime) controlMeta(ctx context.Context, peer string, header raftplane.Header, request raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	metaRunner := r.meta.Load()
	if metaRunner == nil {
		return raftplane.ControlResponse{}, metaraft.ErrClosed
	}
	status := metaRunner.Status()
	if !status.Enabled || !status.Ready || !metaConfMember(status.ConfState, header.From) || !metaConfMember(status.ConfState, header.To) {
		return raftplane.ControlResponse{}, metaraft.ErrNotLeader
	}
	response := raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID}
	switch request.Kind {
	case raftplane.ControlAuthority, raftplane.ControlRegisterService, raftplane.ControlRecordServiceInstall, raftplane.ControlRecordServiceStop, raftplane.ControlRecordPolicyObservation:
		return r.handleSecurityControl(ctx, peer, header, request)
	case raftplane.ControlMetaQuery:
		if request.Query == nil || request.Nonce == ([16]byte{}) {
			return raftplane.ControlResponse{}, errors.New("META_QUERY query/nonce无效")
		}
		if !status.Leader || r.peerForReplica(status.LeaderID) != string(r.options.NodeUID) {
			return raftplane.ControlResponse{}, metaraft.ErrNotLeader
		}
		proof, err := metaRunner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: request.Nonce, Query: *request.Query})
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		service := proof.Value.Service
		proof = sanitizeLegacyMetaQueryProof(proof)
		// 固定内部服务身份查询保留确切登记事实；其余旧查询仍沿原裁剪规则。
		if request.Query.Kind == metastore.QueryService && request.Query.ManagementClaim == (meta.ServiceClaim{}) && service != nil {
			copy := service.Clone()
			proof.Value.Service = &copy
		}
		response.Proof = &proof
		return response, nil
	case raftplane.ControlEnsureReplica, raftplane.ControlReplicaReady:
		if r.peerForReplica(status.LeaderID) != peer || header.From != status.LeaderID {
			return raftplane.ControlResponse{}, errors.New("创建控制请求未由当前Meta leader发送")
		}
		return r.ensureControl(ctx, request)
	default:
		return raftplane.ControlResponse{}, errors.New("不支持的Meta控制种类")
	}
}

func metaConfMember(conf raftpb.ConfState, id uint64) bool {
	return slices.Contains(conf.Voters, id) || slices.Contains(conf.Learners, id)
}

func (r *Runtime) ensureControl(ctx context.Context, request raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	if request.Nonce == ([16]byte{}) || request.QueueUID == "" || request.PartitionUID == "" || request.AttemptID == (meta.AttemptID{}) {
		return raftplane.ControlResponse{}, errors.New("副本创建控制字段无效")
	}
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: request.QueueUID}, request.Nonce)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	t := proof.Value.Topology
	if !proof.Value.Found || t == nil || t.Creation == nil || t.Creation.AttemptID != request.AttemptID || t.Definition.Mode != queue.ModeCreating {
		return raftplane.ControlResponse{}, errors.New("Queue创建attempt已变化或topology不完整")
	}
	if err = validateTopologyMembers(*t); err != nil {
		return raftplane.ControlResponse{}, err
	}
	var part *meta.PartitionDefinition
	for i := range t.Partitions {
		if t.Partitions[i].UID == request.PartitionUID {
			part = &t.Partitions[i]
			break
		}
	}
	if part == nil || !hasPlacement(part.Replicas, r.options.NodeUID) {
		return raftplane.ControlResponse{}, errors.New("本机不是目标分区placement成员")
	}
	if _, err = r.openLocalPartition(ctx, *t, *part); err != nil {
		return raftplane.ControlResponse{}, err
	}
	response := raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID}
	if request.Kind == raftplane.ControlEnsureReplica {
		return response, nil
	}
	if request.Kind != raftplane.ControlReplicaReady {
		return raftplane.ControlResponse{}, errors.New("不支持的副本控制kind")
	}
	group := r.groupForQueuePart(request.QueueUID, request.PartitionUID)
	if group == nil {
		return raftplane.ControlResponse{}, partition.ErrNotReady
	}
	facts, err := group.runner.ReplicaFacts(ctx)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	var replicaID uint64
	var placementEpoch uint64
	for _, placement := range part.Replicas {
		if placement.NodeUID == r.options.NodeUID {
			replicaID, placementEpoch = placement.ReplicaID, part.PlacementEpoch
			break
		}
	}
	response.Readiness = readinessFromFacts(t.Creation.AttemptID, r.options.NodeUID, replicaID, placementEpoch, r.bootID, request.Nonce, facts)
	if response.Readiness.Validate() != nil {
		return raftplane.ControlResponse{}, errors.New("本机副本尚未具备完整Genesis readiness")
	}
	return response, nil
}

func readinessFromFacts(attempt meta.AttemptID, node meta.NodeUID, replica, placementEpoch uint64, boot, nonce [16]byte, f partition.ReplicaFacts) *meta.ReplicaReadiness {
	return &meta.ReplicaReadiness{AttemptID: attempt, Scope: f.Scope, NodeUID: node, ReplicaID: replica, PlacementEpoch: placementEpoch, BootID: boot, RunID: f.RunID, Nonce: nonce, RuntimeEpoch: f.RuntimeEpoch, CommitIndex: f.CommitIndex, AppliedIndex: f.AppliedIndex, PersistedIndex: f.PersistedIndex, GenesisPosition: f.GenesisPosition, AppliedTerm: f.AppliedTerm, GenesisDigest: f.GenesisDigest, ConfState: f.ConfState, Enabled: f.Enabled, RebuildComplete: f.RebuildComplete}
}

func (r *Runtime) groupForQueuePart(q queue.QueueUID, p queue.PartitionUID) *managedGroup {
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	for _, g := range r.groups {
		if g.queueUID == q && g.plan.scope.PartitionUID == p {
			return g
		}
	}
	return nil
}

func (r *Runtime) ensureInitialNodes(ctx context.Context) error {
	metaRunner := r.meta.Load()
	if metaRunner == nil {
		return metaraft.ErrClosed
	}
	type probeResult struct {
		peer    metastore.Peer
		nonce   [16]byte
		receipt meta.InitReceipt
		err     error
	}
	results := make(chan probeResult, len(r.options.MetaPeers))
	probeCtx, cancel := context.WithCancel(ctx)
	var probes sync.WaitGroup
	defer func() {
		cancel()
		probes.Wait()
	}()
	for _, peer := range r.options.MetaPeers {
		peer := peer
		nonce := randomNonce()
		probes.Add(1)
		go func() {
			defer probes.Done()
			receipt, err := r.probeInit(probeCtx, peer, nonce)
			results <- probeResult{peer: peer, nonce: nonce, receipt: receipt, err: err}
		}()
	}
	var probeErrors []error
	for range r.options.MetaPeers {
		var result probeResult
		select {
		case <-probeCtx.Done():
			return probeCtx.Err()
		case result = <-results:
		}
		peer := result.peer
		if result.err != nil {
			probeErrors = append(probeErrors, fmt.Errorf("Meta peer %s INIT_PROBE: %w", peer.NodeUID, result.err))
			continue
		}
		local, err := metaRunner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: peer.NodeUID})
		if err != nil {
			return err
		}
		var node *meta.NodeRecord
		if local.Value.Found {
			node = local.Value.Node
		}
		trusted, ok := r.trustedPeer(string(peer.NodeUID))
		if !ok {
			probeErrors = append(probeErrors, fmt.Errorf("Meta peer %s: 固定Meta成员缺少TLS绑定", peer.NodeUID))
			continue
		}
		if node != nil && (node.Endpoints.Raft != trusted.Endpoint || node.Binding.SAN != trusted.SAN || node.Binding.Fingerprint != trusted.Fingerprint) {
			probeErrors = append(probeErrors, fmt.Errorf("Meta peer %s: 已登记Meta节点与固定TLS身份不匹配", peer.NodeUID))
			continue
		}
		nonce := result.nonce
		receipt := result.receipt
		if receipt.Validate() != nil || node == nil && receipt.Revision != 1 || node != nil && receipt.Revision != node.Revision || receipt.NodeUID != peer.NodeUID || receipt.Nonce != nonce || receipt.BootID == ([16]byte{}) || receipt.Endpoints.Raft != trusted.Endpoint || receipt.Binding.SAN != trusted.SAN || receipt.Binding.Fingerprint != trusted.Fingerprint {
			probeErrors = append(probeErrors, fmt.Errorf("Meta peer %s: INIT_PROBE回执与静态信任身份不一致", peer.NodeUID))
			continue
		}
		if node != nil && node.State == meta.NodeActive && node.Endpoints == receipt.Endpoints {
			continue
		}
		if node != nil && node.Endpoints != receipt.Endpoints {
			admin := &meta.AdminContext{ActionID: internalActionID("update-node-endpoints", string(peer.NodeUID), fmt.Sprint(node.Revision), receipt.Endpoints.Client, receipt.Endpoints.Admin, receipt.Endpoints.Raft, hex.EncodeToString(receipt.Binding.Fingerprint[:])), Principal: "rivetmq-node-coordinator", Reason: "publish bound public endpoints"}
			command := meta.Command{Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: admin,
				UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: peer.NodeUID, ExpectedRevision: node.Revision, Endpoints: receipt.Endpoints, Binding: receipt.Binding}}
			if err = r.proposeAndWait(ctx, command); err != nil {
				return err
			}
			continue
		}
		admin := &meta.AdminContext{ActionID: internalActionID("register-node", string(peer.NodeUID), hex.EncodeToString(receipt.BootID[:])), Principal: "rivetmq-node-coordinator", Reason: "register fixed bootstrap peer"}
		if node == nil {
			command := meta.Command{Kind: meta.CmdRegisterNode, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: admin, RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{UID: peer.NodeUID, Revision: 1, Endpoints: receipt.Endpoints, Binding: receipt.Binding, State: meta.NodeJoining}}}
			if err = r.proposeAndWait(ctx, command); err != nil {
				return err
			}
			node = &meta.NodeRecord{UID: peer.NodeUID, Revision: 1, Endpoints: receipt.Endpoints, Binding: receipt.Binding, State: meta.NodeJoining}
		}
		if node.State == meta.NodeJoining {
			admin = &meta.AdminContext{ActionID: internalActionID("activate-node", string(peer.NodeUID), hex.EncodeToString(receipt.BootID[:]), hex.EncodeToString(receipt.Nonce[:])), Principal: "rivetmq-node-coordinator", Reason: "activate fixed bootstrap peer"}
			command := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: admin, ActivateNode: &meta.ActivateNodeInput{NodeUID: peer.NodeUID, ExpectedRevision: node.Revision, Receipt: receipt}}
			if err = r.proposeAndWait(ctx, command); err != nil {
				return err
			}
		}
	}
	return errors.Join(probeErrors...)
}

func (r *Runtime) probeInit(ctx context.Context, peer metastore.Peer, nonce [16]byte) (meta.InitReceipt, error) {
	if peer.NodeUID == r.options.NodeUID {
		return r.localInitReceipt(ctx, nonce)
	}
	if r.metaReplica(peer.NodeUID) == 0 {
		directory, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: peer.NodeUID}, randomNonce())
		if err != nil {
			return meta.InitReceipt{}, err
		}
		if !directory.Value.Found || directory.Value.BootstrapNode == nil {
			return meta.InitReceipt{}, errors.New("动态探测缺少当前登记来源")
		}
		candidate, err := bootstrapPeer(*directory.Value.BootstrapNode, string(peer.NodeUID))
		if err != nil {
			return meta.InitReceipt{}, err
		}
		head, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: peer.NodeUID}, randomNonce())
		if err != nil {
			return meta.InitReceipt{}, err
		}
		if !head.Value.Found || head.Value.ServiceSession == nil {
			return meta.InitReceipt{}, errors.New("动态探测缺少当前服务头")
		}
		response, err := r.client.ProbeNode(ctx, candidate, raftplane.InitRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(peer.NodeUID), ControllerReplicaID: localMetaReplica(r.options), FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest(), ExpectedRevision: directory.Value.BootstrapNode.Node.Revision, ExpectedBootID: head.Value.ServiceSession.Instance.BootID})
		return response.Receipt, err
	}
	local := r.meta.Load()
	if local == nil {
		return meta.InitReceipt{}, metaraft.ErrClosed
	}
	status := local.Status()
	header, err := r.controlHeader(string(peer.NodeUID), nonce)
	if err != nil {
		return meta.InitReceipt{}, err
	}
	_ = status
	response, err := r.client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlInitProbe, Nonce: nonce})
	if err != nil {
		return meta.InitReceipt{}, err
	}
	if response.Init == nil || response.Nonce != nonce {
		return meta.InitReceipt{}, errors.New("INIT_PROBE响应缺少绑定回执")
	}
	return *response.Init, nil
}

func (r *Runtime) localInitReceipt(ctx context.Context, nonce [16]byte) (meta.InitReceipt, error) {
	if nonce == ([16]byte{}) {
		return meta.InitReceipt{}, errors.New("INIT_PROBE nonce不能为零")
	}
	trusted, ok := r.trustedPeer(string(r.options.NodeUID))
	if !ok {
		return meta.InitReceipt{}, errors.New("本机静态Raft绑定缺失")
	}
	revision := uint64(1)
	var currentSelf *meta.NodeRecord
	if runner := r.meta.Load(); runner != nil {
		local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: r.options.NodeUID})
		if err != nil {
			return meta.InitReceipt{}, err
		}
		if local.Value.Found && local.Value.Node != nil {
			revision = local.Value.Node.Revision
		}
	} else {
		// 纯数据节点没有本地Meta，必须读取当前自身事实，不能猜测首次revision。
		response, err := r.ReadNodeBootstrap(ctx)
		if err != nil {
			return meta.InitReceipt{}, err
		}
		if response.Proof == nil || response.Proof.Value.BootstrapNode == nil {
			return meta.InitReceipt{}, errors.New("初始化回执缺少当前自身登记证明")
		}
		node := response.Proof.Value.BootstrapNode.Node.Clone()
		currentSelf = &node
		revision = node.Revision
	}
	endpoints := r.PublicEndpoints()
	if r.options.Public != nil && (endpoints.Client == "" || endpoints.Admin == "") {
		return meta.InitReceipt{}, partition.ErrNotReady
	}
	clientEndpoint, adminEndpoint := endpoints.Client, endpoints.Admin
	if r.options.Public != nil {
		var err error
		clientEndpoint, err = publicEndpointHostPort(endpoints.Client)
		if err != nil {
			return meta.InitReceipt{}, err
		}
		adminEndpoint, err = publicEndpointHostPort(endpoints.Admin)
		if err != nil {
			return meta.InitReceipt{}, err
		}
	}
	receipt := meta.InitReceipt{NodeUID: r.options.NodeUID, Revision: revision, Endpoints: meta.EndpointSet{Client: clientEndpoint, Admin: adminEndpoint, Raft: trusted.Endpoint}, Binding: meta.CertificateBinding{SAN: trusted.SAN, Fingerprint: trusted.Fingerprint}, BootID: r.bootID, Nonce: nonce, Capacity: 1024}
	if currentSelf != nil && (currentSelf.UID != receipt.NodeUID || currentSelf.Endpoints != receipt.Endpoints || currentSelf.Binding != receipt.Binding) {
		return meta.InitReceipt{}, errors.New("当前登记端点或证书绑定与本机实际初始化事实不符")
	}
	return receipt, nil
}

func publicEndpointHostPort(endpoint string) (string, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.User != nil || parsed.Host == "" || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" {
		return "", errors.New("公共 endpoint 必须是已绑定的 https://host:port")
	}
	if _, _, err := net.SplitHostPort(parsed.Host); err != nil {
		return "", errors.New("公共 endpoint 必须包含 host:port")
	}
	return parsed.Host, nil
}

func (r *Runtime) trustedPeer(node string) (raftplane.Peer, bool) {
	for _, p := range r.options.Peers {
		if p.NodeUID == node {
			return p, true
		}
	}
	return raftplane.Peer{}, false
}

func (r *Runtime) proposeAndWait(ctx context.Context, command meta.Command) error {
	runner := r.meta.Load()
	if runner == nil {
		return metaraft.ErrClosed
	}
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		return err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return metaraft.ErrUnknown
		}
		if outcome.Err != nil {
			return outcome.Err
		}
		if outcome.Result.Code != meta.CodeApplied && outcome.Result.Code != meta.CodeAlreadyApplied {
			return errors.New("Meta coordinator命令未应用: " + string(outcome.Result.Code))
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) reconcileLocalAssignments(ctx context.Context) error {
	runner := r.meta.Load()
	if runner == nil {
		return nil
	}
	knownInventory := make(map[string]struct{})
	var cursor *metastore.AssignmentCursor
	for pages := 0; pages < 24; pages++ {
		read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNodeAssignments, NodeUID: r.options.NodeUID, Limit: 128, Cursor: cursor})
		if err != nil {
			return err
		}
		if !read.Value.Found || read.Value.Assignments == nil {
			return errors.New("本地NodeAssignments查询缺少结果")
		}
		r.scheduleReplacementWork(read.Value.Assignments.Replacements)
		r.includeRetiringInventory(read.Value.Assignments.Replacements, knownInventory)
		for _, part := range read.Value.Assignments.Partitions {
			if !hasPlacement(part.Replicas, r.options.NodeUID) {
				return errors.New("NodeAssignments返回非本机placement")
			}
			local, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: part.QueueUID})
			if err != nil {
				return err
			}
			if !local.Value.Found || local.Value.Topology == nil {
				return errors.New("本地assignment引用的Queue topology缺失")
			}
			topology := *local.Value.Topology
			currentPart := findPartition(topology.Partitions, part.UID)
			if currentPart == nil {
				return errors.New("本地assignment缺少完整Queue topology分区")
			}
			path := partitionDirectoryForPlacement(r.options.DataDir, partitionScope(string(r.options.ClusterUID), *currentPart), *currentPart, topology, r.options.NodeUID)
			name := filepath.Base(path)
			knownInventory[name] = struct{}{}
			for _, placement := range currentPart.Replicas {
				if placement.NodeUID == r.options.NodeUID {
					knownInventory[filepath.Base(partitionDirectoryForReplicaID(r.options.DataDir, partitionScope(string(r.options.ClusterUID), *currentPart), placement.ReplicaID))] = struct{}{}
					break
				}
			}
			hasWAL, walErr := hasAuthoritativeWAL(path)
			if walErr != nil {
				return walErr
			}
			if existing := r.groupForQueuePart(part.QueueUID, part.UID); existing != nil {
				continue
			}

			fresh, proofErr := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: part.QueueUID}, randomNonce())
			if proofErr != nil {
				continue
			} // 无 quorum 时仅保留listener，待新完整ReadProof后重试。
			if !fresh.Value.Found || fresh.Value.Topology == nil {
				return errors.New("quorum topology查询缺少完整结果")
			}
			topology = *fresh.Value.Topology
			currentPart = findPartition(topology.Partitions, part.UID)
			if currentPart == nil || !hasPlacement(currentPart.Replicas, r.options.NodeUID) {
				// 旧目录暂留不打开，等待本机应用正式切换并进入退役。
				continue
			}
			if err := validateTopologyMembers(topology); err != nil {
				return err
			}
			// Fresh 分区仍依赖本轮 quorum proof 与协调器预算；逐个打开 assignment，
			// 不让一个慢速兄弟分区占用另一个 assignment 的恢复路径。
			openCtx := ctx
			if hasWAL {
				openCtx = r.ctx
			}
			if _, err := r.openLocalPartition(openCtx, topology, *currentPart); err != nil {
				return err
			}
		}
		if read.Value.Assignments.Next == nil {
			return r.checkAssignedInventory(knownInventory)
		}
		cursor = read.Value.Assignments.Next
	}
	return errors.New("本地NodeAssignments分页超过1024条预算")
}

func findPartition(parts []meta.PartitionDefinition, uid queue.PartitionUID) *meta.PartitionDefinition {
	for i := range parts {
		if parts[i].UID == uid {
			return &parts[i]
		}
	}
	return nil
}

func hasAuthoritativeWAL(partitionDir string) (bool, error) {
	walDir := filepath.Join(partitionDir, "wal")
	info, err := os.Lstat(walDir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return false, errors.New("分区WAL库存不是普通目录")
	}
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		stat, statErr := entry.Info()
		if statErr != nil {
			return false, statErr
		}
		if stat.Mode().IsRegular() && stat.Size() > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (r *Runtime) checkAssignedInventory(known map[string]struct{}) error {
	if err := r.nodeState.includeRetiredInventory(known); err != nil {
		return err
	}
	dataDir := filepath.Join(r.options.DataDir, "data")
	entries, err := os.ReadDir(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if _, ok := known[entry.Name()]; !ok {
			return fmt.Errorf("data库存 %q 不属于本机Meta applied assignment", entry.Name())
		}
	}
	return nil
}

func (r *Runtime) verifyAppliedInventory(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(r.options.DataDir, "data"))
	if errors.Is(err, os.ErrNotExist) || err == nil && len(entries) == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	// 完整本地Meta WAL已重放，目录名字不能自行产生任何分配资格。
	// Meta.Open启动owner后才逐批物化已提交日志，必须等启动时的commit完全apply。
	startupCommit := r.meta.Load().Status().CommitIndex
	for {
		status := r.meta.Load().Status()
		if !status.Enabled || status.Fault != nil {
			return errors.Join(errors.New("启动Meta重放已停用"), status.Fault)
		}
		if status.AppliedIndex >= startupCommit {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	known := make(map[string]struct{}, len(entries))
	var cursor *metastore.AssignmentCursor
	for page := 0; page < 24; page++ {
		read, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNodeAssignments, NodeUID: r.options.NodeUID, Limit: 128, Cursor: cursor})
		if err != nil {
			return err
		}
		if !read.Value.Found || read.Value.Assignments == nil {
			return errors.New("启动时缺少完整Meta applied assignment view")
		}
		r.includeRetiringInventory(read.Value.Assignments.Replacements, known)
		if err := r.includePendingJoinInventory(ctx, read.Value.Assignments.Replacements, known); err != nil {
			return err
		}
		for _, part := range read.Value.Assignments.Partitions {
			if !hasPlacement(part.Replicas, r.options.NodeUID) {
				return errors.New("启动库存分配不属于本机NodeUID")
			}
			topologyRead, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: part.QueueUID})
			if err != nil || topologyRead.Value.Topology == nil {
				return errors.Join(errors.New("启动库存缺本地Meta topology"), err)
			}
			current := findPartition(topologyRead.Value.Topology.Partitions, part.UID)
			if current == nil {
				return errors.New("启动库存topology缺assignment分区")
			}
			path := partitionDirectoryForPlacement(r.options.DataDir, partitionScope(string(r.options.ClusterUID), *current), *current, *topologyRead.Value.Topology, r.options.NodeUID)
			name := filepath.Base(path)
			if _, exists := known[name]; exists {
				return errors.New("启动库存scope locator冲突或分配重复")
			}
			known[name] = struct{}{}
			// 当前Meta placement中的ReplicaID是权威物理身份；出生目录按该ID独立纳入库存。
			for _, placement := range current.Replicas {
				if placement.NodeUID == r.options.NodeUID {
					known[filepath.Base(partitionDirectoryForReplicaID(r.options.DataDir, partitionScope(string(r.options.ClusterUID), *current), placement.ReplicaID))] = struct{}{}
					break
				}
			}
		}
		if read.Value.Assignments.Next == nil {
			return r.checkAssignedInventory(known)
		}
		cursor = read.Value.Assignments.Next
	}
	return errors.New("启动库存Meta assignment分页超过预算")
}

// includePendingJoinInventory仅将本机当前活动替换的精确出生目录纳入启动库存。
// 此许可不打开目录、不建立路由；之后的openReplicaJoin仍须用完整当前Claim、原动作
// 证明和WAL identity执行受控恢复。未知目录仍由checkAssignedInventory拒绝。
func (r *Runtime) includePendingJoinInventory(ctx context.Context, work []metastore.ReplacementWork, known map[string]struct{}) error {
	if r == nil || ctx == nil || r.meta.Load() == nil || known == nil {
		return nil
	}
	for _, item := range work {
		if !item.Joining || item.NodeUID != r.options.NodeUID {
			continue
		}
		query := metastore.Query{Kind: metastore.QueryReplicaReplacement, ActionID: item.ActionID}
		read, err := r.meta.Load().ReadLocal(ctx, query)
		if err != nil || !read.Value.Found || read.Value.ReplicaReplacement == nil {
			return errors.Join(errors.New("启动pending birth缺少本地Meta替换意图"), err)
		}
		record := *read.Value.ReplicaReplacement
		if record.Validate() != nil || record.ActionID != item.ActionID || record.TargetNodeUID != r.options.NodeUID || record.QueueUID != item.QueueUID || record.PartitionUID != item.PartitionUID || record.OwnerGroupUID != item.OwnerGroupUID {
			return errors.New("启动pending birth与本机替换分配不匹配")
		}
		active, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryActiveReplicaReplacement, PartitionUID: record.PartitionUID})
		if err != nil || !active.Value.Found || active.Value.ReplicaReplacement == nil || active.Value.ReplicaReplacement.Validate() != nil || active.Value.ReplicaReplacement.ActionID != record.ActionID || active.Value.ReplicaReplacement.PlanDigest != record.PlanDigest {
			return errors.Join(errors.New("启动pending birth已不再是该分区活动意图"), err)
		}
		topologyRead, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: record.QueueUID})
		if err != nil || !topologyRead.Value.Found || topologyRead.Value.Topology == nil {
			return errors.Join(errors.New("启动pending birth缺少完整原拓扑"), err)
		}
		topology := *topologyRead.Value.Topology
		part := findPartition(topology.Partitions, record.PartitionUID)
		target := findNode(topology.Nodes, record.TargetNodeUID)
		if target == nil {
			// Pending target尚未进入source topology的Node集合；仍须从同一
			// 已应用Meta状态直接按UID读取其真实目录，不能据缺席推断可信或拒绝。
			targetRead, targetErr := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: record.TargetNodeUID})
			if targetErr != nil || !targetRead.Value.Found || targetRead.Value.Node == nil {
				return errors.Join(errors.New("启动pending birth缺少本地Meta目标节点目录"), targetErr)
			}
			target = targetRead.Value.Node
		}
		if topology.Definition.Validate() != nil || topology.Definition.UID != record.QueueUID || topology.Definition.Revision != record.QueueRevision || topology.Definition.LifecycleEpoch != record.LifecycleEpoch || topology.Definition.Mode != queue.ModeActive || topology.Definition.RF != 3 || topology.Creation == nil {
			return errors.New("启动pending birth的原队列创建来源已变化")
		}
		if part == nil || part.State != meta.PartitionActive || part.OwnerGroupUID != record.OwnerGroupUID || part.PlacementEpoch != record.SourcePlacementEpoch || !slices.Equal(part.Replicas, record.SourceReplicas) {
			return errors.New("启动pending birth的原正式placement已变化")
		}
		if target == nil || target.Validate() != nil || target.State != meta.NodeActive || target.Revision != record.TargetNodeRevision || target.Endpoints != record.TargetEndpoints || target.Binding != record.TargetBinding {
			return errors.New("启动pending birth的目标目录或revision已变化")
		}
		scope := partitionScope(string(r.options.ClusterUID), *part)
		var original []meta.ReplicaReadiness
		for _, receipt := range topology.Receipts {
			if receipt.Scope == scope {
				original = append(original, receipt)
			}
		}
		genesis, err := meta.DataGenesisFromReadiness(scope, topology.Creation.AttemptID, original)
		if err != nil {
			return errors.Join(errors.New("启动pending birth缺少完整原Genesis"), err)
		}
		identity := storage.Identity{FormatVersion: 1, Scope: scope, ReplicaID: record.TargetReplicaID, InitialPeers: make([]uint64, len(genesis.Replicas)), Join: &storage.ReplicaJoinOrigin{OperationID: string(record.ActionID), AttemptID: [16]byte(record.AttemptID), PlanDigest: record.PlanDigest, NodeUID: string(record.TargetNodeUID), SourcePlacementEpoch: record.SourcePlacementEpoch, GenesisIndex: genesis.Position.Index}}
		for i, member := range genesis.Replicas {
			identity.InitialPeers[i] = member.ReplicaID
		}
		if err := identity.Validate(); err != nil {
			return errors.Join(errors.New("启动pending birth的存储Identity无效"), err)
		}
		name := filepath.Base(partitionDirectoryForIdentity(r.options.DataDir, scope, identity))
		if _, duplicate := known[name]; duplicate {
			return errors.New("启动pending birth目录与正式分配或其他birth冲突")
		}
		known[name] = struct{}{}
	}
	return nil
}

func (r *Runtime) reconcileKnownCreatingQueues(ctx context.Context) error {
	runner := r.meta.Load()
	if runner == nil {
		return nil
	}
	// 发现无需冒充本机assignment；真正创建仍由fresh topology与Meta CAS授权。
	read, err := runner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPartitionCatalog, Limit: 32, Cursor: r.creationScanCursor})
	if err != nil {
		return err
	}
	if !read.Value.Found || read.Value.Assignments == nil {
		return errors.New("全局分区发现缺少有界结果")
	}
	seen := make(map[queue.QueueUID]struct{})
	var first error
	for _, part := range read.Value.Assignments.Partitions {
		if ctx.Err() != nil {
			if first != nil {
				return first
			}
			return ctx.Err()
		}
		if _, done := seen[part.QueueUID]; !done && part.State == meta.PartitionCreating {
			seen[part.QueueUID] = struct{}{}
			proof, queryErr := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: part.QueueUID}, randomNonce())
			if queryErr == nil && proof.Value.Found && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeCreating {
				queryErr = r.reconcileTopology(ctx, *proof.Value.Topology, true)
			}
			if queryErr != nil && first == nil {
				first = queryErr
			}
		}
		// 失败目标在下一整轮重访；不能让一个慢组永久挡住后续目标。
		r.creationScanCursor = &metastore.AssignmentCursor{PartitionUID: part.UID}
	}
	if read.Value.Assignments.Next == nil {
		r.creationScanCursor = nil
	}
	return first
}

func (r *Runtime) finishQueueCreation(ctx context.Context, topology metastore.QueueTopology) error {
	unlock := r.lockQueue(topology.Definition.UID)
	defer unlock()
	proof, freshErr := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: topology.Definition.UID}, randomNonce())
	if freshErr != nil {
		return freshErr
	}
	if !proof.Value.Found || proof.Value.Topology == nil {
		return errors.New("Queue creation最新quorum topology缺失")
	}
	topology = *proof.Value.Topology
	if err := validateTopologyMembers(topology); err != nil {
		return err
	}
	if topology.Definition.Mode != queue.ModeCreating {
		return nil
	}
	placementPeers, err := r.topologyPlacementPeers(ctx, topology)
	if err != nil {
		return err
	}
	for _, part := range topology.Partitions {
		if err := validatePlacementFaultDomains(part.Replicas, topology.Nodes, placementPeers, r.options.DevelopmentSingleHost); err != nil {
			return err
		}
	}
	metaRunner := r.meta.Load()
	if metaRunner == nil {
		return metaraft.ErrClosed
	}
	if topology.Creation == nil {
		digest, err := meta.PlanDigest(topology.Definition, topology.Partitions)
		if err != nil {
			return err
		}
		var attempt meta.AttemptID
		if _, err = rand.Read(attempt[:]); err != nil {
			return err
		}
		return r.proposeAndWait(ctx, meta.Command{Kind: meta.CmdBeginQueueCreation, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: internalActionID("begin-creation", string(topology.Definition.UID), hex.EncodeToString(digest[:])), Principal: "rivetmq-node-coordinator", Reason: "begin queue creation"}, BeginQueueCreation: &meta.BeginQueueCreationInput{QueueUID: topology.Definition.UID, ExpectedRevision: topology.Definition.Revision, AttemptID: attempt, PlanDigest: digest}})
	}
	creation := *topology.Creation
	for _, part := range topology.Partitions {
		for _, placement := range part.Replicas {
			probeNonce := randomNonce()
			probe, probeErr := r.probeInit(ctx, metastore.Peer{NodeUID: placement.NodeUID, ReplicaID: placement.ReplicaID}, probeNonce)
			if probeErr != nil {
				return probeErr
			}
			node := findNode(topology.Nodes, placement.NodeUID)
			if node == nil {
				return errors.New("创建目标缺少NodeRecord")
			}
			trusted, trustErr := r.trustedTopologyPeer(*node)
			if trustErr != nil || node.State != meta.NodeActive || probe.Validate() != nil || probe.Nonce != probeNonce || probe.NodeUID != placement.NodeUID || probe.Revision != node.Revision || probe.Endpoints.Raft != trusted.Endpoint || probe.Binding.SAN != trusted.SAN || probe.Binding.Fingerprint != trusted.Fingerprint || node.Endpoints.Raft != trusted.Endpoint || node.Binding.SAN != trusted.SAN || node.Binding.Fingerprint != trusted.Fingerprint {
				return errors.New("INIT_PROBE、ACTIVE NodeRecord与固定信任绑定不一致")
			}
			if receipt := currentReceipt(topology.Receipts, creation.AttemptID, part.UID, placement.ReplicaID); receipt != nil {
				// 已提交回执记录已发生的初始化；新探测不覆盖历史事实或借用旧回复。
				continue
			}
			nonce := randomNonce()
			kind := raftplane.ControlEnsureReplica
			response, err := r.replicaControl(ctx, placement.NodeUID, raftplane.ControlRequest{Kind: kind, Nonce: nonce, QueueUID: topology.Definition.UID, PartitionUID: part.UID, AttemptID: creation.AttemptID})
			if err != nil {
				return err
			}
			if response.Nonce != nonce || response.BootID == ([16]byte{}) {
				return errors.New("ENSURE响应nonce或BootID无效")
			}
			nonce = randomNonce()
			response, err = r.replicaControl(ctx, placement.NodeUID, raftplane.ControlRequest{Kind: raftplane.ControlReplicaReady, Nonce: nonce, QueueUID: topology.Definition.UID, PartitionUID: part.UID, AttemptID: creation.AttemptID})
			if err != nil {
				return err
			}
			if response.Nonce != nonce || response.BootID == ([16]byte{}) || response.Readiness == nil {
				return errors.New("READY响应缺少绑定readiness")
			}
			receipt := response.Readiness.Clone()
			if receipt.AttemptID != creation.AttemptID || receipt.Scope.ClusterUID != string(r.options.ClusterUID) || receipt.Scope.QueueUID != topology.Definition.UID || receipt.Scope.PartitionUID != part.UID || receipt.NodeUID != placement.NodeUID || receipt.ReplicaID != placement.ReplicaID || receipt.BootID != response.BootID || receipt.Nonce != nonce {
				return errors.New("READY回执与目标身份不一致")
			}
			command := meta.Command{Kind: meta.CmdRecordReplicaReady, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: internalActionID("record-ready", string(topology.Definition.UID), hex.EncodeToString(creation.AttemptID[:]), string(part.UID), fmt.Sprint(placement.ReplicaID), hex.EncodeToString(receipt.BootID[:]), hex.EncodeToString(nonce[:])), Principal: "rivetmq-node-coordinator", Reason: "record replica readiness"}, RecordReplicaReady: &meta.RecordReplicaReadyInput{Receipt: receipt}}
			if err = r.proposeAndWait(ctx, command); err != nil {
				return err
			}
		}
	}
	proof, err = r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: topology.Definition.UID}, randomNonce())
	if err != nil {
		return err
	}
	fresh := proof.Value.Topology
	if !proof.Value.Found || fresh == nil || fresh.Creation == nil || fresh.Creation.AttemptID != creation.AttemptID || fresh.Definition.Mode != queue.ModeCreating {
		return nil
	}
	if uint32(len(fresh.Receipts)) != fresh.Creation.TargetCount {
		return nil
	}
	digest, err := meta.ReadinessDigest(fresh.Receipts)
	if err != nil {
		return err
	}
	return r.proposeAndWait(ctx, meta.Command{Kind: meta.CmdActivateQueueCreation, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: internalActionID("activate-creation", string(fresh.Definition.UID), hex.EncodeToString(creation.AttemptID[:]), hex.EncodeToString(digest[:])), Principal: "rivetmq-node-coordinator", Reason: "activate fully ready queue"}, ActivateQueueCreation: &meta.ActivateQueueCreationInput{QueueUID: fresh.Definition.UID, AttemptID: creation.AttemptID, ExpectedRevision: fresh.Definition.Revision, ReceiptDigest: digest}})
}

func (r *Runtime) lockQueue(uid queue.QueueUID) func() {
	digest := sha256.Sum256([]byte(uid))
	lock := &r.queueLocks[int(digest[0])%len(r.queueLocks)]
	lock.Lock()
	return lock.Unlock
}

func currentReceipt(rs []meta.ReplicaReadiness, attempt meta.AttemptID, part queue.PartitionUID, replica uint64) *meta.ReplicaReadiness {
	for _, r := range rs {
		if r.AttemptID == attempt && r.Scope.PartitionUID == part && r.ReplicaID == replica {
			copy := r.Clone()
			return &copy
		}
	}
	return nil
}

func findNode(nodes []meta.NodeRecord, uid meta.NodeUID) *meta.NodeRecord {
	for i := range nodes {
		if nodes[i].UID == uid {
			return &nodes[i]
		}
	}
	return nil
}

func (r *Runtime) replicaControl(ctx context.Context, node meta.NodeUID, request raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	if node == r.options.NodeUID {
		if request.Kind == raftplane.ControlInitProbe {
			init, err := r.localInitReceipt(ctx, request.Nonce)
			if err != nil {
				return raftplane.ControlResponse{}, err
			}
			return raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID, Init: &init}, nil
		}
		return r.ensureControl(ctx, request)
	}
	peer := r.metaReplica(node)
	if peer == 0 {
		claim := r.serviceClaim.Load()
		if claim == nil || claim.Instance.BootID != r.bootID || r.sessionSigner == nil || claim.PublicKey != r.sessionSigner.PublicKey() {
			return raftplane.ControlResponse{}, auth.ErrAuthorityUnavailable
		}
		proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: request.QueueUID}, randomNonce())
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		t := proof.Value.Topology
		if !proof.Value.Found || t == nil || t.Creation == nil || t.Creation.AttemptID != request.AttemptID {
			return raftplane.ControlResponse{}, auth.ErrAuthorityUnavailable
		}
		part := findPartition(t.Partitions, request.PartitionUID)
		n := findNode(t.Nodes, node)
		if part == nil || n == nil {
			return raftplane.ControlResponse{}, auth.ErrAuthorityUnavailable
		}
		candidate, err := r.trustedTopologyPeer(*n)
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		var replica uint64
		for _, p := range part.Replicas {
			if p.NodeUID == node {
				replica = p.ReplicaID
			}
		}
		response, err := r.client.ReplicaControl(ctx, candidate, raftplane.ReplicaControlRequest{Coordinator: *claim, ToNodeUID: string(node), MetaBootstrapDigest: r.options.metaBootstrapDigest(), Nonce: request.Nonce, Kind: request.Kind, Scope: groupRouteScope(partitionScope(string(r.options.ClusterUID), *part)), AttemptID: request.AttemptID, ReplicaID: replica, PlacementEpoch: part.PlacementEpoch})
		return raftplane.ControlResponse{Nonce: request.Nonce, BootID: response.BootID, Readiness: response.Readiness}, err
	}
	header, err := r.controlHeader(string(node), request.Nonce)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	return r.client.Control(ctx, header, request)
}

func (r *Runtime) refreshGates(ctx context.Context) error {
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, g := range r.groups {
		groups = append(groups, g)
	}
	r.groupsMu.RUnlock()
	for _, g := range groups {
		status := g.runner.Status()
		if !status.Enabled {
			g.gate.mu.Lock()
			g.gate.valid = false
			g.gate.mu.Unlock()
			continue
		}
		nonce := randomNonce()
		started := time.Now()
		if err := g.gate.beginProof(nonce, status.RunID, status.Epoch, started); err != nil {
			continue
		}
		proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: g.queueUID}, nonce)
		if err != nil {
			continue
		}
		if err = g.gate.installProof(r.bootID, status.RunID, status.Epoch, started, proof); err != nil {
			continue
		}
		if err := r.syncGroupDataTarget(ctx, g, proof); err != nil {
			continue
		}
	}
	return nil
}

var _ storage.Hook
