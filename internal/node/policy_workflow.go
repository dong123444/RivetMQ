package node

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"
	"slices"
	"strconv"
	"strings"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

const terminalPolicyCommandPrefix = "\x00terminal\x00"

func (r *Runtime) reconcilePolicyRollouts(ctx context.Context) error {
	var value metastore.ReadValue
	if metaRunner := r.meta.Load(); metaRunner != nil {
		local, err := metaRunner.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPendingPolicyRollouts})
		if err != nil {
			return err
		}
		value = local.Value
	} else {
		proof, err := r.readOwnDataProof(ctx, metastore.Query{Kind: metastore.QueryOwnDataPolicy}, randomNonce())
		if err != nil {
			return err
		}
		value = proof.Value
	}
	if !value.Found || len(value.PendingPolicyRollouts) > 64 {
		return errors.New("pending policy rollout视图不完整或超过预算")
	}
	rollouts := make(map[string]meta.PolicyRolloutRecord, len(value.PendingPolicyRollouts))
	for _, rollout := range value.PendingPolicyRollouts {
		if err := rollout.Validate(); err != nil {
			return err
		}
		rollouts[string(rollout.QueueUID)+"\x00"+string(rollout.ActionID)] = rollout
	}
	r.prunePendingPolicyCommands(value.PendingPolicyRollouts)
	// 先独立重投本 boot 已签名的所有历史待定观察。旧Data leader即使已被移除，Meta仍可用原命令完成该历史目标。
	pendingRecords := slices.Clone(value.PendingPolicyRollouts)
	slices.SortFunc(pendingRecords, func(a, b meta.PolicyRolloutRecord) int {
		if c := strings.Compare(string(a.QueueUID), string(b.QueueUID)); c != 0 {
			return c
		}
		if a.DefinitionRevision < b.DefinitionRevision {
			return -1
		}
		if a.DefinitionRevision > b.DefinitionRevision {
			return 1
		}
		return strings.Compare(string(a.ActionID), string(b.ActionID))
	})
	attempted := make(map[string]struct{})
	for _, record := range pendingRecords {
		for _, target := range record.Targets {
			if target.Observation != nil {
				continue
			}
			key := policyCommandKey(record.ActionID, target.PartitionUID)
			if r.policyCommandTerminal(key) {
				continue
			}
			command, cached := r.cachedPolicyCommand(key)
			if !cached {
				continue
			}
			if err := r.validateCachedPolicyCommand(command, record, target.PartitionUID, target.OwnerGroupUID); err != nil {
				return err
			}
			attempted[key] = struct{}{}
			r.submitCachedPolicyCommand(ctx, key, command)
		}
	}
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, group := range r.groups {
		if !group.closed {
			groups = append(groups, group)
		}
	}
	r.groupsMu.RUnlock()
	slices.SortFunc(groups, func(a, b *managedGroup) int {
		ak := string(a.plan.scope.QueueUID) + "\x00" + string(a.plan.scope.PartitionUID)
		bk := string(b.plan.scope.QueueUID) + "\x00" + string(b.plan.scope.PartitionUID)
		return strings.Compare(ak, bk)
	})
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !r.isGroupOpen(group) {
			continue
		}
		status := group.runner.Status()
		if !status.Enabled || !status.Leader || !status.Ready || status.Fault != "" || !slices.Contains(status.ConfState.Voters, group.plan.identity.ReplicaID) {
			continue
		}
		request, err := group.runner.BeginPolicy()
		if err != nil {
			continue
		}
		proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: group.plan.scope.QueueUID}, randomNonce())
		if err != nil {
			continue
		}
		topology := proof.Value.Topology
		if !proof.Value.Found || topology == nil || validateTopologyMembers(*topology) != nil || topology.Definition.Mode == queue.ModeDeleted || topology.Definition.Mode == queue.ModeCreating {
			continue
		}
		part := findPartition(topology.Partitions, group.plan.scope.PartitionUID)
		if part == nil || part.OwnerGroupUID != group.plan.scope.OwnerGroupUID || !hasPlacement(part.Replicas, r.options.NodeUID) {
			continue
		}
		policyProof := partition.PolicyProof{Scope: request.Scope(), DefinitionRevision: topology.Definition.Revision, Policy: topology.Definition.Policy,
			MetaIndex: proof.ReadIndex, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession()}
		if err = group.runner.InstallPolicy(ctx, request, policyProof); err != nil {
			continue
		}
		rollout, currentPending := pendingRolloutFor(rollouts, *topology, group.plan.scope.PartitionUID, group.plan.scope.OwnerGroupUID)
		if currentPending && proof.ReadIndex < rollout.CommitPosition.Index {
			currentPending = false
		}
		installedStatus := group.runner.Status()
		if !installedStatus.Enabled || !installedStatus.Leader || !installedStatus.Ready || installedStatus.RunID != request.RunID() || installedStatus.Term != request.Term() || installedStatus.LeaderSession != request.LeaderSession() || !slices.Contains(installedStatus.ConfState.Voters, group.plan.identity.ReplicaID) {
			continue
		}
		if currentPending {
			if hook := securityTestHooks.BeforePolicyObservation; hook != nil {
				hook(group.plan.scope.QueueUID, group.plan.scope.PartitionUID, rollout.ActionID)
			}
		}

		if !currentPending {
			continue
		}
		key := policyCommandKey(rollout.ActionID, group.plan.scope.PartitionUID)
		if _, wasAttempted := attempted[key]; wasAttempted || r.policyCommandTerminal(key) {
			continue
		}
		command, cached := r.cachedPolicyCommand(key)
		if cached {
			if err := r.validateCachedPolicyCommand(command, rollout, group.plan.scope.PartitionUID, group.plan.scope.OwnerGroupUID); err != nil {
				return err
			}
			attempted[key] = struct{}{}
			r.submitCachedPolicyCommand(ctx, key, command)
			continue
		}
		{
			claim := r.serviceClaim.Load()
			if claim == nil || claim.Instance != securityInstance(r) || claim.PublicKey != r.sessionSigner.PublicKey() {
				return errors.New("策略观察缺少本进程完整服务Claim")
			}
			observation := meta.PolicyObservation{Claim: *claim, Use: meta.AuthorityData, ClusterUID: r.options.ClusterUID, QueueUID: rollout.QueueUID, PartitionUID: group.plan.scope.PartitionUID,
				OwnerGroupUID: group.plan.scope.OwnerGroupUID, NodeUID: r.options.NodeUID, BootID: r.bootID, PublicKey: r.sessionSigner.PublicKey(),
				ReplicaID: group.plan.identity.ReplicaID, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession(),
				MetaReadIndex: proof.ReadIndex, DefinitionRevision: topology.Definition.Revision, PolicyDigest: rollout.PolicyDigest}
			observation, err = r.sessionSigner.SignPolicyObservation(observation)
			if err != nil {
				return err
			}
			request := raftplane.ControlRequest{Kind: raftplane.ControlRecordPolicyObservation, Observation: &meta.RecordPolicyObservationInput{ActionID: rollout.ActionID, Observation: observation}}
			command, err = r.securityControlCommand(request)
			if err != nil {
				return err
			}
			if err := r.cachePendingPolicyCommand(key, command); err != nil {
				return err
			}
		}
		attempted[key] = struct{}{}
		r.submitCachedPolicyCommand(ctx, key, command)
	}
	return nil
}

func (r *Runtime) prunePendingPolicyCommands(records []meta.PolicyRolloutRecord) {
	active := make(map[string]struct{})
	for _, record := range records {
		for _, target := range record.Targets {
			if target.Observation == nil {
				active[string(record.ActionID)+"\x00"+string(target.PartitionUID)] = struct{}{}
			}
		}
	}
	r.resourceMu.Lock()
	for key := range r.pendingPolicyCommands {
		base := strings.TrimPrefix(key, terminalPolicyCommandPrefix)
		if _, ok := active[base]; !ok {
			delete(r.pendingPolicyCommands, key)
		}
	}
	r.resourceMu.Unlock()
}

func policyCommandKey(actionID meta.ActionID, partitionUID queue.PartitionUID) string {
	return string(actionID) + "\x00" + string(partitionUID)
}

func (r *Runtime) cachedPolicyCommand(key string) (meta.Command, bool) {
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	command, ok := r.pendingPolicyCommands[key]
	return command.Clone(), ok
}

func (r *Runtime) policyCommandTerminal(key string) bool {
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	_, ok := r.pendingPolicyCommands[terminalPolicyCommandPrefix+key]
	return ok
}

func (r *Runtime) submitCachedPolicyCommand(ctx context.Context, key string, command meta.Command) {
	result, err := r.submitPolicyCommand(ctx, command)
	if err != nil {
		// 保留原Action和签名；D下一次只查询原动作，固定节点沿既有控制规则收敛。
		return
	}
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	switch result.Code {
	case meta.CodeApplied, meta.CodeAlreadyApplied:
		delete(r.pendingPolicyCommands, key)
		delete(r.pendingPolicyCommands, terminalPolicyCommandPrefix+key)
	case meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState:
		// 已确定的业务拒绝保留原命令作终态标记，避免每轮生成新Action反复写审计。
		delete(r.pendingPolicyCommands, key)
		r.pendingPolicyCommands[terminalPolicyCommandPrefix+key] = command.Clone()
	}
}

// D的策略观察在首次网络发送前持久化；后续调度只查原动作，不重发UNKNOWN。
func (r *Runtime) submitPolicyCommand(ctx context.Context, command meta.Command) (meta.Result, error) {
	if localMetaReplica(r.options) == 0 {
		entries, err := r.loadDataServiceJournal()
		if err != nil {
			return meta.Result{}, err
		}
		for _, entry := range entries {
			if entry.Command.Admin.ActionID != command.Admin.ActionID {
				continue
			}
			original, err := meta.AdminFingerprint(entry.Command)
			attempt, other := meta.AdminFingerprint(command)
			if err != nil || other != nil || original != attempt {
				return meta.Result{}, errors.New("策略原动作指纹冲突")
			}
			operation, err := r.ResolveDataServiceOperation(ctx, command.Admin.ActionID)
			if err != nil {
				return meta.Result{}, err
			}
			if operation.Result == nil {
				return meta.Result{}, metaraft.ErrUnknown
			}
			return *operation.Result, nil
		}
	}
	input := command.RecordPolicyObservation
	return r.proposeTypedControl(ctx, raftplane.ControlRecordPolicyObservation, raftplane.ControlRequest{Nonce: policyControlNonce(input.Observation), Observation: input})
}

func (r *Runtime) validateCachedPolicyCommand(command meta.Command, rollout meta.PolicyRolloutRecord, partitionUID queue.PartitionUID, owner queue.OwnerGroupUID) error {
	input := command.RecordPolicyObservation
	if command.Kind != meta.CmdRecordPolicyObservation || command.ClusterUID != r.options.ClusterUID || command.MetaGroupUID != r.options.MetaGroupUID || input == nil || input.ActionID != rollout.ActionID {
		return errors.New("缓存的策略观察命令与工作流不匹配")
	}
	observation := input.Observation
	if observation.ClusterUID != r.options.ClusterUID || observation.QueueUID != rollout.QueueUID || observation.PartitionUID != partitionUID || observation.OwnerGroupUID != owner ||
		observation.NodeUID != r.options.NodeUID || observation.BootID != r.bootID || observation.PublicKey != r.sessionSigner.PublicKey() ||
		observation.DefinitionRevision != rollout.DefinitionRevision || observation.PolicyDigest != rollout.PolicyDigest || observation.MetaReadIndex < rollout.CommitPosition.Index {
		return errors.New("缓存的签名策略观察未覆盖原工作流目标")
	}
	if err := command.Validate(); err != nil {
		return err
	}
	canonical, err := r.securityControlCommand(raftplane.ControlRequest{Kind: raftplane.ControlRecordPolicyObservation, Observation: input})
	if err != nil {
		return err
	}
	cachedFingerprint, err := meta.SecurityFingerprint(command)
	if err != nil {
		return err
	}
	canonicalFingerprint, err := meta.SecurityFingerprint(canonical)
	if err != nil || cachedFingerprint != canonicalFingerprint {
		return errors.New("缓存的策略观察命令不符合当前Meta控制规范")
	}
	return nil
}

func (r *Runtime) cachePendingPolicyCommand(key string, command meta.Command) error {
	encoded, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if len(encoded) == 0 || len(encoded) > maxCachedSecurityCommand {
		return errors.New("策略观察命令超过内存缓存预算")
	}
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	if _, exists := r.pendingPolicyCommands[key]; !exists && len(r.pendingPolicyCommands) >= maxPendingPolicyCommands {
		return errors.New("待定策略观察命令达到内存缓存上限")
	}
	r.pendingPolicyCommands[key] = command.Clone()
	return nil
}

func rolloutMatchesTopology(rollout meta.PolicyRolloutRecord, topology metastore.QueueTopology) bool {
	if rollout.QueueUID != topology.Definition.UID || len(rollout.Targets) != len(topology.Partitions) {
		return false
	}
	for i, part := range topology.Partitions {
		target := rollout.Targets[i]
		if target.PartitionUID != part.UID || target.OwnerGroupUID != part.OwnerGroupUID {
			return false
		}
	}
	return true
}

func policyControlNonce(o meta.PolicyObservation) [16]byte {
	d := sha256.Sum256(append([]byte("rivetmq.policy.control-nonce/v1"), meta.PolicyObservationSigningBytes(o)...))
	var nonce [16]byte
	copy(nonce[:], d[:16])
	if nonce == ([16]byte{}) {
		nonce[15] = 1
	}
	return nonce
}

func pendingRolloutFor(records map[string]meta.PolicyRolloutRecord, topology metastore.QueueTopology, partitionUID queue.PartitionUID, owner queue.OwnerGroupUID) (meta.PolicyRolloutRecord, bool) {
	var selected meta.PolicyRolloutRecord
	found := false
	digest := policySnapshotDigest(topology.Definition.Policy)
	for _, record := range records {
		if record.QueueUID != topology.Definition.UID || record.DefinitionRevision != topology.Definition.Revision || record.PolicyDigest != digest || !rolloutMatchesTopology(record, topology) {
			continue
		}
		for _, target := range record.Targets {
			if target.PartitionUID == partitionUID && target.OwnerGroupUID == owner && target.Observation == nil {
				if !found || record.ActionID < selected.ActionID {
					selected, found = record, true
				}
				break
			}
		}
	}
	return selected, found
}

func policySnapshotDigest(policy queue.TaskPolicySnapshot) [32]byte {
	h := sha256.New()
	writeText := func(s string) { writeU64(h, uint64(len(s))); _, _ = h.Write([]byte(s)) }
	writeText("rivetmq.queue.policy.v1")
	writeU64(h, policy.PolicyVersion)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], policy.MaxDeliveryAttempts)
	_, _ = h.Write(b[:])
	writeU64(h, uint64(policy.LeaseDuration))
	writeText(policy.RetryAlgorithm)
	writeU64(h, uint64(policy.RetryBaseDelay))
	binary.BigEndian.PutUint32(b[:], policy.RetryMultiplier)
	_, _ = h.Write(b[:])
	writeU64(h, uint64(policy.RetryMaxDelay))
	writeU64(h, uint64(policy.TerminalResultRetention))
	writeU64(h, uint64(policy.RedriveCooldown))
	binary.BigEndian.PutUint32(b[:], policy.MaxMessageBytes)
	_, _ = h.Write(b[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func writeU64(h hash.Hash, v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	_, _ = h.Write(b[:])
}

func fmtUint(v uint64) string { return strconv.FormatUint(v, 10) }

var _ context.Context
