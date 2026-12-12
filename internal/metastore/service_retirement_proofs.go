package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func retirementProofKey(id meta.ServiceInstanceID, index uint32) []byte {
	return binary.BigEndian.AppendUint32(serviceKey(id), index)
}

func replicaCutoverKey(partition queue.PartitionUID, epoch uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(partition), 0), epoch)
}

func (v *boltReadView) ServiceRetirementProgress(id meta.ServiceInstanceID) (meta.ServiceRetirementProgress, bool) {
	var p meta.ServiceRetirementProgress
	found, err := readStateValue(v.tx.Bucket(bucketServiceRetirementProgress), serviceKey(id), &p)
	if err != nil || found && (p.Proven == 0 || p.Proven > 1024 || p.CompletedAt.Compare(v.meta.AppliedPosition) > 0) {
		v.setError(errors.Join(err, errors.New("退休进度格式无效")))
		return meta.ServiceRetirementProgress{}, false
	}
	if !found {
		if r, ok := v.ServiceRetirement(id); ok && len(r.Targets) == 0 {
			// 该原子接管事务冻结经审计核对的空根；它本身就是整个退休证据。
			return meta.ServiceRetirementProgress{CompletedAt: r.Successor.Position}, true
		}
	}
	return p, found
}

func (v *boltReadView) ServiceRetirementProof(id meta.ServiceInstanceID, index uint32) (meta.ServiceRetirementWrite, bool) {
	var w meta.ServiceRetirementWrite
	found, err := readStateValue(v.tx.Bucket(bucketServiceRetirementProofs), retirementProofKey(id, index), &w)
	if err != nil || found && (w.TargetIndex != index || w.Evidence.Control.Subject.Instance != id || w.Validate() != nil || w.Position.Compare(v.meta.AppliedPosition) > 0) {
		v.setError(errors.Join(err, errors.New("退休证据键或内容无效")))
		return meta.ServiceRetirementWrite{}, false
	}
	return w, found
}

func (v *boltReadView) retirementCutover(partition queue.PartitionUID, epoch uint64) (meta.ReplacementExecution, bool, error) {
	var e meta.ReplacementExecution
	name := v.tx.Bucket(bucketReplicaCutovers).Get(replicaCutoverKey(partition, epoch))
	if name == nil {
		return e, false, nil
	}
	id := meta.ActionID(name)
	found, err := readStateValue(v.tx.Bucket(bucketReplacementExecutions), executionKey(id, queue.ReplicaMembershipSwitched), &e)
	p := e.Evidence.Request.Plan
	if err != nil || !found || e.Evidence.Fenced != nil || e.Evidence.Report.Record.Phase != queue.ReplicaMembershipSwitched || p.OperationID != string(id) || p.TargetTarget.PartitionUID != partition || p.TargetTarget.PlacementEpoch != epoch {
		return meta.ReplacementExecution{}, false, errors.Join(err, errors.New("退休目标配置索引缺少原切换证据"))
	}
	return e, true, nil
}

// retirementPlacement 沿相邻已提交 Switched 记录追溯原授权位置，返回观察所用的原生 voters 和同一 Data 日志内的最后切换水位。
func (v *boltReadView) retirementPlacement(c meta.ServiceRetirementControl, at queue.Position) ([]meta.ReplicaPlacement, queue.Position, error) {
	part, found := v.Partition(c.Target.PartitionUID)
	if !found || c.Target.PlacementEpoch > part.PlacementEpoch || part.OwnerGroupUID != c.Target.OwnerGroupUID || part.QueueUID != c.Target.QueueUID {
		return nil, queue.Position{}, v.Error()
	}
	if c.Target.PlacementEpoch < part.PlacementEpoch {
		next, exists, err := v.retirementCutover(part.UID, c.Target.PlacementEpoch+1)
		if err != nil || !exists || next.Position.Compare(at) <= 0 {
			return nil, queue.Position{}, err
		}
	}
	var replicas []meta.ReplicaPlacement
	var floor, nextPrepared, nextMeta queue.Position
	target := c.Target
	for {
		e, exists, err := v.retirementCutover(target.PartitionUID, target.PlacementEpoch)
		if err != nil {
			return nil, queue.Position{}, err
		}
		if !exists {
			// 当前状态可能已经换过成员，Genesis 必须从原始就绪回执重建。
			creation, ok := v.Creation(target.QueueUID)
			if !ok || target != c.OriginalTarget {
				return nil, queue.Position{}, v.Error()
			}
			scope := logcodec.Scope{ClusterUID: target.ClusterUID, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID}
			genesis, _, err := readDataGenesis(v.tx, scope, creation.AttemptID)
			if err != nil || genesis.PlacementEpoch != target.PlacementEpoch || nextPrepared.Index != 0 && genesis.Position.Compare(nextPrepared) >= 0 {
				return nil, queue.Position{}, err
			}
			original := meta.PartitionDefinition{UID: target.PartitionUID, QueueUID: target.QueueUID, OwnerGroupUID: target.OwnerGroupUID, PlacementEpoch: target.PlacementEpoch, State: meta.PartitionActive, Replicas: genesis.Replicas}
			digest, err := meta.ServiceTargetPlacementDigest(original)
			if err != nil || digest != target.PlacementDigest {
				return nil, queue.Position{}, err
			}
			if replicas == nil {
				replicas = genesis.Replicas
			}
			return replicas, floor, nil
		}
		r := e.Evidence.Report.Record
		if r.Plan.TargetTarget != target || e.Position.Compare(at) >= 0 ||
			nextPrepared.Index != 0 && r.Switched.Compare(nextPrepared) >= 0 || nextMeta.Index != 0 && e.Position.Compare(nextMeta) >= 0 {
			return nil, queue.Position{}, nil
		}
		if replicas == nil {
			floor = r.Switched
			for _, m := range r.Plan.Target {
				replicas = append(replicas, meta.ReplicaPlacement{NodeUID: meta.NodeUID(m.NodeUID), ReplicaID: m.ReplicaID})
			}
		}
		if target == c.OriginalTarget {
			return replicas, floor, nil
		}
		if target.PlacementEpoch <= c.OriginalTarget.PlacementEpoch {
			return nil, queue.Position{}, nil
		}
		nextPrepared, nextMeta = r.Prepared, r.Plan.MetaPosition
		target = r.Plan.SourceTarget
	}
}

func (v *boltReadView) ValidateServiceRetirementPlacement(e meta.ServiceRetirementEvidence, at queue.Position) (bool, error) {
	replicas, floor, err := v.retirementPlacement(e.Control, at)
	if err != nil || len(replicas) == 0 || e.MembershipPosition != floor || floor.Index > e.ReadIndex {
		return false, err
	}
	return retirementConfigurationMatches(e, replicas)
}

func retirementConfigurationMatches(e meta.ServiceRetirementEvidence, replicas []meta.ReplicaPlacement) (bool, error) {
	voters := make([]uint64, 0, len(replicas))
	owner := false
	for _, r := range replicas {
		voters = append(voters, r.ReplicaID)
		owner = owner || (r.NodeUID == e.Control.Owner && r.ReplicaID == e.Control.ReplicaID)
	}
	slices.Sort(voters)
	digest, err := meta.ServiceTargetConfigurationDigest(voters)
	return owner && digest == e.ConfigurationDigest, err
}

func validateServiceRetirementMutation(v *boltReadView, b meta.MutationBatch) error {
	w := b.ServiceRetirement
	if w == nil {
		return nil
	}
	cmd := meta.Command{Kind: meta.CmdRecordServiceRetirement, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, RecordServiceRetirement: &w.Evidence}
	candidate, result, err := meta.Reduce(v, cmd, meta.ApplyContext{ClusterUID: cmd.ClusterUID, MetaGroupUID: cmd.MetaGroupUID, Position: w.Position})
	if err != nil || v.Error() != nil || result.Code != meta.CodeApplied || !reflect.DeepEqual(candidate, b) {
		return errors.Join(err, v.Error(), errors.New("候选退休变化与事务前态不符"))
	}
	return nil
}

func writeServiceRetirementProof(tx *bolt.Tx, w meta.ServiceRetirementWrite) error {
	id := w.Evidence.Control.Subject.Instance
	proofs := tx.Bucket(bucketServiceRetirementProofs)
	key := retirementProofKey(id, w.TargetIndex)
	if proofs.Get(key) != nil {
		return errors.New("退休目标已持久化证明")
	}
	if err := putStateValue(proofs, key, w); err != nil {
		return err
	}
	if w.Progress.CompletedAt.Index != 0 {
		pending := tx.Bucket(bucketPendingServiceRetirements)
		if !bytes.Equal(pending.Get(serviceKey(id)), w.Evidence.Control.RetirementDigest[:]) {
			return errors.New("退休完成缺少准确的待收敛原索引")
		}
		if err := pending.Delete(serviceKey(id)); err != nil {
			return err
		}
	}
	return putStateValue(tx.Bucket(bucketServiceRetirementProgress), serviceKey(id), w.Progress)
}

func (p validationProgress) validateServiceRetirementProofHistory(tx *bolt.Tx, logical meta.StateMeta, peers []Peer) error {
	v := &boltReadView{tx: tx, meta: logical}
	proofs := tx.Bucket(bucketServiceRetirementProofs)
	progress := tx.Bucket(bucketServiceRetirementProgress)
	proofCount := 0
	if err := p.forEach(progress, func(k, raw []byte) error {
		id, err := serviceKeyFromBytes(k)
		r, found := v.ServiceRetirement(id)
		var p meta.ServiceRetirementProgress
		if err != nil || !found || len(r.Targets) == 0 || len(raw) > 256 || decodeState(raw, &p) != nil || p.Proven == 0 || p.Proven > uint32(len(r.Targets)) {
			return errors.Join(err, v.Error(), errors.New("退休进度缺有效原始闭包"))
		}
		var positions [1024]queue.Position
		c := proofs.Cursor()
		count := uint32(0)
		for key, value := c.Seek(k); key != nil && bytes.HasPrefix(key, k); key, value = c.Next() {
			var w meta.ServiceRetirementWrite
			if len(key) != len(k)+4 || len(value) > 32<<10 || decodeState(value, &w) != nil || w.Validate() != nil ||
				w.TargetIndex != binary.BigEndian.Uint32(key[len(k):]) || !w.Evidence.Matches(r, w.TargetIndex) || w.Position.Compare(logical.AppliedPosition) > 0 ||
				w.Evidence.Control.BootstrapDigest != logical.BootstrapDigest || w.Progress.Proven > p.Proven || positions[w.Progress.Proven-1].Index != 0 ||
				(w.Progress.Proven == uint32(len(r.Targets))) != (w.Progress.CompletedAt.Index != 0) {
				return errors.New("退休证明的槽位、范围或完整计数无效")
			}
			if err := validateRetirementProofOrigin(v, w, peers); err != nil {
				return err
			}
			positions[w.Progress.Proven-1] = w.Position
			count++
		}
		previous := r.Successor.Position
		for _, position := range positions[:p.Proven] {
			if position.Compare(previous) <= 0 {
				return errors.New("退休证明未按提交顺序推进")
			}
			previous = position
		}
		var expectedCompletion queue.Position
		if count == uint32(len(r.Targets)) {
			expectedCompletion = previous
		}
		if count != p.Proven || p.CompletedAt != expectedCompletion {
			return errors.New("退休进度与实际目标证明不符")
		}
		proofCount += int(count)
		return nil
	}); err != nil {
		return err
	}
	cursor := proofs.Cursor()
	for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
		proofCount--
	}
	if proofCount != 0 {
		return errors.New("存在无退休进度的孤立证明")
	}
	if err := validatePendingServiceRetirements(v); err != nil {
		return err
	}
	return v.Error()
}

func validateRetirementProofOrigin(v *boltReadView, w meta.ServiceRetirementWrite, peers []Peer) error {
	e := w.Evidence
	for i, c := range []meta.ServiceClaim{e.Control.Marker, e.Control.Coordinator, e.Reporter} {
		l, exists := v.ServiceGrantLedger(c.Instance)
		if !exists || l.Claim != c || i != 0 && l.FrozenBy != (meta.ServiceClaim{}) && l.FrozenBy.Position.Compare(w.Position) <= 0 {
			return errors.Join(v.Error(), errors.New("退休报告身份缺少提交时的原始服务声明"))
		}
	}
	fixed := slices.ContainsFunc(peers, func(p Peer) bool { return p.NodeUID == e.Control.Coordinator.Instance.NodeUID })
	match, err := v.ValidateServiceRetirementPlacement(e, w.Position)
	if !fixed || !match || err != nil {
		return errors.Join(err, errors.New("退休回执未证明实际承载和连续配置"))
	}
	return nil
}

// Raw路径独立校对全部待收敛的固定引用，并保持已安装的每个用途回执。
func validateRetirementWorkflowCoverage(tx *bolt.Tx, writes []meta.EnforcementRecord, id meta.ServiceInstanceID, completion meta.ServiceRetirementCompletion) error {
	active, err := pendingEnforcements(tx)
	if err != nil {
		return err
	}
	heads := make(map[meta.ActionID]meta.EnforcementRecord, len(writes))
	for _, w := range writes {
		if _, duplicate := heads[w.ActionID]; duplicate {
			return errors.New("退休证据重复推进同一工作流")
		}
		heads[w.ActionID] = w
	}
	for _, current := range active {
		for i, target := range current.Targets {
			if target.Instance != id || target.InstallationComplete() || current.CommitPosition.Compare(completion.Position) >= 0 {
				continue
			}
			expected := current.Clone()
			expected.Revision++
			expected.Targets[i].Fenced = &completion
			if !reflect.DeepEqual(expected, heads[current.ActionID]) {
				return errors.New("退休只允许完整推进对应未完成引用")
			}
			delete(heads, current.ActionID)
			break
		}
	}
	if len(heads) != 0 {
		return errors.New("退休证据推进了不相关或已完成工作流")
	}
	return nil
}
