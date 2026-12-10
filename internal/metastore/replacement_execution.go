package metastore

import (
	"bytes"
	"errors"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

// ReplicaCutoverView 将正式放置与已提交的 Switched 报告和原始意图一并返回。
type ReplicaCutoverView struct {
	Intent    meta.ReplicaReplacementRecord
	Execution meta.ReplacementExecution
	OldNode   meta.NodeRecord
}

func (c ReplicaCutoverView) Clone() ReplicaCutoverView {
	return ReplicaCutoverView{Intent: c.Intent.Clone(), Execution: c.Execution.Clone(), OldNode: c.OldNode.Clone()}
}

func (c ReplicaCutoverView) Validate(part meta.PartitionDefinition, genesis meta.DataGenesisOrigin) error {
	e, r := c.Execution, c.Intent
	if e.Validate() != nil || e.Evidence.Request.Phase != queue.ReplicaMembershipSwitched || !e.MatchesIntent(r, genesis) || part.UID != r.PartitionUID || part.QueueUID != r.QueueUID || part.OwnerGroupUID != r.OwnerGroupUID || part.PlacementEpoch != r.TargetPlacementEpoch || part.State != meta.PartitionActive || !slices.Equal(part.Replicas, r.TargetReplicas) {
		return errors.New("已切换放置缺少同一原意图的稳定配置证明")
	}
	return nil
}

func executionKey(id meta.ActionID, phase queue.ReplicaMembershipPhase) []byte {
	return append([]byte(id), 0, byte(phase))
}

const replicaFencedPhase = queue.ReplicaMembershipSwitched + 1

func (v *boltReadView) ReplacementFenced(id meta.ActionID) (meta.ReplacementExecution, bool) {
	var e meta.ReplacementExecution
	found, err := readStateValue(v.tx.Bucket(bucketReplacementExecutions), executionKey(id, replicaFencedPhase), &e)
	if err != nil {
		v.setError(err)
		return meta.ReplacementExecution{}, false
	}
	return e, found
}

func (v *boltReadView) ReplacementExecution(id meta.ActionID) (meta.ReplacementExecution, bool) {
	for phase := queue.ReplicaMembershipSwitched; phase >= queue.ReplicaMembershipLearner; phase-- {
		var e meta.ReplacementExecution
		found, err := readStateValue(v.tx.Bucket(bucketReplacementExecutions), executionKey(id, phase), &e)
		if err != nil {
			v.setError(err)
			return meta.ReplacementExecution{}, false
		}
		if found {
			return e, true
		}
	}
	return meta.ReplacementExecution{}, false
}

func (v *boltReadView) ReplacementGenesis(r meta.ReplicaReplacementRecord) (meta.DataGenesisOrigin, bool) {
	c, ok := v.Creation(r.QueueUID)
	if !ok {
		return meta.DataGenesisOrigin{}, false
	}
	scope := logcodec.Scope{ClusterUID: string(r.ClusterUID), QueueUID: r.QueueUID, PartitionUID: r.PartitionUID, OwnerGroupUID: r.OwnerGroupUID}
	g, _, err := readDataGenesis(v.tx, scope, c.AttemptID)
	if err != nil {
		v.setError(err)
		return meta.DataGenesisOrigin{}, false
	}
	return g, true
}

func validateReplacementExecutionState(tx *bolt.Tx, state meta.StateMeta) error {
	v := &boltReadView{tx: tx, meta: state}
	var previous meta.ReplacementExecution
	cutovers := tx.Bucket(bucketReplicaCutovers)
	switchedCount := 0
	err := tx.Bucket(bucketReplacementExecutions).ForEach(func(key, value []byte) error {
		var e meta.ReplacementExecution
		if err := decodeState(value, &e); err != nil {
			return err
		}
		if receipt := e.Evidence.Fenced; receipt != nil {
			intent, ok := v.ReplicaReplacement(receipt.ActionID)
			switched, active := v.ReplacementExecution(receipt.ActionID)
			if !ok || !active || switched.Evidence.Report.Record.Phase != queue.ReplicaMembershipSwitched || e.Validate() != nil || e.Position.Compare(state.AppliedPosition) > 0 || !receipt.Matches(intent, switched) || !bytes.Equal(key, executionKey(receipt.ActionID, replicaFencedPhase)) {
				return errors.Join(v.Error(), errors.New("旧副本封口历史不匹配原切换"))
			}
			return nil
		}
		r := e.Evidence.Report.Record
		id := meta.ActionID(r.Plan.OperationID)
		intent, ok := v.ReplicaReplacement(id)
		if !ok || e.Validate() != nil || e.Position.Compare(state.AppliedPosition) > 0 || !bytes.Equal(key, executionKey(id, r.Phase)) {
			return errors.Join(v.Error(), errors.New("副本执行证据与键、范围或位置不匹配"))
		}
		g, ok := v.ReplacementGenesis(intent)
		if !ok || !e.MatchesIntent(intent, g) {
			return errors.Join(v.Error(), errors.New("副本执行证据与意图或 Genesis 不匹配"))
		}
		if r.Phase == queue.ReplicaMembershipSwitched {
			if !bytes.Equal(cutovers.Get(replicaCutoverKey(intent.PartitionUID, intent.TargetPlacementEpoch)), []byte(id)) {
				return errors.New("持久切换缺少准确的历史位置索引")
			}
			switchedCount++
		}
		old := previous.Evidence.Report.Record
		if old.Plan.OperationID == string(id) && (e.Position.Compare(previous.Position) <= 0 || r.Plan != old.Plan || r.Prepared != old.Prepared || r.Learner != old.Learner || old.Joint.Index != 0 && r.Joint != old.Joint) {
			return errors.New("副本执行历史位置或持久配置链回退")
		}
		previous = e
		return nil
	})
	if err != nil {
		return err
	}
	cursor := cutovers.Cursor()
	for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
		switchedCount--
	}
	if switchedCount != 0 {
		return errors.New("副本切换位置索引含无来源条目")
	}
	return nil
}

func validateReplacementExecutionMutation(v *boltReadView, b meta.MutationBatch) error {
	e := b.ReplacementExecution
	if e == nil {
		return nil
	}
	p := e.Evidence.Request.Plan
	if receipt := e.Evidence.Fenced; receipt != nil {
		p.SourceTarget.ClusterUID = string(receipt.Claim.ClusterUID)
		p.SourceTarget.MetaGroupUID = string(receipt.Claim.MetaGroupUID)
	}
	cmd := meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: meta.ClusterUID(p.SourceTarget.ClusterUID), MetaGroupUID: meta.MetaGroupUID(p.SourceTarget.MetaGroupUID), AdvanceReplicaReplacement: &e.Evidence}
	candidate, result, err := meta.Reduce(v, cmd, meta.ApplyContext{ClusterUID: cmd.ClusterUID, MetaGroupUID: cmd.MetaGroupUID, Position: e.Position})
	if err != nil || v.Error() != nil || result.Code != meta.CodeApplied || !reflect.DeepEqual(candidate, b) {
		return errors.Join(err, v.Error(), errors.New("候选副本执行与事务前态不符"))
	}
	return nil
}

func writeReplacementExecution(tx *bolt.Tx, e meta.ReplacementExecution) error {
	if f := e.Evidence.Fenced; f != nil {
		b := tx.Bucket(bucketReplacementExecutions)
		k := executionKey(f.ActionID, replicaFencedPhase)
		if b.Get(k) != nil {
			return errors.New("旧副本封口已持久化")
		}
		if err := putStateValue(b, k, e); err != nil {
			return err
		}
		var intent meta.ReplicaReplacementRecord
		found, err := readStateValue(tx.Bucket(bucketReplicaReplacements), []byte(f.ActionID), &intent)
		active := tx.Bucket(bucketActiveReplicaReplacements)
		if err != nil || !found || !bytes.Equal(active.Get([]byte(intent.PartitionUID)), []byte(f.ActionID)) {
			return errors.Join(err, errors.New("封口缺少准确的活动操作"))
		}
		return active.Delete([]byte(intent.PartitionUID))
	}
	r := e.Evidence.Report.Record
	p := r.Plan
	k := executionKey(meta.ActionID(p.OperationID), r.Phase)
	bucket := tx.Bucket(bucketReplacementExecutions)
	if bucket.Get(k) != nil {
		return errors.New("副本执行阶段重复写入")
	}
	if err := putStateValue(bucket, k, e); err != nil {
		return err
	}
	if r.Phase != queue.ReplicaMembershipSwitched {
		return nil
	}
	var part meta.PartitionDefinition
	found, err := readStateValue(tx.Bucket(bucketPartitions), []byte(p.SourceTarget.PartitionUID), &part)
	if err != nil || !found {
		return errors.Join(err, errors.New("切换前缺少原分区"))
	}
	part.PlacementEpoch = p.TargetTarget.PlacementEpoch
	part.Replicas = make([]meta.ReplicaPlacement, len(p.Target))
	for i, m := range p.Target {
		part.Replicas[i] = meta.ReplicaPlacement{NodeUID: meta.NodeUID(m.NodeUID), ReplicaID: m.ReplicaID}
	}
	if err := putStateValue(tx.Bucket(bucketPartitions), []byte(part.UID), part); err != nil {
		return err
	}
	index := tx.Bucket(bucketReplicaParts)
	if err := index.Delete(encodeReplicaID(p.OldReplicaID)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketReplicaCutoverHead).Put([]byte(part.UID), []byte(p.OperationID)); err != nil {
		return err
	}
	cutovers := tx.Bucket(bucketReplicaCutovers)
	key := replicaCutoverKey(part.UID, part.PlacementEpoch)
	if cutovers.Get(key) != nil {
		return errors.New("成员切换历史位置已存在")
	}
	if err := cutovers.Put(key, []byte(p.OperationID)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketReplicaBirths).Put(encodeReplicaID(p.NewReplicaID), []byte(p.OperationID)); err != nil {
		return err
	}
	return index.Put(encodeReplicaID(p.NewReplicaID), []byte(part.UID))
}

func readCurrentCutover(v *boltReadView, part meta.PartitionDefinition) (ReplicaCutoverView, bool, error) {
	id := v.tx.Bucket(bucketReplicaCutoverHead).Get([]byte(part.UID))
	if id == nil {
		return ReplicaCutoverView{}, false, nil
	}
	e, found := v.ReplacementExecution(meta.ActionID(id))
	if !found || e.Evidence.Request.Phase != queue.ReplicaMembershipSwitched {
		return ReplicaCutoverView{}, false, v.Error()
	}
	r, ok := v.ReplicaReplacement(meta.ActionID(id))
	if !ok {
		return ReplicaCutoverView{}, false, errors.Join(v.Error(), errors.New("切换执行缺少意图"))
	}
	g, ok := v.ReplacementGenesis(r)
	if !ok {
		return ReplicaCutoverView{}, false, errors.Join(v.Error(), errors.New("切换执行缺少 Genesis"))
	}
	old, exists := v.Node(r.OldNodeUID)
	if !exists || old.Validate() != nil {
		return ReplicaCutoverView{}, false, errors.Join(v.Error(), errors.New("切换缺少旧目录身份"))
	}
	c := ReplicaCutoverView{Intent: r, Execution: e, OldNode: old}
	return c, true, c.Validate(part, g)
}
