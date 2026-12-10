package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

// MembershipView 从当前 bbolt 事务读取并验证替换意图及其活动索引。
func (v *boltReadView) ReplicaReplacement(action meta.ActionID) (meta.ReplicaReplacementRecord, bool) {
	record, found, err := readReplicaReplacement(v.tx, v.meta, action)
	if err != nil {
		v.setError(err)
		return meta.ReplicaReplacementRecord{}, false
	}
	return record, found
}

func (v *boltReadView) ActiveReplicaReplacement(partition queue.PartitionUID) (meta.ReplicaReplacementRecord, bool) {
	bucket := v.tx.Bucket(bucketActiveReplicaReplacements)
	if bucket == nil {
		v.setError(errors.New("active_replica_replacements bucket 缺失"))
		return meta.ReplicaReplacementRecord{}, false
	}
	action := bucket.Get([]byte(partition))
	if action == nil {
		return meta.ReplicaReplacementRecord{}, false
	}
	record := v.readReplacement(meta.ActionID(string(action)))
	if v.Error() != nil || record.PartitionUID != partition {
		if v.Error() == nil {
			v.setError(errors.New("active replacement 索引指向不同 Partition"))
		}
		return meta.ReplicaReplacementRecord{}, false
	}
	return record, true
}

func (v *boltReadView) ReplicaReplacementCount() (uint64, error) {
	bucket := v.tx.Bucket(bucketActiveReplicaReplacements)
	if bucket == nil {
		return 0, errors.New("replica_replacements bucket 缺失")
	}
	count := uint64(0)
	if err := bucket.ForEach(func(_, _ []byte) error { count++; return nil }); err != nil {
		return 0, err
	}
	if count > 1024 {
		return count, errors.New("replacement record 数量超过上限")
	}
	return count, nil
}

func (v *boltReadView) readReplacement(action meta.ActionID) meta.ReplicaReplacementRecord {
	record, found, err := readReplicaReplacement(v.tx, v.meta, action)
	if err != nil {
		v.setError(err)
		return meta.ReplicaReplacementRecord{}
	}
	if !found {
		return meta.ReplicaReplacementRecord{}
	}
	return record
}

func readReplicaReplacement(tx *bolt.Tx, logical meta.StateMeta, action meta.ActionID) (meta.ReplicaReplacementRecord, bool, error) {
	var record meta.ReplicaReplacementRecord
	found, err := readStateValue(tx.Bucket(bucketReplicaReplacements), []byte(action), &record)
	if err != nil {
		return meta.ReplicaReplacementRecord{}, false, err
	}
	if found && (record.ActionID != action || record.Validate() != nil || record.CommitPosition.Index > logical.AppliedPosition.Index || record.ClusterUID != logical.ClusterUID || record.MetaGroupUID != logical.MetaGroupUID) {
		return meta.ReplicaReplacementRecord{}, false, errors.New("replacement key、对象、scope 或 commit position 无效")
	}
	return record.Clone(), found, nil
}

func readActiveReplicaReplacement(tx *bolt.Tx, logical meta.StateMeta, partition queue.PartitionUID) (meta.ReplicaReplacementRecord, bool, error) {
	bucket := tx.Bucket(bucketActiveReplicaReplacements)
	if bucket == nil {
		return meta.ReplicaReplacementRecord{}, false, errors.New("active_replica_replacements bucket 缺失")
	}
	action := bucket.Get([]byte(partition))
	if action == nil {
		return meta.ReplicaReplacementRecord{}, false, nil
	}
	record, found, err := readReplicaReplacement(tx, logical, meta.ActionID(string(action)))
	if err != nil {
		return meta.ReplicaReplacementRecord{}, false, err
	}
	if !found || record.PartitionUID != partition || record.Status != meta.ReplicaReplacementPlanned {
		return meta.ReplicaReplacementRecord{}, false, errors.New("active replacement 索引指向错误或缺失记录")
	}
	return record, true, nil
}

func readPendingReplicaReplacementPage(tx *bolt.Tx, logical meta.StateMeta, limit uint32, cursor *ReplacementCursor) (*ReplicaReplacementPage, error) {
	if limit == 0 || limit > 128 {
		return nil, errors.New("replacement page limit 必须在 1..128")
	}
	if cursor != nil && (cursor.Kind != QueryPendingReplicaReplacements || cursor.AppliedIndex != logical.AppliedPosition.Index || cursor.LastActionID == "") {
		return nil, ErrStaleWorkflowCursor
	}
	bucket := tx.Bucket(bucketActiveReplicaReplacements)
	if bucket == nil {
		return nil, errors.New("活动替换 bucket 缺失")
	}
	ids := make([]meta.ActionID, 0)
	if err := bucket.ForEach(func(part, action []byte) error {
		r, found, err := readReplicaReplacement(tx, logical, meta.ActionID(action))
		if err != nil || !found || string(r.PartitionUID) != string(part) || len(ids) >= MaxNodeReplacementWork {
			return errors.Join(err, errors.New("活动替换索引无效或超过容量"))
		}
		ids = append(ids, r.ActionID)
		return nil
	}); err != nil {
		return nil, err
	}
	slices.Sort(ids)
	offset := 0
	if cursor != nil {
		i, ok := slices.BinarySearch(ids, cursor.LastActionID)
		if !ok {
			return nil, ErrStaleWorkflowCursor
		}
		offset = i + 1
	}
	end := min(offset+int(limit), len(ids))
	page := &ReplicaReplacementPage{AppliedIndex: logical.AppliedPosition.Index, Records: make([]meta.ReplicaReplacementRecord, 0, end-offset)}
	for _, id := range ids[offset:end] {
		r, _, err := readReplicaReplacement(tx, logical, id)
		if err != nil {
			return nil, err
		}
		page.Records = append(page.Records, r)
	}
	more := end < len(ids)
	if more && len(page.Records) != 0 {
		last := page.Records[len(page.Records)-1].ActionID
		page.Next = &ReplacementCursor{Kind: QueryPendingReplicaReplacements, AppliedIndex: logical.AppliedPosition.Index, LastActionID: last}
	}
	return page, nil
}

func validateReplicaReplacementState(tx *bolt.Tx, logical meta.StateMeta, initialPeers []Peer) error {
	records := tx.Bucket(bucketReplicaReplacements)
	active := tx.Bucket(bucketActiveReplicaReplacements)
	if records == nil || active == nil {
		return errors.New("成员替换固定 bucket 缺失")
	}
	byPartition := make(map[queue.PartitionUID]meta.ActionID)
	targetIDs := make(map[uint64]meta.ActionID)
	heads := make(map[queue.PartitionUID]meta.ReplicaReplacementRecord)
	births := make(map[uint64]meta.ActionID)
	view := &boltReadView{tx: tx, meta: logical}
	cursor := records.Cursor()
	for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
		var record meta.ReplicaReplacementRecord
		if err := decodeState(value, &record); err != nil {
			return fmt.Errorf("replacement record 损坏: %w", err)
		}
		if err := record.Validate(); err != nil {
			return fmt.Errorf("replacement record 无效: %w", err)
		}
		if !bytes.Equal(key, []byte(record.ActionID)) || record.ClusterUID != logical.ClusterUID || record.MetaGroupUID != logical.MetaGroupUID || record.CommitPosition.Index <= logical.GenesisPosition.Index || record.CommitPosition.Index > logical.AppliedPosition.Index {
			return errors.New("replacement record key、scope 或 commit position 无效")
		}
		_, fenced := view.ReplacementFenced(record.ActionID)
		e, advanced := view.ReplacementExecution(record.ActionID)
		if err := view.Error(); err != nil {
			return err
		}
		if !fenced {
			if _, duplicate := byPartition[record.PartitionUID]; duplicate {
				return errors.New("同一分区存在多个活动替换")
			}
			byPartition[record.PartitionUID] = record.ActionID
		}
		if advanced && e.Evidence.Request.Phase == queue.ReplicaMembershipSwitched {
			births[record.TargetReplicaID] = record.ActionID
			head := heads[record.PartitionUID]
			if head.TargetPlacementEpoch == record.TargetPlacementEpoch {
				return errors.New("同一分区和代次存在两个切换")
			}
			if head.TargetPlacementEpoch < record.TargetPlacementEpoch {
				heads[record.PartitionUID] = record
			}
		}
		if previous, duplicate := targetIDs[record.TargetReplicaID]; duplicate {
			return fmt.Errorf("多个 replacement record 复用 target ReplicaID，first action=%s", previous)
		}
		targetIDs[record.TargetReplicaID] = record.ActionID
		if len(byPartition) > 1024 {
			return errors.New("活动 replacement 数量超过固定上限")
		}
		for _, peer := range initialPeers {
			if record.TargetReplicaID == peer.ReplicaID {
				return errors.New("replacement target ReplicaID 与固定 Meta 身份冲突")
			}
		}
		if err := validateStoredReplicaReplacement(tx, logical, record); err != nil {
			return err
		}
	}
	// 游标同时反映本写事务尚未提交的索引，页统计不能替代当前事务视图。
	activeCount := 0
	activeCursor := active.Cursor()
	for partition, action := activeCursor.First(); partition != nil; partition, action = activeCursor.Next() {
		activeCount++
		want, exists := byPartition[queue.PartitionUID(string(partition))]
		if !exists || !bytes.Equal(action, []byte(want)) {
			return errors.New("active replacement 存在孤立或错误索引")
		}
	}
	if activeCount != len(byPartition) {
		return errors.New("active replacement 索引数量与记录数量不一致")
	}
	headCount := 0
	if err := tx.Bucket(bucketReplicaCutoverHead).ForEach(func(key, value []byte) error {
		headCount++
		if heads[queue.PartitionUID(key)].ActionID != meta.ActionID(value) {
			return errors.New("最新切换索引来源不匹配")
		}
		return nil
	}); err != nil {
		return err
	}
	if headCount != len(heads) {
		return errors.New("最新切换索引不完整")
	}
	if err := tx.Bucket(bucketReplicaBirths).ForEach(func(key, val []byte) error {
		if len(key) != 8 {
			return errors.New("副本出生索引键无效")
		}
		replica := binary.BigEndian.Uint64(key)
		if birth, ok := births[replica]; !ok || birth != meta.ActionID(val) {
			return errors.New("副本出生索引缺少原承载证明")
		}
		delete(births, replica)
		return nil
	}); err != nil {
		return err
	}
	if len(births) != 0 {
		return errors.New("副本出生索引不完整")
	}
	return nil
}

func validateStoredReplicaReplacement(tx *bolt.Tx, logical meta.StateMeta, record meta.ReplicaReplacementRecord) error {
	var queueDefinition meta.QueueDefinition
	found, err := readStateValue(tx.Bucket(bucketQueues), []byte(record.QueueUID), &queueDefinition)
	if err != nil || !found || queueDefinition.UID != record.QueueUID || queueDefinition.Validate() != nil || queueDefinition.RF != 3 {
		return errors.Join(err, errors.New("replacement source Queue 定义缺失或损坏"))
	}
	if !slices.Contains(queueDefinition.Partitions, record.PartitionUID) {
		return errors.New("replacement source Partition 不属于 Queue 定义")
	}
	for _, id := range []meta.UsedID{
		{Kind: meta.IDQueue, Value: string(record.QueueUID)},
		{Kind: meta.IDPartition, Value: string(record.PartitionUID)},
		{Kind: meta.IDOwnerGroup, Value: string(record.OwnerGroupUID)},
	} {
		if err := requireStoredUsedID(tx, id); err != nil {
			return err
		}
	}
	v := &boltReadView{tx: tx, meta: logical}
	e, advanced := v.ReplacementExecution(record.ActionID)
	if err := v.Error(); err != nil {
		return err
	}
	cutover := advanced && e.Evidence.Request.Phase == queue.ReplicaMembershipSwitched
	_, fenced := v.ReplacementFenced(record.ActionID)
	if err := v.Error(); err != nil {
		return err
	}
	epoch, placements := record.SourcePlacementEpoch, record.SourceReplicas
	if cutover {
		epoch, placements = record.TargetPlacementEpoch, record.TargetReplicas
	}
	var partition meta.PartitionDefinition
	found, err = readStateValue(tx.Bucket(bucketPartitions), []byte(record.PartitionUID), &partition)
	if err != nil || !found || partition.ValidateFor(queueDefinition) != nil || partition.UID != record.PartitionUID || partition.QueueUID != record.QueueUID || partition.OwnerGroupUID != record.OwnerGroupUID || !fenced && (partition.PlacementEpoch != epoch || partition.State != meta.PartitionActive || !reflect.DeepEqual(partition.Replicas, placements)) || fenced && (!cutover || partition.PlacementEpoch < epoch || partition.PlacementEpoch == epoch && !reflect.DeepEqual(partition.Replicas, placements)) {
		return errors.Join(err, errors.New("replacement source Partition 与固定计划不兼容"))
	}
	ownerPartition := tx.Bucket(bucketOwnerPartitions).Get([]byte(record.OwnerGroupUID))
	if !bytes.Equal(ownerPartition, []byte(record.PartitionUID)) {
		return errors.New("replacement source OwnerGroup 反向索引不匹配")
	}
	for _, replica := range record.SourceReplicas {
		if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDNode, Value: string(replica.NodeUID)}); err != nil {
			return err
		}
		var sourceNode meta.NodeRecord
		found, err = readStateValue(tx.Bucket(bucketNodes), []byte(replica.NodeUID), &sourceNode)
		if err != nil || !found || sourceNode.UID != replica.NodeUID || sourceNode.Validate() != nil {
			return errors.Join(err, errors.New("replacement source NodeRecord 缺失或损坏"))
		}
		usedKey, encodeErr := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: fmt.Sprint(replica.ReplicaID)})
		expectedIndex := []byte(record.PartitionUID)
		if cutover && replica.ReplicaID == record.OldReplicaID {
			expectedIndex = nil
		}
		if encodeErr != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(usedKey), []byte{1}) || (!fenced || replica.ReplicaID == record.OldReplicaID) && !bytes.Equal(tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(replica.ReplicaID)), expectedIndex) {
			return errors.Join(encodeErr, errors.New("replacement source replica 永久 ID 或反向索引不匹配"))
		}
	}
	if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDNode, Value: string(record.TargetNodeUID)}); err != nil {
		return err
	}
	receipt, err := readActionReceipt(tx, record.ActionID)
	if err != nil || receipt == nil {
		return errors.Join(err, errors.New("replacement 缺少首次 ActionReceipt"))
	}
	if err := validateStoredAction(tx, logical, record.ActionID, *receipt); err != nil {
		return err
	}
	auditKey, _ := encodeAuditSequence(receipt.AuditSequence)
	var audit meta.AuditRecord
	found, err = readStateValue(tx.Bucket(bucketAudits), auditKey, &audit)
	if err != nil || !found {
		return errors.Join(err, errors.New("replacement 缺少首次 Audit"))
	}
	if audit.Kind != meta.CmdBeginReplicaReplacement || audit.Result.Code != meta.CodeApplied || audit.Context.ActionID != record.ActionID || audit.Position != record.CommitPosition || audit.AfterReplicaReplacement == nil || !reflect.DeepEqual(*audit.AfterReplicaReplacement, record) {
		return errors.New("replacement record 与首次 Audit 不一致")
	}
	if audit.Result.QueueUID != record.QueueUID || audit.Result.Revision != record.QueueRevision {
		return errors.New("replacement record 与首次 Audit result 不一致")
	}
	fingerprint, err := meta.AdminFingerprint(replicaReplacementCommandFromRecord(record, audit.Context))
	if err != nil || fingerprint != audit.Fingerprint || fingerprint != receipt.Fingerprint {
		return errors.Join(err, errors.New("replacement record 还原后的 fingerprint 与首次 Audit/Action 不一致"))
	}
	usedKey, err := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: fmt.Sprint(record.TargetReplicaID)})
	if err != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(usedKey), []byte{1}) {
		return errors.Join(err, errors.New("replacement 缺少 target ReplicaID 永久 reservation"))
	}
	var expectedIndex []byte
	if cutover {
		expectedIndex = []byte(record.PartitionUID)
	}
	if !fenced && !bytes.Equal(tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(record.TargetReplicaID)), expectedIndex) {
		return errors.New("PLANNED target ReplicaID 出现在当前 ReplicaPartition 反查")
	}
	return nil
}

func readActionReceipt(tx *bolt.Tx, action meta.ActionID) (*meta.ActionReceipt, error) {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(action), &receipt)
	if err != nil || !found {
		return nil, err
	}
	return &receipt, nil
}

func requireStoredUsedID(tx *bolt.Tx, id meta.UsedID) error {
	key, err := encodeUsedID(id)
	if err != nil {
		return err
	}
	if !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(key), []byte{1}) {
		return fmt.Errorf("replacement 前态缺少永久 %s identity", id.Kind)
	}
	return nil
}

func replicaReplacementCommandFromRecord(record meta.ReplicaReplacementRecord, admin meta.AdminContext) meta.Command {
	admin.ActionID = record.ActionID
	return meta.Command{
		Kind: meta.CmdBeginReplicaReplacement, ClusterUID: record.ClusterUID, MetaGroupUID: record.MetaGroupUID,
		Admin: &admin,
		BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{
			QueueUID: record.QueueUID, PartitionUID: record.PartitionUID, OwnerGroupUID: record.OwnerGroupUID,
			ExpectedQueueRevision: record.QueueRevision, ExpectedLifecycleEpoch: record.LifecycleEpoch,
			ExpectedPlacementEpoch: record.SourcePlacementEpoch,
			OldNodeUID:             record.OldNodeUID, OldReplicaID: record.OldReplicaID,
			TargetNodeUID: record.TargetNodeUID, ExpectedTargetNodeRevision: record.TargetNodeRevision,
			TargetReplicaID: record.TargetReplicaID, AttemptID: record.AttemptID,
		},
	}
}

func validateReplicaReplacementMutation(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	var membershipAudit *meta.AuditRecord
	for i := range batch.AuditWrites {
		if batch.AuditWrites[i].Kind == meta.CmdBeginReplicaReplacement {
			if membershipAudit != nil {
				return errors.New("replacement mutation 不能写入多个成员替换审计")
			}
			membershipAudit = &batch.AuditWrites[i]
		}
	}
	if len(batch.ReplicaReplacementWrites) == 0 && membershipAudit == nil {
		return nil
	}
	if len(batch.ReplicaReplacementWrites) == 0 {
		if membershipAudit == nil || membershipAudit.AfterReplicaReplacement != nil || membershipAudit.Result.Code == meta.CodeApplied || hasReplicaIDWrite(batch) {
			return errors.New("replacement audit 或 reservation 缺少成功 record")
		}
		if !membershipMutationIsIsolated(batch) {
			return errors.New("replacement 业务拒绝不能与其他 mutation 混写")
		}
		return nil
	}
	if len(batch.ReplicaReplacementWrites) != 1 || membershipAudit == nil || membershipAudit.AfterReplicaReplacement == nil || membershipAudit.Result.Code != meta.CodeApplied {
		return errors.New("replacement 成功必须恰有一条 record 和 matching audit")
	}
	if !membershipMutationIsIsolated(batch) {
		return errors.New("replacement mutation 不能与其他业务 mutation 混写")
	}
	record := batch.ReplicaReplacementWrites[0]
	audit := *membershipAudit
	if err := record.Validate(); err != nil {
		return fmt.Errorf("replacement candidate 无效: %w", err)
	}
	if !reflect.DeepEqual(record, *audit.AfterReplicaReplacement) || record.ActionID != audit.Context.ActionID || record.CommitPosition != (queue.Position{Index: index}) || audit.Position != record.CommitPosition || record.CommitPosition != batch.MetaWrite.AppliedPosition || record.ClusterUID != view.meta.ClusterUID || record.MetaGroupUID != view.meta.MetaGroupUID {
		return errors.New("replacement record/audit/scope/apply position 不一致")
	}
	if record.QueueUID != audit.Result.QueueUID || record.QueueRevision != audit.Result.Revision || audit.Result.Code != meta.CodeApplied || audit.Result.AppliedPosition != record.CommitPosition || audit.Result.ActionID != record.ActionID {
		return errors.New("replacement audit result 不匹配记录")
	}
	command := replicaReplacementCommandFromRecord(record, audit.Context)
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || fingerprint != audit.Fingerprint || len(batch.ActionWrites) != 1 || batch.ActionWrites[0].ActionID != record.ActionID || batch.ActionWrites[0].Fingerprint != fingerprint || batch.ActionWrites[0].AuditSequence != audit.Sequence || batch.ActionWrites[0].FirstResult != audit.Result {
		return errors.Join(err, errors.New("replacement fingerprint 或首次 action receipt 不匹配"))
	}
	if len(batch.UsedIDWrites) != 1 || batch.UsedIDWrites[0] != (meta.UsedID{Kind: meta.IDReplica, Value: fmt.Sprint(record.TargetReplicaID)}) {
		return errors.New("replacement 必须且只能永久预留 target ReplicaID")
	}
	if tx.Bucket(bucketReplicaReplacements).Get([]byte(record.ActionID)) != nil || tx.Bucket(bucketActiveReplicaReplacements).Get([]byte(record.PartitionUID)) != nil {
		return errors.New("replacement action 或 partition 已有记录/活动锁")
	}
	var q meta.QueueDefinition
	found, err := readStateValue(tx.Bucket(bucketQueues), []byte(record.QueueUID), &q)
	if err != nil || !found || q.Validate() != nil || q.UID != record.QueueUID || q.Revision != record.QueueRevision || q.LifecycleEpoch != record.LifecycleEpoch || q.RF != 3 || q.Mode != queue.ModeActive || !slices.Contains(q.Partitions, record.PartitionUID) {
		return errors.Join(err, errors.New("replacement queue scope/revision/lifecycle/state 不匹配事务前态"))
	}
	if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDQueue, Value: string(record.QueueUID)}); err != nil {
		return err
	}
	var partition meta.PartitionDefinition
	found, err = readStateValue(tx.Bucket(bucketPartitions), []byte(record.PartitionUID), &partition)
	if err != nil || !found || partition.ValidateFor(q) != nil || partition.UID != record.PartitionUID || partition.QueueUID != record.QueueUID || partition.OwnerGroupUID != record.OwnerGroupUID || partition.State != meta.PartitionActive || partition.PlacementEpoch != record.SourcePlacementEpoch || !reflect.DeepEqual(partition.Replicas, record.SourceReplicas) {
		return errors.Join(err, errors.New("replacement source scope/placement/replicas 不匹配事务前态"))
	}
	if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDPartition, Value: string(record.PartitionUID)}); err != nil {
		return err
	}
	if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDOwnerGroup, Value: string(record.OwnerGroupUID)}); err != nil {
		return err
	}
	if !bytes.Equal(tx.Bucket(bucketOwnerPartitions).Get([]byte(record.OwnerGroupUID)), []byte(record.PartitionUID)) {
		return errors.New("replacement owner-to-partition 索引不匹配事务前态")
	}
	for _, source := range record.SourceReplicas {
		if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDNode, Value: string(source.NodeUID)}); err != nil {
			return err
		}
		var sourceNode meta.NodeRecord
		found, err = readStateValue(tx.Bucket(bucketNodes), []byte(source.NodeUID), &sourceNode)
		if err != nil || !found || sourceNode.UID != source.NodeUID || sourceNode.Validate() != nil {
			return errors.Join(err, errors.New("replacement source NodeRecord 缺失或损坏事务前态"))
		}
		key, encodeErr := encodeUsedID(meta.UsedID{Kind: meta.IDReplica, Value: fmt.Sprint(source.ReplicaID)})
		if encodeErr != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(key), []byte{1}) || !bytes.Equal(tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(source.ReplicaID)), []byte(record.PartitionUID)) {
			return errors.Join(encodeErr, errors.New("replacement source replica 永久 ID/反查不匹配事务前态"))
		}
	}
	var target meta.NodeRecord
	found, err = readStateValue(tx.Bucket(bucketNodes), []byte(record.TargetNodeUID), &target)
	if err != nil || !found || target.Validate() != nil || target.UID != record.TargetNodeUID || target.State != meta.NodeActive || target.Revision != record.TargetNodeRevision || target.Endpoints != record.TargetEndpoints || target.Binding != record.TargetBinding {
		return errors.Join(err, errors.New("replacement target node active revision/endpoints/binding 不匹配事务前态"))
	}
	if err := requireStoredUsedID(tx, meta.UsedID{Kind: meta.IDNode, Value: string(record.TargetNodeUID)}); err != nil {
		return err
	}
	for _, source := range record.SourceReplicas {
		if source.NodeUID == record.TargetNodeUID || source.ReplicaID == record.TargetReplicaID {
			return errors.New("replacement target 身份已存在于 source replica 集合")
		}
	}
	_, targetReplicaExists := view.ReplicaPartition(record.TargetReplicaID)
	if view.IDUsed(meta.UsedID{Kind: meta.IDReplica, Value: fmt.Sprint(record.TargetReplicaID)}) || targetReplicaExists || view.MetaReplicaIDUsed(record.TargetReplicaID) || view.Error() != nil {
		return errors.Join(view.Error(), errors.New("replacement target ReplicaID 已被永久使用、Meta 使用或发生读取错误"))
	}
	count, err := view.ReplicaReplacementCount()
	if err != nil {
		return err
	}
	if count >= 1024 {
		return errors.New("replacement record 数量已达固定容量上限")
	}
	return nil
}

func hasReplicaIDWrite(batch meta.MutationBatch) bool {
	for _, id := range batch.UsedIDWrites {
		if id.Kind == meta.IDReplica {
			return true
		}
	}
	return false
}

func membershipMutationIsIsolated(batch meta.MutationBatch) bool {
	return len(batch.NodeWrites) == 0 && len(batch.QueueWrites) == 0 && len(batch.PartitionWrites) == 0 && len(batch.NameWrites) == 0 && len(batch.CreationWrites) == 0 && len(batch.ReadinessWrites) == 0 && batch.SecurityWrite == nil && len(batch.CredentialWrites) == 0 && len(batch.RoleWrites) == 0 && len(batch.EpochWrites) == 0 && len(batch.ServiceWrites)+len(batch.ServiceSessionWrites) == 0 && len(batch.EnforcementWrites) == 0 && len(batch.PolicyRolloutWrites) == 0 && len(batch.ReplicaReplacementWrites) <= 1 && len(batch.AuditWrites) == 1 && len(batch.ActionWrites) <= 1 && len(batch.UsedIDWrites) <= 1
}

func writeReplicaReplacementMutation(tx *bolt.Tx, batch meta.MutationBatch) error {
	for _, record := range batch.ReplicaReplacementWrites {
		if err := putStateValue(tx.Bucket(bucketReplicaReplacements), []byte(record.ActionID), record); err != nil {
			return err
		}
		if err := tx.Bucket(bucketActiveReplicaReplacements).Put([]byte(record.PartitionUID), []byte(record.ActionID)); err != nil {
			return err
		}
	}
	return nil
}
