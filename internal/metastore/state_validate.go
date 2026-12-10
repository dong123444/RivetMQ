package metastore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	bucketStoreMeta                 = []byte("store_meta")
	bucketLogicalMeta               = []byte("logical_meta")
	bucketNodes                     = []byte("nodes")
	bucketQueues                    = []byte("queues")
	bucketPartitions                = []byte("partitions")
	bucketNames                     = []byte("names")
	bucketUsedIDs                   = []byte("used_ids")
	bucketOwnerPartitions           = []byte("owner_partitions")
	bucketReplicaParts              = []byte("replica_partitions")
	bucketActions                   = []byte("actions")
	bucketAudits                    = []byte("audits")
	bucketCreationAttempts          = []byte("creation_attempts")
	bucketReplicaReadiness          = []byte("replica_readiness")
	bucketSecurity                  = []byte("security")
	bucketCredentials               = []byte("credentials")
	bucketRoles                     = []byte("roles")
	bucketEpochs                    = []byte("epochs")
	bucketServices                  = []byte("services")
	bucketServiceSessions           = []byte("service_sessions")
	bucketServiceLedgers            = []byte("service_ledgers_v1")
	bucketServiceDataGrants         = []byte("service_data_grants_v1")
	bucketServiceRetirements        = []byte("service_retirements_v1")
	bucketServiceRetirementProofs   = []byte("service_retirement_proofs_v1")
	bucketServiceRetirementProgress = []byte("service_retirement_progress_v1")
	bucketPendingServiceRetirements = []byte("pending_service_retirements_v1")
	bucketEnforcements              = []byte("enforcements")
	bucketPolicyRollouts            = []byte("policy_rollouts")
	bucketReplicaReplacements       = []byte("replica_replacements")
	bucketReplacementExecutions     = []byte("replica_execution_v1")
	bucketActiveReplicaReplacements = []byte("active_replica_replacements")
	bucketReplicaCutoverHead        = []byte("replica_cutover_head")
	bucketReplicaCutovers           = []byte("replica_cutovers_v1")
	bucketReplicaBirths             = []byte("replica_births")
	bucketCatalog                   = []byte("catalog_v1")
	bucketCatalogAttributes         = []byte("catalog_attributes_v1")
	bucketCatalogBootstrap          = []byte("catalog_bootstrap_v1")
	bucketCatalogCurrentState       = []byte("catalog_state_v1")
	bucketEnrollmentIntents         = []byte("enrollment_intents_v1")
	bucketEnrollmentExecutions      = []byte("enrollment_executions_v1")
	bucketEnrollmentNodeIndexes     = []byte("enrollment_node_index_v1")
	bucketInitialCatalog            = []byte("initial_catalog")
	stateHeaderKey                  = []byte("header")
)

var fixedStateBuckets = [][]byte{
	bucketStoreMeta, bucketLogicalMeta, bucketNodes, bucketQueues, bucketPartitions,
	bucketNames, bucketUsedIDs, bucketOwnerPartitions, bucketReplicaParts, bucketActions, bucketAudits, bucketCreationAttempts, bucketReplicaReadiness,
	bucketSecurity, bucketCredentials, bucketRoles, bucketEpochs, bucketServices, bucketServiceSessions, bucketServiceLedgers, bucketServiceDataGrants, bucketServiceRetirements, bucketEnforcements, bucketPolicyRollouts,
	bucketReplicaReplacements, bucketReplacementExecutions, bucketActiveReplicaReplacements, bucketReplicaCutoverHead, bucketReplicaBirths, bucketCatalog, bucketCatalogAttributes,
	bucketCatalogBootstrap, bucketCatalogCurrentState, bucketEnrollmentIntents, bucketEnrollmentExecutions, bucketEnrollmentNodeIndexes, bucketInitialCatalog,
	bucketServiceActive, bucketServiceRetirementProofs, bucketServiceRetirementProgress, bucketPendingServiceRetirements, bucketReplicaCutovers,
}

const stateStoreVersion uint16 = 1

type storedStateHeader struct {
	Version uint16 `json:"version"`
	StateMeta
}

func newStateHeader() storedStateHeader { return storedStateHeader{Version: stateStoreVersion} }

func cloneConfState(value raftpb.ConfState) raftpb.ConfState {
	clone := value
	if value.Voters != nil {
		clone.Voters = append(make([]uint64, 0, len(value.Voters)), value.Voters...)
	}
	if value.Learners != nil {
		clone.Learners = append(make([]uint64, 0, len(value.Learners)), value.Learners...)
	}
	if value.VotersOutgoing != nil {
		clone.VotersOutgoing = append(make([]uint64, 0, len(value.VotersOutgoing)), value.VotersOutgoing...)
	}
	if value.LearnersNext != nil {
		clone.LearnersNext = append(make([]uint64, 0, len(value.LearnersNext)), value.LearnersNext...)
	}
	return clone
}

func stateFault(code FaultCode, cause error) error {
	if cause == nil {
		cause = errors.New("状态存储操作失败")
	}
	return &Fault{Code: code, Cause: cause}
}

func marshalState(value any) ([]byte, error) { return json.Marshal(value) }

func decodeState(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("JSON 含有多个顶层值")
		}
		return err
	}
	canonical, err := json.Marshal(target)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, canonical) {
		return errors.New("JSON 编码不是规范形式")
	}
	return nil
}

func readStateValue(bucket *bolt.Bucket, key []byte, target any) (bool, error) {
	if bucket == nil {
		return false, errors.New("状态 bucket 缺失")
	}
	value := bucket.Get(key)
	if value == nil {
		return false, nil
	}
	if err := decodeState(value, target); err != nil {
		return true, fmt.Errorf("状态记录损坏: %w", err)
	}
	return true, nil
}

func putStateValue(bucket *bolt.Bucket, key []byte, value any) error {
	data, err := marshalState(value)
	if err != nil {
		return err
	}
	return bucket.Put(key, data)
}

func encodeSequence(value uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, value)
	return key
}

func encodeAuditSequence(value uint64) ([]byte, error) {
	if value == 0 {
		return nil, errors.New("Audit 序号不能为零")
	}
	return encodeSequence(value), nil
}

func encodeReplicaID(value uint64) []byte { return encodeSequence(value) }

func usedIDTag(kind meta.IDKind) (byte, error) {
	switch kind {
	case meta.IDNode:
		return 1, nil
	case meta.IDQueue:
		return 2, nil
	case meta.IDPartition:
		return 3, nil
	case meta.IDOwnerGroup:
		return 4, nil
	case meta.IDReplica:
		return 5, nil
	default:
		return 0, errors.New("未知永久 ID 种类")
	}
}

// encodeUsedID 为永久 ID 编码类型和长度，避免复合字段拼接歧义。
func encodeUsedID(id meta.UsedID) ([]byte, error) {
	if err := id.Validate(); err != nil {
		return nil, err
	}
	tag, err := usedIDTag(id.Kind)
	if err != nil {
		return nil, err
	}
	value := []byte(id.Value)
	if len(value) > 0xffff {
		return nil, errors.New("永久 ID 过长")
	}
	key := make([]byte, 3+len(value))
	key[0] = tag
	binary.BigEndian.PutUint16(key[1:3], uint16(len(value)))
	copy(key[3:], value)
	return key, nil
}

func loadLogicalMeta(tx *bolt.Tx) (meta.StateMeta, error) {
	var value meta.StateMeta
	found, err := readStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, &value)
	if err != nil {
		return meta.StateMeta{}, err
	}
	if !found {
		return meta.StateMeta{}, errors.New("logical_meta header 缺失")
	}
	if err := value.Validate(); err != nil {
		return meta.StateMeta{}, fmt.Errorf("logical_meta header 无效: %w", err)
	}
	return value, nil
}

func loadStoreHeader(tx *bolt.Tx) (storedStateHeader, error) {
	var value storedStateHeader
	found, err := readStateValue(tx.Bucket(bucketStoreMeta), stateHeaderKey, &value)
	if err != nil {
		return storedStateHeader{}, err
	}
	if !found {
		return storedStateHeader{}, errors.New("store_meta header 缺失")
	}
	if value.Version != stateStoreVersion || value.AppliedIndex == 0 && value.AppliedTerm != 0 || value.AppliedIndex != 0 && value.AppliedTerm == 0 {
		return storedStateHeader{}, errors.New("store_meta header 版本或应用位置无效")
	}
	if err := validateConfState(value.ConfState); err != nil {
		return storedStateHeader{}, err
	}
	return value, nil
}

func validateFixedBuckets(tx *bolt.Tx) error {
	for _, name := range fixedStateBuckets {
		if tx.Bucket(name) == nil {
			return fmt.Errorf("固定状态 bucket %q 缺失", name)
		}
	}
	return nil
}

func validateConfState(conf raftpb.ConfState) error {
	sets := [][]uint64{conf.Voters, conf.VotersOutgoing, conf.Learners, conf.LearnersNext}
	for _, set := range sets {
		seen := make(map[uint64]struct{}, len(set))
		for _, id := range set {
			if id == 0 {
				return errors.New("ConfState 包含零 Replica ID")
			}
			if _, exists := seen[id]; exists {
				return errors.New("ConfState 包含重复 Replica ID")
			}
			seen[id] = struct{}{}
		}
	}
	return nil
}

type boltReadView struct {
	tx                *bolt.Tx
	meta              meta.StateMeta
	sticky            error
	metaReplicaIDs    map[uint64]struct{}
	metaVoterNodes    []meta.NodeUID
	metaInitialPeers  []Peer
	metaIdentityBound bool
}

func newBoltReadView(tx *bolt.Tx, identities ...Identity) *boltReadView {
	view := &boltReadView{tx: tx}
	if len(identities) > 1 {
		view.setError(errors.New("Meta ReadView 不能绑定多个 identity"))
	} else if len(identities) == 1 {
		identity := identities[0]
		if err := identity.Validate(); err != nil {
			view.setError(fmt.Errorf("Meta ReadView identity 无效: %w", err))
		} else {
			view.metaIdentityBound = true
			view.metaInitialPeers = append([]Peer(nil), identity.InitialPeers...)
			view.metaReplicaIDs = make(map[uint64]struct{}, len(identity.InitialPeers))
			for _, peer := range identity.InitialPeers {
				view.metaReplicaIDs[peer.ReplicaID] = struct{}{}
				view.metaVoterNodes = append(view.metaVoterNodes, peer.NodeUID)
			}
		}
	}
	value, err := loadLogicalMeta(tx)
	if err != nil {
		view.setError(err)
	} else {
		view.meta = value
	}
	return view
}

func (v *boltReadView) setError(err error) {
	if v.sticky == nil && err != nil {
		v.sticky = err
	}
}

func (v *boltReadView) Error() error         { return v.sticky }
func (v *boltReadView) Meta() meta.StateMeta { return v.meta }

func (v *boltReadView) Node(uid meta.NodeUID) (meta.NodeRecord, bool) {
	var value meta.NodeRecord
	found, err := readStateValue(v.tx.Bucket(bucketNodes), []byte(uid), &value)
	if err != nil {
		v.setError(err)
		return meta.NodeRecord{}, false
	}
	if found && (value.UID != uid || value.Validate() != nil) {
		v.setError(errors.New("Node key 与对象身份不一致或对象无效"))
		return meta.NodeRecord{}, false
	}
	return value, found
}

func (v *boltReadView) Queue(uid queue.QueueUID) (meta.QueueDefinition, bool) {
	var value meta.QueueDefinition
	found, err := readStateValue(v.tx.Bucket(bucketQueues), []byte(uid), &value)
	if err != nil {
		v.setError(err)
		return meta.QueueDefinition{}, false
	}
	if found && (value.UID != uid || value.Validate() != nil) {
		v.setError(errors.New("Queue key 与对象身份不一致或对象无效"))
		return meta.QueueDefinition{}, false
	}
	return value, found
}

func (v *boltReadView) Partition(uid queue.PartitionUID) (meta.PartitionDefinition, bool) {
	var value meta.PartitionDefinition
	found, err := readStateValue(v.tx.Bucket(bucketPartitions), []byte(uid), &value)
	if err != nil {
		v.setError(err)
		return meta.PartitionDefinition{}, false
	}
	if found && (value.UID != uid || value.Validate() != nil) {
		v.setError(errors.New("Partition key 与对象身份不一致或对象无效"))
		return meta.PartitionDefinition{}, false
	}
	return value, found
}

func (v *boltReadView) QueueByName(name string) (queue.QueueUID, bool) {
	bucket := v.tx.Bucket(bucketNames)
	if bucket == nil {
		v.setError(errors.New("names bucket 缺失"))
		return "", false
	}
	value := bucket.Get([]byte(name))
	if value == nil {
		return "", false
	}
	uid := queue.QueueUID(string(value))
	definition, found := v.Queue(uid)
	if v.sticky != nil {
		return "", false
	}
	if !found || definition.Name != name {
		v.setError(errors.New("Queue name mapping 指向错误或缺失对象"))
		return "", false
	}
	return uid, true
}

func (v *boltReadView) IDUsed(id meta.UsedID) bool {
	key, err := encodeUsedID(id)
	if err != nil {
		v.setError(err)
		return false
	}
	bucket := v.tx.Bucket(bucketUsedIDs)
	if bucket == nil {
		v.setError(errors.New("used_ids bucket 缺失"))
		return false
	}
	value := bucket.Get(key)
	if value == nil {
		return false
	}
	if !bytes.Equal(value, []byte{1}) {
		v.setError(errors.New("永久 ID 标记无效"))
		return false
	}
	return true
}

func (v *boltReadView) MetaReplicaIDUsed(id uint64) bool {
	if !v.metaIdentityBound {
		v.setError(errors.New("membership 查询缺少经验证的 Meta identity"))
		return true
	}
	_, exists := v.metaReplicaIDs[id]
	return exists
}

func (v *boltReadView) OwnerGroupPartition(owner queue.OwnerGroupUID) (queue.PartitionUID, bool) {
	bucket := v.tx.Bucket(bucketOwnerPartitions)
	if bucket == nil {
		v.setError(errors.New("owner_partitions bucket 缺失"))
		return "", false
	}
	value := bucket.Get([]byte(owner))
	if value == nil {
		return "", false
	}
	uid := queue.PartitionUID(string(value))
	partition, found := v.Partition(uid)
	if !found || partition.OwnerGroupUID != owner {
		v.setError(errors.New("OwnerGroup 反查与 Partition 不一致"))
		return "", false
	}
	return uid, true
}

func (v *boltReadView) ReplicaPartition(replica uint64) (queue.PartitionUID, bool) {
	bucket := v.tx.Bucket(bucketReplicaParts)
	if bucket == nil {
		v.setError(errors.New("replica_partitions bucket 缺失"))
		return "", false
	}
	value := bucket.Get(encodeReplicaID(replica))
	if value == nil {
		return "", false
	}
	uid := queue.PartitionUID(string(value))
	partition, found := v.Partition(uid)
	if !found {
		v.setError(errors.New("Replica 反查目标 Partition 缺失"))
		return "", false
	}
	for _, placement := range partition.Replicas {
		if placement.ReplicaID == replica {
			return uid, true
		}
	}
	v.setError(errors.New("Replica 反查与 Partition 不一致"))
	return "", false
}

func (v *boltReadView) Action(action meta.ActionID) (meta.ActionReceipt, bool) {
	var value meta.ActionReceipt
	found, err := readStateValue(v.tx.Bucket(bucketActions), []byte(action), &value)
	if err != nil {
		v.setError(err)
		return meta.ActionReceipt{}, false
	}
	if found && value.ActionID != action {
		v.setError(errors.New("Action key 与对象身份不一致"))
		return meta.ActionReceipt{}, false
	}
	return value, found
}

func (v *boltReadView) Audit(sequence uint64) (meta.AuditRecord, bool) {
	key, err := encodeAuditSequence(sequence)
	if err != nil {
		v.setError(err)
		return meta.AuditRecord{}, false
	}
	var value meta.AuditRecord
	found, err := readStateValue(v.tx.Bucket(bucketAudits), key, &value)
	if err != nil {
		v.setError(err)
		return meta.AuditRecord{}, false
	}
	if found && value.Sequence != sequence {
		v.setError(errors.New("Audit key 与序号不一致"))
		return meta.AuditRecord{}, false
	}
	return value, found
}

func (v *boltReadView) Creation(queueUID queue.QueueUID) (meta.CreationRecord, bool) {
	value := v.tx.Bucket(bucketCreationAttempts).Get(creationCurrentKey(queueUID))
	if value == nil {
		return meta.CreationRecord{}, false
	}
	if len(value) != len(meta.AttemptID{}) {
		v.setError(errors.New("current creation attempt 指针长度无效"))
		return meta.CreationRecord{}, false
	}
	var attempt meta.AttemptID
	copy(attempt[:], value)
	return v.CreationAttempt(queueUID, attempt)
}

func (v *boltReadView) CreationAttempt(queueUID queue.QueueUID, attempt meta.AttemptID) (meta.CreationRecord, bool) {
	var value meta.CreationRecord
	found, err := readStateValue(v.tx.Bucket(bucketCreationAttempts), creationRecordKey(queueUID, attempt), &value)
	if err != nil {
		v.setError(err)
		return meta.CreationRecord{}, false
	}
	if found && (value.QueueUID != queueUID || value.AttemptID != attempt || value.Validate() != nil) {
		v.setError(errors.New("CreationRecord key 与对象不一致"))
		return meta.CreationRecord{}, false
	}
	return value, found
}

func (v *boltReadView) Readiness(attempt meta.AttemptID, partition queue.PartitionUID, replica uint64) (meta.ReplicaReadiness, bool) {
	var value meta.ReplicaReadiness
	found, err := readStateValue(v.tx.Bucket(bucketReplicaReadiness), readinessRecordKey(attempt, partition, replica), &value)
	if err != nil {
		v.setError(err)
		return meta.ReplicaReadiness{}, false
	}
	if found && (value.AttemptID != attempt || value.Scope.PartitionUID != partition || value.ReplicaID != replica || value.Validate() != nil) {
		v.setError(errors.New("ReplicaReadiness key 与对象不一致"))
		return meta.ReplicaReadiness{}, false
	}
	return value.Clone(), found
}

func validateMutationState(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, current storedStateHeader, index, term uint64) error {
	if err := validateExecutionOriginsRaw(view, batch); err != nil {
		return err
	}
	if err := batch.Validate(); err != nil {
		return fmt.Errorf("Reducer mutation 无效: %w", err)
	}
	if batch.MetaWrite == nil || batch.MetaWrite.AppliedPosition != (queue.Position{Index: index}) {
		return errors.New("mutation logical applied 位置与 store 位置不一致")
	}
	if view.meta != (meta.StateMeta{}) && (batch.MetaWrite.ClusterUID != view.meta.ClusterUID || batch.MetaWrite.MetaGroupUID != view.meta.MetaGroupUID) {
		return errors.New("mutation 逻辑 scope 改变")
	}
	if term < current.AppliedTerm {
		return errors.New("应用 term 回退")
	}
	if err := validateReplacementExecutionMutation(view, batch); err != nil {
		return err
	}
	if err := validateServiceRetirementMutation(view, batch); err != nil {
		return err
	}
	if err := validateInitialCatalogMutation(tx, view.meta, view.metaInitialPeers, batch); err != nil {
		return err
	}
	if err := validatePostEnrollmentSafetyGates(tx, batch); err != nil {
		return err
	}
	if err := validateServiceSessionMutation(tx, view, batch, index); err != nil {
		return err
	}
	if err := validateServiceLifecycleMutation(tx, view, batch); err != nil {
		return err
	}
	if err := validateServiceControlMutation(view, batch); err != nil {
		return err
	}
	if err := validateSecurityMutation(tx, view, batch, index); err != nil {
		return err
	}
	if err := validateCatalogMutation(tx, view, batch, index); err != nil {
		return err
	}
	if err := validateEnrollmentCandidate(tx, view, batch, index); err != nil {
		return err
	}
	if len(batch.AuditWrites) > 0 && (view.meta.AuditSequence == ^uint64(0) || len(batch.AuditWrites) != 1 || batch.AuditWrites[0].Sequence != view.meta.AuditSequence+1) {
		return errors.New("新增 Audit 序号未连续")
	}
	for _, audit := range batch.AuditWrites {
		key, err := encodeAuditSequence(audit.Sequence)
		if err != nil {
			return err
		}
		if tx.Bucket(bucketAudits).Get(key) != nil {
			return errors.New("Audit 序号已存在")
		}
	}
	for _, receipt := range batch.ActionWrites {
		if tx.Bucket(bucketActions).Get([]byte(receipt.ActionID)) != nil {
			return errors.New("首次 Action 回执已存在")
		}
	}
	if err := validateCreationBatchWrites(tx, batch); err != nil {
		return err
	}
	for _, id := range batch.UsedIDWrites {
		key, err := encodeUsedID(id)
		if err != nil {
			return err
		}
		if tx.Bucket(bucketUsedIDs).Get(key) != nil {
			return errors.New("永久 ID 已存在")
		}
	}
	for _, node := range batch.NodeWrites {
		old := tx.Bucket(bucketNodes).Get([]byte(node.UID))
		if old != nil && !batchAllowsNodeUpdate(batch, node.UID) {
			return errors.New("Node 写入覆盖了不相关的已有对象")
		}
		if old != nil {
			var existing meta.NodeRecord
			if err := decodeState(old, &existing); err != nil || existing.UID != node.UID {
				return errors.New("被更新 Node 记录损坏")
			}
		}
	}
	for _, definition := range batch.QueueWrites {
		old := tx.Bucket(bucketQueues).Get([]byte(definition.UID))
		if old != nil && !batchAllowsQueueUpdate(batch, definition.UID) {
			return errors.New("Queue 写入覆盖了不相关的已有对象")
		}
		if old != nil {
			var existing meta.QueueDefinition
			if err := decodeState(old, &existing); err != nil || existing.UID != definition.UID {
				return errors.New("被更新 Queue 记录损坏")
			}
		}
	}
	if err := validateActivationBatch(tx, batch); err != nil {
		return err
	}
	if err := validateReplicaReplacementMutation(tx, view, batch, index); err != nil {
		return err
	}
	for _, mapping := range batch.NameWrites {
		if tx.Bucket(bucketNames).Get([]byte(mapping.Name)) != nil {
			return errors.New("Queue 名称已被占用")
		}
	}
	for _, partition := range batch.PartitionWrites {
		old := tx.Bucket(bucketPartitions).Get([]byte(partition.UID))
		if old != nil {
			if !batchAllowsPartitionUpdate(batch, partition.UID) {
				return errors.New("Partition UID 已存在")
			}
			var previous meta.PartitionDefinition
			if err := decodeState(old, &previous); err != nil {
				return errors.New("被激活 Partition 记录损坏")
			}
			candidate := previous.Clone()
			candidate.State = meta.PartitionActive
			if partition.State != meta.PartitionActive || !reflect.DeepEqual(candidate, partition) {
				return errors.New("ActivateQueueCreation 改变 placement 或非 lifecycle 状态")
			}
		} else if tx.Bucket(bucketOwnerPartitions).Get([]byte(partition.OwnerGroupUID)) != nil {
			return errors.New("Partition OwnerGroup 已存在")
		}
		for _, replica := range partition.Replicas {
			if tx.Bucket(bucketReplicaParts).Get(encodeReplicaID(replica.ReplicaID)) != nil && !batchAllowsPartitionUpdate(batch, partition.UID) {
				return errors.New("Replica ID 已有反查")
			}
		}
	}
	return nil
}

func batchAllowsNodeUpdate(batch meta.MutationBatch, uid meta.NodeUID) bool {
	for _, audit := range batch.AuditWrites {
		if (audit.Kind == meta.CmdUpdateNodeEndpoints || audit.Kind == meta.CmdActivateNode) && audit.Result.Code == meta.CodeApplied && audit.Result.NodeUID == uid && audit.BeforeNode != nil && audit.AfterNode != nil {
			return true
		}
	}
	return false
}

func validatePostEnrollmentSafetyGates(tx *bolt.Tx, batch meta.MutationBatch) error {
	feature, enabled, err := readCatalogFeature(tx.Bucket(bucketCatalog))
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	var state meta.CatalogState
	found, err := readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state)
	if err != nil || !found || state.Validate() != nil || feature.Revision != 1 {
		return errors.Join(err, errors.New("读取登记后 placement 门禁状态失败"))
	}
	if state.Revision <= 1 {
		return nil
	}
	for _, audit := range batch.AuditWrites {
		if audit.Result.Code != meta.CodeApplied {
			continue
		}
		switch audit.Kind {
		case meta.CmdCreateQueue:
			for _, partition := range batch.PartitionWrites {
				for _, replica := range partition.Replicas {
					if err := requirePostEnrollmentNode(tx, replica.NodeUID, true); err != nil {
						return fmt.Errorf("新 CreateQueue placement 节点 %s 不满足目录门禁: %w", replica.NodeUID, err)
					}
				}
			}
		case meta.CmdRegisterService:
			for _, service := range batch.ServiceWrites {
				if err := requirePostEnrollmentNode(tx, service.ID.NodeUID, false); err != nil {
					return fmt.Errorf("新 RegisterService 节点 %s 不满足 ACTIVE 门禁: %w", service.ID.NodeUID, err)
				}
			}
		case meta.CmdBeginReplicaReplacement:
			for _, replacement := range batch.ReplicaReplacementWrites {
				if err := requirePostEnrollmentNode(tx, replacement.TargetNodeUID, true); err != nil {
					return fmt.Errorf("新 replacement target %s 不满足 data 节点门禁: %w", replacement.TargetNodeUID, err)
				}
			}
		}
	}
	return nil
}

func requirePostEnrollmentNode(tx *bolt.Tx, uid meta.NodeUID, requireData bool) error {
	var node meta.NodeRecord
	found, err := readStateValue(tx.Bucket(bucketNodes), []byte(uid), &node)
	if err != nil || !found || node.Validate() != nil || node.UID != uid || node.State != meta.NodeActive {
		return errors.Join(err, errors.New("节点不存在、无效或不是 ACTIVE"))
	}
	var attributes meta.NodeAttributes
	found, err = readStateValue(tx.Bucket(bucketCatalogAttributes), []byte(uid), &attributes)
	if err != nil || !found || attributes.Validate() != nil || attributes.NodeUID != uid || attributes.NodeRevision != node.Revision {
		return errors.Join(err, errors.New("节点目录属性缺失或 revision 不匹配"))
	}
	if requireData && attributes.Roles&meta.NodeRoleData == 0 {
		return errors.New("节点未声明 data 角色")
	}
	return nil
}

func batchAllowsQueueUpdate(batch meta.MutationBatch, uid queue.QueueUID) bool {
	for _, audit := range batch.AuditWrites {
		if (audit.Kind == meta.CmdUpdateQueuePolicy || audit.Kind == meta.CmdUpdateQueuePolicyRollout || audit.Kind == meta.CmdActivateQueueCreation) && audit.Result.Code == meta.CodeApplied && audit.Result.QueueUID == uid {
			return true
		}
	}
	return false
}

func batchAllowsPartitionUpdate(batch meta.MutationBatch, uid queue.PartitionUID) bool {
	for _, audit := range batch.AuditWrites {
		if audit.Kind == meta.CmdActivateQueueCreation && audit.Result.Code == meta.CodeApplied {
			for _, part := range batch.PartitionWrites {
				if part.UID == uid {
					return true
				}
			}
		}
	}
	return false
}

func validateActivationBatch(tx *bolt.Tx, batch meta.MutationBatch) error {
	var activation *meta.AuditRecord
	for i := range batch.AuditWrites {
		if batch.AuditWrites[i].Kind == meta.CmdActivateQueueCreation && batch.AuditWrites[i].Result.Code == meta.CodeApplied {
			if activation != nil {
				return errors.New("同批存在多个 ActivateQueueCreation")
			}
			activation = &batch.AuditWrites[i]
		}
	}
	if activation == nil {
		return nil
	}
	if len(batch.QueueWrites) != 1 || len(batch.PartitionWrites) == 0 || activation.AfterPartitionsDigest == nil || activation.BeforePartitionsDigest == nil {
		return errors.New("ActivateQueueCreation 必须原子写入 Queue、Partition 与摘要")
	}
	before := make([]meta.PartitionDefinition, len(batch.PartitionWrites))
	for i, candidate := range batch.PartitionWrites {
		raw := tx.Bucket(bucketPartitions).Get([]byte(candidate.UID))
		if raw == nil {
			return errors.New("ActivateQueueCreation 的旧 Partition 缺失")
		}
		if err := decodeState(raw, &before[i]); err != nil {
			return err
		}
	}
	beforeBytes, err := json.Marshal(before)
	if err != nil {
		return err
	}
	afterBytes, err := json.Marshal(batch.PartitionWrites)
	if err != nil {
		return err
	}
	if sha256.Sum256(beforeBytes) != *activation.BeforePartitionsDigest || sha256.Sum256(afterBytes) != *activation.AfterPartitionsDigest {
		return errors.New("ActivateQueueCreation 分区摘要与同事务实际写入不一致")
	}
	q := batch.QueueWrites[0]
	if q.UID != activation.Result.QueueUID || q.Mode != queue.ModeActive || q.LifecycleEpoch != 1 {
		return errors.New("ActivateQueueCreation Queue 状态/lifecycle 不符合合同")
	}
	var oldQueue meta.QueueDefinition
	found, err := readStateValue(tx.Bucket(bucketQueues), []byte(q.UID), &oldQueue)
	if err != nil || !found {
		return errors.Join(err, errors.New("ActivateQueueCreation 旧 Queue 缺失或损坏"))
	}
	if oldQueue.Mode != queue.ModeCreating || oldQueue.Revision == ^uint64(0) || q.Revision != oldQueue.Revision+1 || len(q.Partitions) != len(batch.PartitionWrites) {
		return errors.New("ActivateQueueCreation 必须只推进 Queue revision 并完整保留分区集合")
	}
	for i, pid := range q.Partitions {
		if batch.PartitionWrites[i].UID != pid || before[i].UID != pid || before[i].State != meta.PartitionCreating {
			return errors.New("ActivateQueueCreation 分区顺序/旧状态与 Queue 不一致")
		}
	}
	return nil
}

func writeMutation(tx *bolt.Tx, batch meta.MutationBatch) error {
	if w := batch.ServiceRetirement; w != nil {
		if err := writeServiceRetirementProof(tx, *w); err != nil {
			return err
		}
	}
	if e := batch.ReplacementExecution; e != nil {
		if err := writeReplacementExecution(tx, *e); err != nil {
			return err
		}
	}
	if batch.InitialCatalogWrite != nil {
		if err := putStateValue(tx.Bucket(bucketInitialCatalog), initialCatalogKey, batch.InitialCatalogWrite.Clone()); err != nil {
			return err
		}
	}
	for _, node := range batch.NodeWrites {
		if err := putStateValue(tx.Bucket(bucketNodes), []byte(node.UID), node); err != nil {
			return err
		}
	}
	for _, definition := range batch.QueueWrites {
		if err := putStateValue(tx.Bucket(bucketQueues), []byte(definition.UID), definition); err != nil {
			return err
		}
	}
	for _, partition := range batch.PartitionWrites {
		if err := putStateValue(tx.Bucket(bucketPartitions), []byte(partition.UID), partition); err != nil {
			return err
		}
	}
	for _, mapping := range batch.NameWrites {
		if err := tx.Bucket(bucketNames).Put([]byte(mapping.Name), []byte(mapping.QueueUID)); err != nil {
			return err
		}
	}
	for _, id := range batch.UsedIDWrites {
		key, err := encodeUsedID(id)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketUsedIDs).Put(key, []byte{1}); err != nil {
			return err
		}
	}
	for _, partition := range batch.PartitionWrites {
		if err := tx.Bucket(bucketOwnerPartitions).Put([]byte(partition.OwnerGroupUID), []byte(partition.UID)); err != nil {
			return err
		}
		for _, replica := range partition.Replicas {
			if err := tx.Bucket(bucketReplicaParts).Put(encodeReplicaID(replica.ReplicaID), []byte(partition.UID)); err != nil {
				return err
			}
		}
	}
	for _, audit := range batch.AuditWrites {
		key, err := encodeAuditSequence(audit.Sequence)
		if err != nil {
			return err
		}
		if err := putStateValue(tx.Bucket(bucketAudits), key, audit); err != nil {
			return err
		}
	}
	for _, receipt := range batch.ActionWrites {
		if err := putStateValue(tx.Bucket(bucketActions), []byte(receipt.ActionID), receipt); err != nil {
			return err
		}
	}
	for _, creation := range batch.CreationWrites {
		if err := putStateValue(tx.Bucket(bucketCreationAttempts), creationRecordKey(creation.QueueUID, creation.AttemptID), creation); err != nil {
			return err
		}
		if err := tx.Bucket(bucketCreationAttempts).Put(creationCurrentKey(creation.QueueUID), creation.AttemptID[:]); err != nil {
			return err
		}
	}
	for _, receipt := range batch.ReadinessWrites {
		if err := putStateValue(tx.Bucket(bucketReplicaReadiness), readinessRecordKey(receipt.AttemptID, receipt.Scope.PartitionUID, receipt.ReplicaID), receipt); err != nil {
			return err
		}
	}
	if batch.SecurityWrite != nil {
		if err := putStateValue(tx.Bucket(bucketSecurity), stateHeaderKey, *batch.SecurityWrite); err != nil {
			return err
		}
	}
	for _, v := range batch.CredentialWrites {
		if err := putStateValue(tx.Bucket(bucketCredentials), []byte(v.ID), v); err != nil {
			return err
		}
	}
	for _, v := range batch.RoleWrites {
		if err := putStateValue(tx.Bucket(bucketRoles), []byte(v.ID), v); err != nil {
			return err
		}
	}
	for _, v := range batch.EpochWrites {
		if err := putStateValue(tx.Bucket(bucketEpochs), epochKey(v.Epoch), v); err != nil {
			return err
		}
	}
	for _, v := range batch.ServiceSessionWrites {
		if err := putStateValue(tx.Bucket(bucketServiceSessions), []byte(v.NodeUID), v); err != nil {
			return err
		}
	}
	for _, v := range batch.ServiceWrites {
		if err := putStateValue(tx.Bucket(bucketServices), serviceKey(v.ID), v); err != nil {
			return err
		}
		if v.Stop != nil {
			if err := tx.Bucket(bucketPendingServiceRetirements).Delete(serviceKey(v.ID)); err != nil {
				return err
			}
		}
	}
	if err := writeServiceLifecycleMutation(tx, batch); err != nil {
		return err
	}
	for _, v := range batch.EnforcementWrites {
		if err := putStateValue(tx.Bucket(bucketEnforcements), []byte(v.ActionID), v); err != nil {
			return err
		}
	}
	for _, v := range batch.PolicyRolloutWrites {
		if err := putStateValue(tx.Bucket(bucketPolicyRollouts), []byte(v.ActionID), v); err != nil {
			return err
		}
	}
	if err := writeReplicaReplacementMutation(tx, batch); err != nil {
		return err
	}
	if err := writeCatalogMutation(tx, batch); err != nil {
		return err
	}
	if err := writeEnrollmentMutation(tx, batch); err != nil {
		return err
	}
	if batch.MetaWrite != nil {
		return putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, *batch.MetaWrite)
	}
	return nil
}

func validateStoredAction(tx *bolt.Tx, logical meta.StateMeta, action meta.ActionID, receipt meta.ActionReceipt) error {
	audit, err := readStoredActionAudit(tx, action, receipt)
	if err != nil {
		return err
	}
	return validateFirstActionAudit(audit, logical)
}

func readStoredActionAudit(tx *bolt.Tx, action meta.ActionID, receipt meta.ActionReceipt) (meta.AuditRecord, error) {
	if receipt.ActionID != action || receipt.AuditSequence == 0 {
		return meta.AuditRecord{}, errors.New("ActionReceipt key 或序号无效")
	}
	key, _ := encodeAuditSequence(receipt.AuditSequence)
	var audit meta.AuditRecord
	found, err := readStateValue(tx.Bucket(bucketAudits), key, &audit)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	if !found {
		return meta.AuditRecord{}, errors.New("ActionReceipt 首次 Audit 缺失")
	}
	if err := validateActionAuditLink(action, receipt, audit); err != nil {
		return meta.AuditRecord{}, err
	}
	return audit, nil
}

func validateActionAuditLink(action meta.ActionID, receipt meta.ActionReceipt, audit meta.AuditRecord) error {
	if receipt.ActionID != action || receipt.ActionID != audit.Context.ActionID || receipt.AuditSequence != audit.Sequence || receipt.Fingerprint != audit.Fingerprint || receipt.FirstResult != audit.Result {
		return errors.New("ActionReceipt 与首次 Audit 链不一致")
	}
	return nil
}

func validateFirstActionAudit(audit meta.AuditRecord, logical meta.StateMeta) error {
	if err := validateAuditRecord(audit, logical); err != nil {
		return fmt.Errorf("ActionReceipt 首次 Audit 无效: %w", err)
	}
	return nil
}

// validateAuditSemantics 校验持久化审计自身的一致性，不依赖对象当前版本。
func validateAuditSemantics(audit meta.AuditRecord) error {
	return audit.Validate()
}

func validStateIdentityText(value string) bool {
	if !utf8.ValidString(value) || len(value) == 0 || len(value) > 128 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// validateSecurityMutation 从提交前视图独立验证 typed 审计与安全写集合。
func validateSecurityMutation(tx *bolt.Tx, view *boltReadView, b meta.MutationBatch, index uint64) error {
	if w := b.ServiceRetirement; w != nil && w.Progress.CompletedAt.Index != 0 {
		c := w.Evidence.Control
		return validateRetirementWorkflowCoverage(tx, b.EnforcementWrites, c.Subject.Instance, meta.ServiceRetirementCompletion{Digest: c.RetirementDigest, Position: w.Progress.CompletedAt})
	}
	if w := b.ServiceLifecycle; w != nil && w.Retirement != nil && len(w.Retirement.Targets) == 0 {
		r := w.Retirement
		return validateRetirementWorkflowCoverage(tx, b.EnforcementWrites, r.Subject.Instance, meta.ServiceRetirementCompletion{Digest: r.Digest, Position: r.Successor.Position})
	}
	if b.SecurityWrite == nil && len(b.CredentialWrites) == 0 && len(b.RoleWrites) == 0 && len(b.EpochWrites) == 0 && len(b.ServiceWrites) == 0 && len(b.EnforcementWrites) == 0 && len(b.PolicyRolloutWrites) == 0 {
		return nil
	}
	if len(b.AuditWrites) != 1 || len(b.ActionWrites) != 1 || b.AuditWrites[0].Result.Code != meta.CodeApplied {
		return errors.New("安全业务写必须与唯一 applied audit/action 同批")
	}
	a := b.AuditWrites[0]
	oldSec, hadSec := view.Security()
	if view.Error() != nil {
		return view.Error()
	}
	if b.SecurityWrite != nil || len(b.CredentialWrites) > 0 || len(b.RoleWrites) > 0 || len(b.EpochWrites) > 0 {
		if b.SecurityWrite == nil || len(b.EpochWrites) != 1 {
			return errors.New("安全状态变更必须写 Security 与单个 Epoch")
		}
		if (hadSec && oldSec.Epoch == ^uint64(0)) || b.SecurityWrite.Epoch != oldSec.Epoch+1 || !b.SecurityWrite.Initialized {
			return errors.New("Security epoch 必须精确递增")
		}
		if !hadSec && b.SecurityWrite.Epoch != 1 {
			return errors.New("首次 Security epoch 必须为1")
		}
		if len(b.CredentialWrites) > 1 || len(b.RoleWrites) > 1 {
			return errors.New("单条安全命令只能改一个 credential/role")
		}
		if e := b.SecurityWrite.Validate(); e != nil {
			return e
		}
		ep := b.EpochWrites[0]
		if ep.Epoch != b.SecurityWrite.Epoch || ep.Digest != b.SecurityWrite.Digest || ep.Position.Index != index || ep.Validate() != nil {
			return errors.New("Epoch 写入与 Security 位置或摘要不匹配")
		}
		cs, e := view.Credentials()
		if e != nil {
			return e
		}
		rs, e := view.Roles()
		if e != nil {
			return e
		}
		for _, c := range b.CredentialWrites {
			if e := c.Validate(); e != nil {
				return e
			}
			old, exists := view.Credential(c.ID)
			if exists && (old.ID != c.ID || c.Revision != old.Revision+1) {
				return errors.New("Credential 覆盖必须保持永久 key 且 revision 加一")
			}
			if exists && (old.SecretHash != c.SecretHash || old.Principal != c.Principal) {
				return errors.New("Credential secret hash 与 principal 不可变")
			}
			if c.SecurityEpoch != b.SecurityWrite.Epoch {
				return errors.New("Credential security epoch 必须绑定当前 Security epoch")
			}
			if exists {
				if a.BeforeCredential == nil || !reflect.DeepEqual(*a.BeforeCredential, old) {
					return errors.New("typed audit Credential before 与提交前对象不一致")
				}
			} else if a.BeforeCredential != nil {
				return errors.New("新 Credential 不应有 before 摘要")
			}
			if !exists && c.Revision != 1 {
				return errors.New("新 Credential revision 必须为1")
			}
			if exists {
				for i := range cs {
					if cs[i].ID == c.ID {
						cs[i] = c.Clone()
					}
				}
			} else {
				cs = append(cs, c.Clone())
			}
		}
		for _, r := range b.RoleWrites {
			if e := r.Validate(); e != nil {
				return e
			}
			old, exists := view.Role(r.ID)
			if exists && (old.ID != r.ID || r.Revision != old.Revision+1) {
				return errors.New("Role 覆盖必须保持永久 key 且 revision 加一")
			}
			if !exists && r.Revision != 1 {
				return errors.New("新 Role revision 必须为1")
			}
			if exists {
				if a.BeforeRole == nil || !reflect.DeepEqual(*a.BeforeRole, old) {
					return errors.New("typed audit Role before 与提交前对象不一致")
				}
			} else if a.BeforeRole != nil {
				return errors.New("新 Role 不应有 before 摘要")
			}
			if exists {
				for i := range rs {
					if rs[i].ID == r.ID {
						rs[i] = r.Clone()
					}
				}
			} else {
				rs = append(rs, r.Clone())
			}
		}
		roleIDs := make(map[meta.RoleID]bool, len(rs))
		for _, role := range rs {
			roleIDs[role.ID] = true
			for _, grant := range role.Grants {
				if grant.Resource.ClusterUID != view.Meta().ClusterUID {
					return errors.New("候选 Role grant 必须绑定当前 ClusterUID")
				}
			}
		}
		admins := 0
		for _, credential := range cs {
			for _, roleID := range credential.Roles {
				if !roleIDs[roleID] {
					return errors.New("候选 Credential 引用了缺失 Role")
				}
				if credential.Status != meta.CredentialActive {
					continue
				}
				for _, role := range rs {
					if role.ID != roleID {
						continue
					}
					for _, grant := range role.Grants {
						if grant.Permission == meta.PermissionCredentialManage && grant.Resource.Kind == meta.ResourceCluster && grant.Resource.ClusterUID == view.Meta().ClusterUID {
							admins++
							break
						}
					}
				}
			}
		}
		if admins == 0 {
			return errors.New("候选状态不能撤销最后一个本集群 active credential.manage 管理员")
		}
		digest, e := meta.SecurityContentDigest(cs, rs)
		if e != nil {
			return e
		}
		if digest != b.SecurityWrite.Digest {
			return errors.New("候选 Security digest 与完整记录不一致")
		}
		if hadSec {
			if a.BeforeSecurity == nil || *a.BeforeSecurity != oldSec {
				return errors.New("typed audit Security before 与提交前对象不一致")
			}
		} else if a.BeforeSecurity == nil || *a.BeforeSecurity != (meta.SecurityState{}) {
			return errors.New("首次 Security before 摘要必须对应空 Security 状态")
		}
		if a.AfterSecurity == nil || *a.AfterSecurity != *b.SecurityWrite {
			return errors.New("typed audit 缺少匹配的 Security 摘要")
		}
		if len(b.CredentialWrites) == 1 && (a.AfterCredential == nil || !reflect.DeepEqual(*a.AfterCredential, b.CredentialWrites[0])) {
			return errors.New("typed audit Credential 与写入不一致")
		}
		if len(b.RoleWrites) == 1 && (a.AfterRole == nil || !reflect.DeepEqual(*a.AfterRole, b.RoleWrites[0])) {
			return errors.New("typed audit Role 与写入不一致")
		}
	} else if len(b.EpochWrites) > 0 {
		return errors.New("独立 Epoch 写入不允许")
	}
	if len(b.ServiceWrites) > 0 {
		if len(b.ServiceWrites) != 1 || a.AfterService == nil || !reflect.DeepEqual(*a.AfterService, b.ServiceWrites[0]) {
			return errors.New("Service 写必须与 typed audit 一致")
		}
		candidate := b.ServiceWrites[0]
		if e := candidate.Validate(); e != nil {
			return e
		}
		if candidate.ClusterUID != view.Meta().ClusterUID {
			return errors.New("Service cluster 必须绑定当前 Meta scope")
		}
		if candidate.RegisteredPosition.Index > index || candidate.ManagementInstall != nil && (candidate.ManagementInstall.ReadIndex > index || candidate.ManagementInstall.AppliedIndex > index || candidate.ManagementInstall.CommitIndex > index) || candidate.DataInstall != nil && (candidate.DataInstall.ReadIndex > index || candidate.DataInstall.AppliedIndex > index || candidate.DataInstall.CommitIndex > index) || candidate.Stop != nil && candidate.Stop.ReadIndex > index {
			return errors.New("Service receipt 或登记位置不能超过当前提交位置")
		}
		old, exists := view.ServiceInstance(candidate.ID)
		if exists && (a.BeforeService == nil || !reflect.DeepEqual(*a.BeforeService, old)) || !exists && a.BeforeService != nil {
			return errors.New("服务审计前态必须精确匹配事务前对象")
		}
		if exists && (candidate.PublicKey != old.PublicKey || candidate.RegisteredPosition != old.RegisteredPosition) {
			return errors.New("Service 登记身份与注册位置不可替换")
		}
		if !exists && candidate.RegisteredPosition.Index != index {
			return errors.New("Service 首次登记位置无效")
		}
		if !exists && (a.Kind != meta.CmdRegisterService || candidate.ManagementInstall != nil || candidate.DataInstall != nil || candidate.Stop != nil) {
			return errors.New("新 Service 必须是无回执的当前 RegisterService")
		}
		if exists && a.Kind == meta.CmdRegisterService {
			return errors.New("RegisterService 不能覆盖已有 Service instance")
		}
		if exists {
			if e := validateServiceAckCoverage(tx, view, b, a, old, candidate); e != nil {
				return e
			}
		}
	}
	if len(b.EnforcementWrites) > 0 {
		for _, r := range b.EnforcementWrites {
			if e := r.Validate(); e != nil {
				return e
			}
			if old, ok, e := readEnforcement(tx, r.ActionID); e != nil {
				return e
			} else if ok && r.Revision != old.Revision+1 {
				return errors.New("Enforcement revision 未递增")
			}
			if r.CommitPosition.Index > index {
				return errors.New("Enforcement commit position 在未来")
			}
			if !auditHasEnforcement(a, r) {
				return errors.New("Enforcement 缺少对应 typed audit")
			}
			if e := validateEnforcementTransition(tx, view, b, a, r, index); e != nil {
				return e
			}
		}
	}
	if len(b.PolicyRolloutWrites) > 0 {
		if len(b.PolicyRolloutWrites) != 1 || a.AfterPolicyRollout == nil || !reflect.DeepEqual(*a.AfterPolicyRollout, b.PolicyRolloutWrites[0]) {
			return errors.New("PolicyRollout 写必须与 typed audit 一致")
		}
		r := b.PolicyRolloutWrites[0]
		if e := r.Validate(); e != nil {
			return e
		}
		if e := validatePolicyTransition(tx, b, a, r, index); e != nil {
			return e
		}
		var q meta.QueueDefinition
		ok, e := readStateValue(tx.Bucket(bucketQueues), []byte(r.QueueUID), &q)
		if e != nil {
			return e
		}
		for _, updated := range b.QueueWrites {
			if updated.UID == r.QueueUID {
				q = updated
				ok = true
			}
		}
		if !ok || len(q.Partitions) != len(r.Targets) {
			return errors.New("PolicyRollout 未覆盖完整 Queue 分区集合")
		}
		for i, pid := range q.Partitions {
			if r.Targets[i].PartitionUID != pid {
				return errors.New("PolicyRollout target 与 Queue 分区不一致")
			}
			var part meta.PartitionDefinition
			found, e := readStateValue(tx.Bucket(bucketPartitions), []byte(pid), &part)
			if e != nil {
				return e
			}
			if !found || part.OwnerGroupUID != r.Targets[i].OwnerGroupUID {
				return errors.New("PolicyRollout owner group 与拓扑不匹配")
			}
		}
	}
	return nil
}
func auditHasEnforcement(a meta.AuditRecord, r meta.EnforcementRecord) bool {
	if a.AfterEnforcement != nil {
		return reflect.DeepEqual(*a.AfterEnforcement, r)
	}
	for _, x := range a.AfterEnforcements {
		if reflect.DeepEqual(x, r) {
			return true
		}
	}
	return false
}

func validateEnforcementTransition(tx *bolt.Tx, view *boltReadView, b meta.MutationBatch, a meta.AuditRecord, next meta.EnforcementRecord, index uint64) error {
	old, exists, e := readEnforcement(tx, next.ActionID)
	if e != nil {
		return e
	}
	if !exists {
		if next.ActionID != a.Context.ActionID || next.Revision != 1 || next.CommitPosition.Index != index || b.SecurityWrite == nil || next.SecurityEpoch != b.SecurityWrite.Epoch || next.SecurityDigest != b.SecurityWrite.Digest {
			return errors.New("新 Enforcement header 未绑定当前 security action/epoch/commit")
		}
		services, e := activeServiceRecords(tx)
		if e != nil {
			return e
		}
		expected := map[meta.ServiceInstanceID]meta.EnforcementTarget{}
		for _, s := range services {
			if s.Stop == nil {
				target, e := rawFrozenEnforcementTarget(view, s)
				if e != nil {
					return e
				}
				expected[s.ID] = target
			}
		}
		for _, s := range b.ServiceWrites {
			if s.Stop == nil {
				target, e := rawFrozenEnforcementTarget(view, s)
				if e != nil {
					return e
				}
				expected[s.ID] = target
			}
		}
		if len(next.Targets) != len(expected) {
			return errors.New("新 Enforcement target 未完整覆盖全部未停服实例")
		}
		for _, t := range next.Targets {
			expectedTarget, found := expected[t.Instance]
			if !found || t.RequiredUse != expectedTarget.RequiredUse || t.GrantSetDigest != expectedTarget.GrantSetDigest || len(t.InstalledByUse) != 0 || t.Stopped != nil || t.Fenced != nil {
				return errors.New("新 Enforcement target 不匹配完整未停服实例集")
			}
		}
		return nil
	}
	if next.ActionID != old.ActionID || next.Revision != old.Revision+1 || next.SecurityEpoch != old.SecurityEpoch || next.SecurityDigest != old.SecurityDigest || next.CommitPosition != old.CommitPosition || len(next.Targets) != len(old.Targets) {
		return errors.New("历史 Enforcement header 或固定目标集合被替换")
	}
	if len(b.ServiceWrites) != 1 {
		return errors.New("Enforcement ack 必须绑定唯一 ServiceWrite")
	}
	service := b.ServiceWrites[0]
	prior, found := view.ServiceInstance(service.ID)
	if !found {
		return errors.New("Enforcement ack service 不存在")
	}
	use, isStop, changeErr := rawServiceAckChange(prior, service, a.Kind)
	if changeErr != nil {
		return changeErr
	}
	if service.ID != prior.ID || service.PublicKey != prior.PublicKey || service.RegisteredPosition != prior.RegisteredPosition || service.ClusterUID != prior.ClusterUID {
		return errors.New("Enforcement ack 改变 Service 身份")
	}
	for i, prev := range old.Targets {
		got := next.Targets[i]
		if got.Instance != prev.Instance || got.RequiredUse != prev.RequiredUse || got.GrantSetDigest != prev.GrantSetDigest {
			return errors.New("历史 Enforcement target 身份/顺序改变")
		}
		want := prev.Clone()

		if want.Instance == service.ID && want.Fenced == nil {
			if isStop && want.Stopped == nil {
				rec := service.Stop.Clone()
				want.Stopped = &rec
				want.InstalledByUse = nil
			} else if !isStop && want.Stopped == nil && want.Requires(use) {
				install := service.Installation(use)
				oldReceipt := want.Installation(use)
				if install != nil && install.SecurityEpoch >= old.SecurityEpoch && install.ReadIndex >= old.CommitPosition.Index && !(oldReceipt != nil && (oldReceipt.SecurityEpoch > install.SecurityEpoch || oldReceipt.SecurityEpoch == install.SecurityEpoch && oldReceipt.ReadIndex >= install.ReadIndex)) {
					if install.SecurityEpoch == old.SecurityEpoch && install.SecurityDigest != old.SecurityDigest {
						return errors.New("Enforcement对应用途digest不符")
					}
					epoch, ok := view.Epoch(install.SecurityEpoch)
					if !ok || epoch.Digest != install.SecurityDigest || epoch.Position.Index > install.ReadIndex {
						return errors.New("Enforcement用途安装缺epoch历史")
					}
					rawSetEnforcementInstall(&want, *install)
				}
			}
		}
		if !reflect.DeepEqual(want, got) {
			return errors.New("Enforcement ack 改动目标证据超出对应 Service receipt")
		}
	}
	return nil
}

// validateServiceAckCoverage 从提交前完整 pending 集合核对 Service 收据应推进的全部且仅有的 workflow。
func validateServiceAckCoverage(tx *bolt.Tx, view *boltReadView, b meta.MutationBatch, a meta.AuditRecord, prior, next meta.ServiceInstanceRecord) error {
	use, isStop, changeErr := rawServiceAckChange(prior, next, a.Kind)
	if changeErr != nil {
		return changeErr
	}
	pending, err := pendingEnforcements(tx)
	if err != nil {
		return err
	}
	expected := make(map[meta.ActionID]bool)
	for _, record := range pending {
		for _, target := range record.Targets {
			if target.Instance != next.ID || target.Fenced != nil {
				continue
			}
			if isStop {
				if target.Stopped == nil {
					expected[record.ActionID] = true
				}
				continue
			}
			install := next.Installation(use)
			if target.Stopped != nil || !target.Requires(use) || install == nil || install.SecurityEpoch < record.SecurityEpoch || install.ReadIndex < record.CommitPosition.Index {
				continue
			}
			epoch, ok := view.Epoch(install.SecurityEpoch)
			if ok && epoch.Digest == install.SecurityDigest && epoch.Position.Index <= install.ReadIndex && !(target.Installation(use) != nil && (target.Installation(use).SecurityEpoch > install.SecurityEpoch || target.Installation(use).SecurityEpoch == install.SecurityEpoch && target.Installation(use).ReadIndex >= install.ReadIndex)) {
				expected[record.ActionID] = true
			}
		}
	}
	actual := make(map[meta.ActionID]bool, len(b.EnforcementWrites))
	for _, record := range b.EnforcementWrites {
		if actual[record.ActionID] {
			return errors.New("Service ack 重复推进 Enforcement")
		}
		actual[record.ActionID] = true
	}
	if len(expected) != len(actual) {
		return errors.New("Service ack 未推进全部且仅推进对应 pending Enforcement")
	}
	for id := range expected {
		if !actual[id] {
			return errors.New("Service ack 漏推进 pending Enforcement")
		}
	}
	for id := range actual {
		if !expected[id] {
			return errors.New("Service ack 推进了不对应的 Enforcement")
		}
	}
	return nil
}

func validatePolicyTransition(tx *bolt.Tx, b meta.MutationBatch, a meta.AuditRecord, next meta.PolicyRolloutRecord, index uint64) error {
	old, exists, e := readPolicyRollout(tx, next.ActionID)
	if e != nil {
		return e
	}
	var q meta.QueueDefinition
	if exists {
		if next.ActionID != old.ActionID || next.QueueUID != old.QueueUID || next.DefinitionRevision != old.DefinitionRevision || next.PolicyDigest != old.PolicyDigest || next.CommitPosition != old.CommitPosition || next.Revision != old.Revision+1 || len(next.Targets) != len(old.Targets) {
			return errors.New("历史 PolicyRollout header 或固定目标被替换")
		}
		changed := 0
		for i, prev := range old.Targets {
			got := next.Targets[i]
			if prev.PartitionUID != got.PartitionUID || prev.OwnerGroupUID != got.OwnerGroupUID {
				return errors.New("历史 PolicyRollout target 被替换")
			}
			if !reflect.DeepEqual(prev, got) {
				changed++
				if prev.Observation != nil || got.Observation == nil || a.Kind != meta.CmdRecordPolicyObservation || !reflect.DeepEqual(*a.AfterPolicyRollout, next) {
					return errors.New("PolicyRollout 更新超出单个观察证据")
				}
				if err := validatePolicyObservationPreState(tx, *got.Observation, index); err != nil {
					return err
				}
			}
		}
		if changed != 1 {
			return errors.New("PolicyRollout ack 必须恰好推进一个 target")
		}
	} else {
		if next.ActionID != a.Context.ActionID || a.Kind != meta.CmdUpdateQueuePolicyRollout || next.Revision != 1 || next.CommitPosition.Index != index || a.AfterQueue == nil || a.AfterQueue.UID != next.QueueUID || a.AfterQueue.Revision != next.DefinitionRevision || storedPolicyDigest(a.AfterQueue.Policy) != next.PolicyDigest {
			return errors.New("新 PolicyRollout 未绑定当前 action/commit")
		}
	}
	ok := false
	for _, candidate := range b.QueueWrites {
		if candidate.UID == next.QueueUID {
			q = candidate
			ok = true
		}
	}
	if !ok {
		ok, e = readStateValue(tx.Bucket(bucketQueues), []byte(next.QueueUID), &q)
		if e != nil {
			return e
		}
	}
	if !ok || q.Revision < next.DefinitionRevision {
		return errors.New("PolicyRollout 固定 Queue revision 超过当前定义")
	}
	if !exists && (q.Revision != next.DefinitionRevision || storedPolicyDigest(q.Policy) != next.PolicyDigest) {
		return errors.New("新 PolicyRollout 与对应 Queue revision/policy digest 不符")
	}
	if len(q.Partitions) != len(next.Targets) {
		return errors.New("PolicyRollout 未覆盖完整 Queue 分区集合")
	}
	for i, pid := range q.Partitions {
		if next.Targets[i].PartitionUID != pid {
			return errors.New("PolicyRollout target 与 Queue partition 顺序不符")
		}
		var p meta.PartitionDefinition
		ok, e := readStateValue(tx.Bucket(bucketPartitions), []byte(pid), &p)
		if e != nil {
			return e
		}
		for _, candidate := range b.PartitionWrites {
			if candidate.UID == pid {
				p = candidate
				ok = true
			}
		}
		if !ok || p.OwnerGroupUID != next.Targets[i].OwnerGroupUID {
			return errors.New("PolicyRollout owner group 与实际拓扑不符")
		}
	}
	return nil
}

// validatePolicyObservationPreState 将自签观察绑定到提交前的服务身份和分区真实 voter。
func validatePolicyObservationPreState(tx *bolt.Tx, observation meta.PolicyObservation, index uint64) error {
	if observation.MetaReadIndex > index {
		return errors.New("PolicyObservation MetaReadIndex 不能超过当前提交位置")
	}
	logical, err := loadLogicalMeta(tx)
	if err != nil {
		return err
	}
	if observation.ClusterUID != logical.ClusterUID {
		return errors.New("PolicyObservation cluster 与当前 Meta scope 不匹配")
	}
	instance := observation.Claim.Instance
	if observation.Claim.Validate() != nil || observation.Claim.ClusterUID != logical.ClusterUID || observation.Claim.MetaGroupUID != logical.MetaGroupUID || instance.NodeUID != observation.NodeUID || instance.BootID != observation.BootID || observation.Claim.PublicKey != observation.PublicKey {
		return errors.New("PolicyObservation完整claim与当前Meta域或报告者不匹配")
	}
	var service meta.ServiceInstanceRecord
	found, err := readStateValue(tx.Bucket(bucketServices), serviceKey(instance), &service)
	if err != nil {
		return err
	}
	if !found || service.ID != instance || service.Validate() != nil || service.ClusterUID != logical.ClusterUID || service.PublicKey != observation.PublicKey || service.Stop != nil || service.RegisteredPosition.Index > observation.MetaReadIndex {
		return errors.New("PolicyObservation 缺少匹配的未停服注册 service instance")
	}
	var partition meta.PartitionDefinition
	found, err = readStateValue(tx.Bucket(bucketPartitions), []byte(observation.PartitionUID), &partition)
	if err != nil {
		return err
	}
	if !found || partition.UID != observation.PartitionUID || partition.QueueUID != observation.QueueUID || partition.OwnerGroupUID != observation.OwnerGroupUID {
		return errors.New("PolicyObservation partition 与提交前拓扑不匹配")
	}
	voter := false
	for _, replica := range partition.Replicas {
		if replica.NodeUID == observation.NodeUID && replica.ReplicaID == observation.ReplicaID {
			voter = true
			break
		}
	}
	if !voter {
		return errors.New("PolicyObservation 不是目标分区的真实 voter")
	}
	var node meta.NodeRecord
	found, err = readStateValue(tx.Bucket(bucketNodes), []byte(observation.NodeUID), &node)
	if err != nil {
		return err
	}
	if !found || node.UID != observation.NodeUID || node.Validate() != nil {
		return errors.New("PolicyObservation voter Node 未登记")
	}
	return nil
}

func policyOriginAudit(tx *bolt.Tx, logical meta.StateMeta, r meta.PolicyRolloutRecord) (meta.AuditRecord, error) {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(r.ActionID), &receipt)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	if !found || receipt.ActionID != r.ActionID {
		return meta.AuditRecord{}, errors.New("PolicyRollout 原始 ActionReceipt 缺失")
	}
	if err = validateStoredAction(tx, logical, r.ActionID, receipt); err != nil {
		return meta.AuditRecord{}, err
	}
	key, err := encodeAuditSequence(receipt.AuditSequence)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	var audit meta.AuditRecord
	found, err = readStateValue(tx.Bucket(bucketAudits), key, &audit)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	if !found || audit.Kind != meta.CmdUpdateQueuePolicyRollout || audit.Context.ActionID != r.ActionID {
		return meta.AuditRecord{}, errors.New("PolicyRollout 原始 Audit 类型或 action 无效")
	}
	return audit, nil
}

func storedPolicyDigest(p queue.TaskPolicySnapshot) [32]byte {
	h := sha256.New()
	put64 := func(n uint64) { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); _, _ = h.Write(b[:]) }
	put32 := func(n uint32) { var b [4]byte; binary.BigEndian.PutUint32(b[:], n); _, _ = h.Write(b[:]) }
	text := func(s string) { put64(uint64(len(s))); _, _ = h.Write([]byte(s)) }
	text("rivetmq.queue.policy.v1")
	put64(p.PolicyVersion)
	put32(p.MaxDeliveryAttempts)
	put64(uint64(p.LeaseDuration))
	text(p.RetryAlgorithm)
	put64(uint64(p.RetryBaseDelay))
	put32(p.RetryMultiplier)
	put64(uint64(p.RetryMaxDelay))
	put64(uint64(p.TerminalResultRetention))
	put64(uint64(p.RedriveCooldown))
	put32(p.MaxMessageBytes)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

var _ = queue.Position{}

// rawServiceAckChange独立核对只改变一个用途，Stop必须保持两个历史安装不变。
func rawServiceAckChange(prior, next meta.ServiceInstanceRecord, kind meta.CommandKind) (meta.AuthorityUse, bool, error) {
	management := !reflect.DeepEqual(prior.ManagementInstall, next.ManagementInstall)
	data := !reflect.DeepEqual(prior.DataInstall, next.DataInstall)
	stop := !reflect.DeepEqual(prior.Stop, next.Stop)
	if kind == meta.CmdRecordServiceStop {
		if !stop || management || data || next.Stop == nil || prior.Stop != nil {
			return 0, true, errors.New("Stop变更覆盖安装或历史停服")
		}
		return 0, true, nil
	}
	if kind != meta.CmdRecordServiceInstall || stop || management == data {
		return 0, false, errors.New("安装必须只改变一个独立用途")
	}
	use := meta.AuthorityManagement
	if data {
		use = meta.AuthorityData
	}
	if next.Installation(use) == nil {
		return 0, false, errors.New("安装不能清空对应用途")
	}
	return use, false, nil
}
func rawSetEnforcementInstall(target *meta.EnforcementTarget, receipt meta.ServiceInstallReceipt) {
	for i := range target.InstalledByUse {
		if target.InstalledByUse[i].Use == receipt.Use {
			target.InstalledByUse[i] = receipt.Clone()
			return
		}
	}
	if receipt.Use == meta.AuthorityManagement {
		target.InstalledByUse = append([]meta.ServiceInstallReceipt{receipt.Clone()}, target.InstalledByUse...)
	} else {
		target.InstalledByUse = append(target.InstalledByUse, receipt.Clone())
	}
}
func rawFrozenEnforcementTarget(view *boltReadView, service meta.ServiceInstanceRecord) (meta.EnforcementTarget, error) {
	ledger, found := view.ServiceGrantLedger(service.ID)
	if !found || view.Error() != nil || ledger.Validate() != nil || ledger.Claim.Instance != service.ID || ledger.Claim.PublicKey != service.PublicKey || ledger.Claim.ClusterUID != view.meta.ClusterUID || ledger.Claim.MetaGroupUID != view.meta.MetaGroupUID || ledger.Claim.Position.Compare(service.RegisteredPosition) >= 0 || ledger.Latest.Position.Compare(view.meta.AppliedPosition) > 0 || ledger.FrozenBy.Position.Compare(view.meta.AppliedPosition) > 0 {
		return meta.EnforcementTarget{}, errors.New("raw安全冻结缺真实原始授权根")
	}
	required := uint8(meta.AuthorityManagement)
	if len(ledger.Targets) > 0 {
		required |= uint8(meta.AuthorityData)
	}
	return meta.EnforcementTarget{Instance: service.ID, RequiredUse: required, GrantSetDigest: ledger.Digest}, nil
}

// validateExecutionOriginsRaw从真实事务头独立核公开来源，不把成功候选或自签名当作Meta授予。
func validateExecutionOriginsRaw(view *boltReadView, batch meta.MutationBatch) error {
	for _, audit := range batch.AuditWrites {
		if audit.ExecutionOrigin == nil {
			continue
		}
		if _, existing := view.Action(audit.Context.ActionID); existing {
			if audit.Result.Code != meta.CodeConflict || audit.ActionConflict == nil {
				return errors.New("原Action只能查询首次结果或记录无副作用冲突")
			}
			expected := meta.MutationBatch{MetaWrite: batch.MetaWrite, AuditWrites: batch.AuditWrites}
			if !reflect.DeepEqual(expected, batch) {
				return errors.New("原Action冲突携带重复副作用")
			}
			continue
		}
		command := meta.Command{Kind: audit.Kind, ClusterUID: view.Meta().ClusterUID, MetaGroupUID: view.Meta().MetaGroupUID, Admin: &audit.Context, ExecutionOrigin: audit.ExecutionOrigin.Clone()}
		code := meta.ValidateExecutionOrigin(view, command)
		if view.Error() != nil {
			return view.Error()
		}
		if code != meta.CodeApplied {
			if audit.Result.Code != code {
				return errors.New("raw执行来源与实际当前claim事实不符")
			}
			if len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 || batch.MetaWrite == nil {
				return errors.New("来源拒绝缺完整审计/action")
			}
			expected := meta.MutationBatch{MetaWrite: batch.MetaWrite, AuditWrites: batch.AuditWrites, ActionWrites: batch.ActionWrites}
			if !reflect.DeepEqual(expected, batch) {
				return errors.New("失效来源拒绝携带业务副作用")
			}
		}
	}
	return nil
}
