package metastore

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

// EnrollmentIntent 以 ActionID 查询不可变的登记意图。
func (v *boltReadView) EnrollmentIntent(action meta.ActionID) (meta.EnrollmentIntent, bool) {
	var value meta.EnrollmentIntent
	found, err := readEnrollmentValue(v.tx.Bucket(bucketEnrollmentIntents), []byte(action), maxEnrollmentIntentBytes, &value)
	if err != nil {
		v.setError(err)
		return meta.EnrollmentIntent{}, false
	}
	if found && (value.OperationID != action || value.Validate() != nil) {
		v.setError(errors.New("EnrollmentIntent key 与对象身份不一致或对象无效"))
		return meta.EnrollmentIntent{}, false
	}
	return value, found
}

// EnrollmentExecution 以 ActionID 查询登记操作的当前执行摘要。
func (v *boltReadView) EnrollmentExecution(action meta.ActionID) (meta.EnrollmentExecution, bool) {
	var value meta.EnrollmentExecution
	found, err := readEnrollmentValue(v.tx.Bucket(bucketEnrollmentExecutions), []byte(action), maxEnrollmentExecutionBytes, &value)
	if err != nil {
		v.setError(err)
		return meta.EnrollmentExecution{}, false
	}
	if found && (value.OperationID != action || value.Validate() != nil) {
		v.setError(errors.New("EnrollmentExecution key 与对象身份不一致或对象无效"))
		return meta.EnrollmentExecution{}, false
	}
	return value, found
}

// EnrollmentOperationForNode 查询永久 UID 登记索引。
func (v *boltReadView) EnrollmentOperationForNode(uid meta.NodeUID) (meta.ActionID, bool) {
	bucket := v.tx.Bucket(bucketEnrollmentNodeIndexes)
	if bucket == nil {
		v.setError(errors.New("enrollment_node_index_v1 bucket 缺失"))
		return "", false
	}
	raw := bucket.Get([]byte(uid))
	if raw == nil {
		if bucket.Bucket([]byte(uid)) != nil {
			v.setError(errors.New("EnrollmentNodeIndex 键是嵌套 bucket"))
		}
		return "", false
	}
	var value meta.EnrollmentNodeIndex
	if len(raw) == 0 || len(raw) > maxEnrollmentExecutionBytes {
		v.setError(errors.New("EnrollmentNodeIndex 超过单条读取预算"))
		return "", false
	}
	if err := decodeState(raw, &value); err != nil || value.NodeUID != uid || value.Validate() != nil {
		v.setError(errors.Join(err, errors.New("EnrollmentNodeIndex key 与对象身份不一致或对象无效")))
		return "", false
	}
	return value.OperationID, true
}

func (v *boltReadView) EnrollmentIntents() ([]meta.EnrollmentIntent, error) {
	var values []meta.EnrollmentIntent
	if err := readEnrollmentBucket(v.tx.Bucket(bucketEnrollmentIntents), maxEnrollmentIntentBytes, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func (v *boltReadView) EnrollmentExecutions() ([]meta.EnrollmentExecution, error) {
	var values []meta.EnrollmentExecution
	if err := readEnrollmentBucket(v.tx.Bucket(bucketEnrollmentExecutions), maxEnrollmentExecutionBytes, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func (v *boltReadView) EnrollmentNodeIndexes() ([]meta.EnrollmentNodeIndex, error) {
	var values []meta.EnrollmentNodeIndex
	if err := readEnrollmentBucket(v.tx.Bucket(bucketEnrollmentNodeIndexes), maxEnrollmentExecutionBytes, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func readEnrollmentValue(bucket *bolt.Bucket, key []byte, maxBytes int, target any) (bool, error) {
	if bucket == nil {
		return false, errors.New("enrollment bucket 缺失")
	}
	raw := bucket.Get(key)
	if raw == nil {
		if bucket.Bucket(key) != nil {
			return false, errors.New("enrollment key 是嵌套 bucket")
		}
		return false, nil
	}
	if len(raw) == 0 || len(raw) > maxBytes {
		return false, errors.New("enrollment record 超过单条读取预算")
	}
	if err := decodeState(raw, target); err != nil {
		return false, err
	}
	return true, nil
}

func readEnrollmentBucket[T any](bucket *bolt.Bucket, maxEntryBytes int, values *[]T) error {
	if bucket == nil {
		return errors.New("enrollment bucket 缺失")
	}
	*values = make([]T, 0, 16)
	total := 0
	cursor := bucket.Cursor()
	for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
		if raw == nil {
			return errors.New("enrollment bucket 含嵌套 bucket")
		}
		if len(*values) >= 1024 || len(raw) == 0 || len(raw) > maxEntryBytes || total > maxEnrollmentTotalBytes-len(raw) {
			return errors.New("enrollment records 超过数量或总字节预算")
		}
		var value T
		if err := decodeState(raw, &value); err != nil {
			return err
		}
		switch candidate := any(&value).(type) {
		case *meta.EnrollmentIntent:
			if !bytes.Equal(key, []byte(candidate.OperationID)) {
				return errors.New("EnrollmentIntent key 与对象 ActionID 不一致")
			}
		case *meta.EnrollmentExecution:
			if !bytes.Equal(key, []byte(candidate.OperationID)) {
				return errors.New("EnrollmentExecution key 与对象 ActionID 不一致")
			}
		case *meta.EnrollmentNodeIndex:
			if !bytes.Equal(key, []byte(candidate.NodeUID)) {
				return errors.New("EnrollmentNodeIndex key 与对象 NodeUID 不一致")
			}
		default:
			return errors.New("未知登记 bucket 类型")
		}
		if len(raw) > maxEnrollmentTotalBytes-total {
			return errors.New("enrollment records 超过总字节预算")
		}
		*values = append(*values, value)
		total += len(raw)
	}
	return nil
}

func writeEnrollmentMutation(tx *bolt.Tx, batch meta.MutationBatch) error {
	for _, value := range batch.EnrollmentIntentWrites {
		if err := putStateValue(tx.Bucket(bucketEnrollmentIntents), []byte(value.OperationID), value); err != nil {
			return err
		}
	}
	for _, value := range batch.EnrollmentExecutionWrites {
		if err := putStateValue(tx.Bucket(bucketEnrollmentExecutions), []byte(value.OperationID), value); err != nil {
			return err
		}
	}
	for _, value := range batch.EnrollmentNodeIndexWrites {
		if err := putStateValue(tx.Bucket(bucketEnrollmentNodeIndexes), []byte(value.NodeUID), value); err != nil {
			return err
		}
	}
	return nil
}

func validateEnrollmentStorage(tx *bolt.Tx, logical meta.StateMeta, initialPeers []Peer) error {
	if err := validateEnrollmentByteBudget(tx); err != nil {
		return err
	}
	var intents []meta.EnrollmentIntent
	err := readEnrollmentBucket(tx.Bucket(bucketEnrollmentIntents), maxEnrollmentIntentBytes, &intents)
	if err != nil {
		return err
	}
	var executions []meta.EnrollmentExecution
	err = readEnrollmentBucket(tx.Bucket(bucketEnrollmentExecutions), maxEnrollmentExecutionBytes, &executions)
	if err != nil {
		return err
	}
	var indexes []meta.EnrollmentNodeIndex
	err = readEnrollmentBucket(tx.Bucket(bucketEnrollmentNodeIndexes), maxEnrollmentExecutionBytes, &indexes)
	if err != nil {
		return err
	}
	if len(intents) != len(executions) || len(intents) != len(indexes) || len(intents) > 64 {
		return errors.New("登记 intent、execution、index 数量不匹配或活动登记超限")
	}
	feature, featureFound, err := readCatalogFeature(tx.Bucket(bucketCatalog))
	if err != nil {
		return err
	}
	if !featureFound {
		if len(intents) != 0 {
			return errors.New("控制目录未启用时存在登记历史")
		}
		return nil
	}
	var bootstrap meta.CatalogBootstrapSnapshot
	found, err := readCatalogSingleton(tx.Bucket(bucketCatalogBootstrap), catalogBootstrapKey, maxCatalogAttributesRead, &bootstrap)
	if err != nil || !found || bootstrap.Validate() != nil {
		return errors.Join(err, errors.New("登记检查发现 bootstrap 快照缺失或损坏"))
	}
	byOperation := make(map[meta.ActionID]meta.EnrollmentIntent, len(intents))
	byNode := make(map[meta.NodeUID]meta.ActionID, len(indexes))
	var latest meta.EnrollmentIntent
	for i, intent := range intents {
		if err := intent.Validate(); err != nil {
			return err
		}
		if intent.ClusterUID != logical.ClusterUID || intent.MetaGroupUID != logical.MetaGroupUID {
			return errors.New("EnrollmentIntent scope 与当前逻辑 Meta scope 不匹配")
		}
		if i > 0 && intents[i-1].OperationID >= intent.OperationID {
			return errors.New("登记 intent key 未严格升序")
		}
		byOperation[intent.OperationID] = intent
		if intent.CommitPosition.Index <= feature.CommitPosition.Index || intent.CommitPosition.Index > logical.AppliedPosition.Index {
			return errors.New("登记 intent 提交位置不在启用之后或当前 applied 范围内")
		}
		if latest.CommitPosition.Index < intent.CommitPosition.Index {
			latest = intent
		} else if latest.CommitPosition.Index == intent.CommitPosition.Index {
			return errors.New("多个登记 intent 使用相同提交位置")
		}
	}
	for i, execution := range executions {
		if err := execution.Validate(); err != nil {
			return err
		}
		if i > 0 && executions[i-1].OperationID >= execution.OperationID {
			return errors.New("登记 execution key 未严格升序")
		}
		intent, found := byOperation[execution.OperationID]
		if !found || execution.CommitPosition != intent.CommitPosition {
			return errors.New("登记 execution 孤儿或提交位置不匹配")
		}
	}
	for i, index := range indexes {
		if err := index.Validate(); err != nil {
			return err
		}
		if i > 0 && indexes[i-1].NodeUID >= index.NodeUID {
			return errors.New("登记 UID 索引 key 未严格升序")
		}
		intent, found := byOperation[index.OperationID]
		if !found || intent.NodeUID != index.NodeUID {
			return errors.New("登记 UID 索引孤儿或指向错误 intent")
		}
		if _, exists := byNode[index.NodeUID]; exists {
			return errors.New("登记 UID 索引重复")
		}
		byNode[index.NodeUID] = index.OperationID
	}
	for _, intent := range intents {
		var execution meta.EnrollmentExecution
		exists, err := readEnrollmentValue(tx.Bucket(bucketEnrollmentExecutions), []byte(intent.OperationID), maxEnrollmentExecutionBytes, &execution)
		if err != nil || !exists {
			return errors.Join(err, errors.New("登记 intent 缺少 execution"))
		}
		var index meta.EnrollmentNodeIndex
		exists, err = readEnrollmentValue(tx.Bucket(bucketEnrollmentNodeIndexes), []byte(intent.NodeUID), maxEnrollmentExecutionBytes, &index)
		if err != nil || !exists {
			return errors.Join(err, errors.New("登记 intent 缺少 UID 索引"))
		}
		if execution.OperationID != intent.OperationID || execution.CommitPosition != intent.CommitPosition || index.NodeUID != intent.NodeUID || index.OperationID != intent.OperationID {
			return errors.New("登记 intent 与 execution/UID index 不匹配")
		}
		if err := validateEnrollmentOperation(tx, logical, intent); err != nil {
			return err
		}
		var node meta.NodeRecord
		found, err := readStateValue(tx.Bucket(bucketNodes), []byte(intent.NodeUID), &node)
		if err != nil || !found || node.UID != intent.NodeUID || (node.State != meta.NodeJoining && node.State != meta.NodeActive) || node.Revision < 1 {
			return errors.Join(err, errors.New("登记 intent 缺少合法 JOINING NodeRecord"))
		}
		var attributes meta.NodeAttributes
		found, err = readStateValue(tx.Bucket(bucketCatalogAttributes), []byte(intent.NodeUID), &attributes)
		if err != nil || !found || attributes.NodeUID != intent.NodeUID || attributes.NodeRevision != node.Revision || attributes.Roles != meta.NodeRoleData || attributes.FaultDomain != intent.Request.FaultDomain {
			return errors.Join(err, errors.New("登记 intent 缺少 data-only 节点目录属性"))
		}
		id := meta.UsedID{Kind: meta.IDNode, Value: string(intent.NodeUID)}
		key, err := encodeUsedID(id)
		if err != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(key), []byte{1}) {
			return errors.Join(err, errors.New("登记节点永久 ID 缺失"))
		}
	}
	if err := validateCurrentCatalogMembership(tx, bootstrap, intents, byNode); err != nil {
		return err
	}
	return validateCatalogState(tx, logical, initialPeers)
}

func validateEnrollmentByteBudget(tx *bolt.Tx) error {
	total := 0
	for _, name := range [][]byte{bucketEnrollmentIntents, bucketEnrollmentExecutions, bucketEnrollmentNodeIndexes} {
		bucket := tx.Bucket(name)
		if bucket == nil {
			return errors.New("enrollment bucket 缺失")
		}
		cursor := bucket.Cursor()
		for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
			if raw == nil || total > maxEnrollmentTotalBytes-len(raw) {
				return errors.New("三类登记 bucket 总字节超过预算或含嵌套 bucket")
			}
			total += len(raw)
		}
	}
	return nil
}

func validateCurrentCatalogMembership(tx *bolt.Tx, bootstrap meta.CatalogBootstrapSnapshot, intents []meta.EnrollmentIntent, byNode map[meta.NodeUID]meta.ActionID) error {
	if bootstrap.Validate() != nil {
		return errors.New("登记检查发现 bootstrap 快照无效")
	}
	nodes, err := readClusterNodes(tx)
	if err != nil {
		return err
	}
	attributes, err := readCatalogAttributes(tx.Bucket(bucketCatalogAttributes))
	if err != nil {
		return err
	}
	if len(nodes) != len(attributes) || len(nodes) != len(bootstrap.Attributes)+len(intents) {
		return errors.New("当前目录节点集合不等于 bootstrap 加已登记节点")
	}
	bootstrapByUID := make(map[meta.NodeUID]meta.NodeAttributes, len(bootstrap.Attributes))
	for _, attribute := range bootstrap.Attributes {
		bootstrapByUID[attribute.NodeUID] = attribute
	}
	seen := make(map[meta.NodeUID]struct{}, len(nodes))
	for i, node := range nodes {
		attribute := attributes[i]
		if node.UID != attribute.NodeUID || node.Revision != attribute.NodeRevision {
			return errors.New("当前目录节点与属性身份或 revision 不匹配")
		}
		if _, duplicate := seen[node.UID]; duplicate {
			return errors.New("当前目录重复 NodeUID")
		}
		seen[node.UID] = struct{}{}
		if initial, exists := bootstrapByUID[node.UID]; exists {
			if initial.Roles != attribute.Roles || initial.FaultDomain != attribute.FaultDomain || attribute.NodeRevision < initial.NodeRevision || (node.State != meta.NodeActive && node.State != meta.NodeJoining) {
				return errors.New("bootstrap 节点属性或 ACTIVE 状态被改变")
			}
			delete(bootstrapByUID, node.UID)
			continue
		}
		if _, enrolled := byNode[node.UID]; !enrolled || (node.State != meta.NodeJoining && node.State != meta.NodeActive) || node.Revision < 1 || attribute.Roles != meta.NodeRoleData || attribute.NodeRevision != node.Revision {
			return errors.New("当前目录含没有对应 intent/index 的节点或非法 JOINING 组合")
		}
	}
	if len(bootstrapByUID) != 0 || len(byNode) != len(intents) {
		return errors.New("bootstrap/current/登记 UID 集合不完整")
	}
	return nil
}

func validateEnrollmentOperation(tx *bolt.Tx, logical meta.StateMeta, intent meta.EnrollmentIntent) error {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(intent.OperationID), &receipt)
	if err != nil || !found {
		return errors.Join(err, errors.New("登记 intent 对应 ActionReceipt 缺失"))
	}
	if err := validateStoredAction(tx, logical, intent.OperationID, receipt); err != nil {
		return err
	}
	key, err := encodeAuditSequence(receipt.AuditSequence)
	if err != nil {
		return err
	}
	var audit meta.AuditRecord
	found, err = readStateValue(tx.Bucket(bucketAudits), key, &audit)
	if err != nil || !found {
		return errors.Join(err, errors.New("登记 intent 对应 Audit 缺失"))
	}
	if err := validateAuditRecord(audit, logical); err != nil {
		return err
	}
	summary := audit.AfterEnrollment
	if audit.Kind != meta.CmdEnrollDataNode || audit.Result.Code != meta.CodeApplied || audit.Position != intent.CommitPosition || audit.Context.ActionID != intent.OperationID || audit.Fingerprint != intent.RequestFingerprint || summary == nil || summary.NodeUID != intent.NodeUID || summary.RequestFingerprint != intent.RequestFingerprint || summary.BindingDigest != intent.BindingDigest || summary.NodeRevision != 1 {
		return errors.New("登记 intent 与 ActionReceipt/Audit 不匹配")
	}
	var node meta.NodeRecord
	found, err = readStateValue(tx.Bucket(bucketNodes), []byte(intent.NodeUID), &node)
	if err != nil || !found {
		return errors.Join(err, errors.New("登记意图缺少候选 NodeRecord"))
	}
	var attributes meta.NodeAttributes
	found, err = readStateValue(tx.Bucket(bucketCatalogAttributes), []byte(intent.NodeUID), &attributes)
	if err != nil || !found {
		return errors.Join(err, errors.New("登记意图缺少候选目录属性"))
	}
	if err := validateEnrollmentFingerprint(intent, audit, node, attributes); err != nil {
		return err
	}
	return nil
}

func validateEnrollmentFingerprint(intent meta.EnrollmentIntent, audit meta.AuditRecord, _ meta.NodeRecord, _ meta.NodeAttributes) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: intent.ClusterUID, MetaGroupUID: intent.MetaGroupUID, Admin: &audit.Context, EnrollDataNode: &intent.Request}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || fingerprint != intent.RequestFingerprint || fingerprint != audit.Fingerprint {
		return errors.Join(err, errors.New("登记历史请求指纹与原始 Request 或审计上下文不匹配"))
	}
	return nil
}

func validateEnrollmentCandidate(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	var audit *meta.AuditRecord
	for i := range batch.AuditWrites {
		if batch.AuditWrites[i].Kind == meta.CmdEnrollDataNode {
			if audit != nil {
				return errors.New("单个事务不能包含多个 ENROLL_DATA_NODE 审计")
			}
			audit = &batch.AuditWrites[i]
		}
	}
	hasWrites := len(batch.EnrollmentIntentWrites)+len(batch.EnrollmentExecutionWrites)+len(batch.EnrollmentNodeIndexWrites) != 0
	if audit == nil {
		return validateEnrollmentProgressCandidate(tx, view, batch, index)
	}
	if audit.Result.Code != meta.CodeApplied {
		if hasWrites || batch.CatalogStateWrite != nil || len(batch.NodeWrites) != 0 || len(batch.UsedIDWrites) != 0 || len(batch.CatalogAttributeWrites) != 0 {
			return errors.New("拒绝登记不能写节点、永久 ID、属性或登记状态")
		}
		return nil
	}
	if err := validateCatalogState(tx, view.meta, view.metaInitialPeers); err != nil {
		return fmt.Errorf("登记事务前目录损坏: %w", err)
	}
	if err := validateEnrollmentStorage(tx, view.meta, view.metaInitialPeers); err != nil {
		return fmt.Errorf("登记事务前状态损坏: %w", err)
	}
	if len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 || len(batch.NodeWrites) != 1 || len(batch.UsedIDWrites) != 1 || len(batch.CatalogAttributeWrites) != 1 || len(batch.EnrollmentIntentWrites) != 1 || len(batch.EnrollmentExecutionWrites) != 1 || len(batch.EnrollmentNodeIndexWrites) != 1 || batch.CatalogStateWrite == nil {
		return errors.New("成功登记必须精确包含唯一节点、属性、永久 ID、intent、execution、index、目录 state、审计和回执")
	}
	if batch.ActionWrites[0].ActionID != audit.Context.ActionID || batch.ActionWrites[0].Fingerprint != audit.Fingerprint || batch.ActionWrites[0].AuditSequence != audit.Sequence || batch.ActionWrites[0].FirstResult != audit.Result {
		return errors.New("成功登记 ActionReceipt 与候选 Audit 不匹配")
	}
	if len(batch.QueueWrites)+len(batch.PartitionWrites)+len(batch.NameWrites)+len(batch.CreationWrites)+len(batch.ReadinessWrites)+len(batch.CredentialWrites)+len(batch.RoleWrites)+len(batch.EpochWrites)+len(batch.ServiceWrites)+len(batch.ServiceSessionWrites)+len(batch.EnforcementWrites)+len(batch.PolicyRolloutWrites)+len(batch.ReplicaReplacementWrites) != 0 || batch.SecurityWrite != nil || batch.CatalogFeatureWrite != nil || batch.CatalogBootstrapWrite != nil {
		return errors.New("成功登记携带无关业务写入")
	}
	feature, found, err := readCatalogFeature(tx.Bucket(bucketCatalog))
	if err != nil || !found || feature.Revision != 1 {
		return errors.Join(err, errors.New("成功登记要求已启用目录 feature"))
	}
	var priorState meta.CatalogState
	found, err = readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &priorState)
	if err != nil || !found || priorState.Validate() != nil {
		return errors.Join(err, errors.New("成功登记要求有效的前态 CatalogState"))
	}
	if priorState.Revision == ^uint64(0) || priorState.NodeCount >= 64 {
		return errors.New("目录版本溢出或活动节点数达到上限")
	}
	var priorIntents []meta.EnrollmentIntent
	if err := readEnrollmentBucket(tx.Bucket(bucketEnrollmentIntents), maxEnrollmentIntentBytes, &priorIntents); err != nil {
		return err
	}
	if len(priorIntents) >= 64 || len(priorIntents) >= 1024 {
		return errors.New("登记活动数或历史记录数达到上限")
	}
	node := batch.NodeWrites[0]
	attribute := batch.CatalogAttributeWrites[0]
	intent := batch.EnrollmentIntentWrites[0]
	execution := batch.EnrollmentExecutionWrites[0]
	indexRecord := batch.EnrollmentNodeIndexWrites[0]
	state := *batch.CatalogStateWrite
	if err := node.Validate(); err != nil || node.State != meta.NodeJoining || node.Revision != 1 {
		return errors.Join(err, errors.New("登记节点必须是 revision 1 的 JOINING NodeRecord"))
	}
	if err := attribute.Validate(); err != nil || attribute.NodeUID != node.UID || attribute.NodeRevision != node.Revision || attribute.Roles != meta.NodeRoleData {
		return errors.Join(err, errors.New("登记属性必须与 JOINING 节点匹配并仅声明 data 角色"))
	}
	attributeBytes, err := marshalState(attribute)
	if err != nil || len(attributeBytes) > maxCatalogAttributeBytes {
		return errors.Join(err, errors.New("登记目录属性超过单条预算"))
	}
	if err := intent.Validate(); err != nil || intent.ClusterUID != view.meta.ClusterUID || intent.MetaGroupUID != view.meta.MetaGroupUID || intent.OperationID != audit.Context.ActionID || intent.NodeUID != node.UID || intent.RequestFingerprint != audit.Fingerprint || intent.CommitPosition != (queue.Position{Index: index}) {
		return errors.Join(err, errors.New("登记 intent 与事务 scope、审计或位置不匹配"))
	}
	if err := execution.Validate(); err != nil || execution.Revision != 1 || execution.OperationID != intent.OperationID || execution.CommitPosition != intent.CommitPosition {
		return errors.Join(err, errors.New("登记 execution 与 intent 不匹配"))
	}
	if err := indexRecord.Validate(); err != nil || indexRecord.NodeUID != intent.NodeUID || indexRecord.OperationID != intent.OperationID {
		return errors.Join(err, errors.New("登记 UID index 与 intent 不匹配"))
	}
	if intent.Request != (meta.EnrollDataNodeInput{NodeUID: node.UID, Endpoints: node.Endpoints, Binding: node.Binding, FaultDomain: attribute.FaultDomain}) || audit.AfterCatalogState == nil || *audit.AfterCatalogState != state || audit.Result.NodeUID != node.UID || audit.Result.Revision != node.Revision || audit.Position != intent.CommitPosition || audit.AfterEnrollment == nil || audit.AfterEnrollment.NodeUID != node.UID || audit.AfterEnrollment.NodeRevision != node.Revision || audit.AfterEnrollment.RequestFingerprint != intent.RequestFingerprint || audit.AfterEnrollment.BindingDigest != intent.BindingDigest {
		return errors.New("成功登记 Audit 与候选写集不匹配")
	}
	if err := validateEnrollmentFingerprint(intent, *audit, node, attribute); err != nil {
		return err
	}
	if action := tx.Bucket(bucketActions).Get([]byte(intent.OperationID)); action != nil || tx.Bucket(bucketNodes).Get([]byte(node.UID)) != nil || tx.Bucket(bucketCatalogAttributes).Get([]byte(node.UID)) != nil || tx.Bucket(bucketEnrollmentNodeIndexes).Get([]byte(node.UID)) != nil || tx.Bucket(bucketEnrollmentIntents).Get([]byte(intent.OperationID)) != nil || tx.Bucket(bucketEnrollmentExecutions).Get([]byte(intent.OperationID)) != nil {
		return errors.New("登记 ActionID 或 NodeUID 已被占用")
	}
	id := meta.UsedID{Kind: meta.IDNode, Value: string(node.UID)}
	idKey, err := encodeUsedID(id)
	if err != nil {
		return err
	}
	if tx.Bucket(bucketUsedIDs).Get(idKey) != nil || batch.UsedIDWrites[0] != id {
		return errors.New("登记节点永久 UsedID 已存在或候选写入不匹配")
	}
	currentAttributeBytes := 0
	attributeBucket := tx.Bucket(bucketCatalogAttributes)
	attributeCursor := attributeBucket.Cursor()
	for key, raw := attributeCursor.First(); key != nil; key, raw = attributeCursor.Next() {
		if raw == nil || len(raw) > maxCatalogAttributeBytes || currentAttributeBytes > maxCatalogAttributesRead-len(raw) {
			return errors.New("登记前目录属性超过总字节预算或含嵌套 bucket")
		}
		currentAttributeBytes += len(raw)
	}
	if currentAttributeBytes > maxCatalogAttributesRead-len(attributeBytes) {
		return errors.New("登记写入将超过目录属性总字节预算")
	}
	if state.Validate() != nil || state.Revision != priorState.Revision+1 || state.NodeCount != priorState.NodeCount+1 || state.LastActionID != intent.OperationID || state.CommitPosition != intent.CommitPosition {
		return errors.New("登记后的 CatalogState revision、节点数或提交身份无效")
	}
	current, err := view.CatalogCurrentNodes()
	if err != nil {
		return err
	}
	candidate := append(append([]meta.CatalogNode(nil), current...), meta.CatalogNode{Node: node.Clone(), Attributes: attribute})
	// 目录当前节点必须按 UID 严格排序，digest helper 会拒绝乱序候选。
	sort.Slice(candidate, func(i, j int) bool { return candidate[i].Node.UID < candidate[j].Node.UID })
	digest, err := meta.CatalogCurrentDigest(candidate)
	if err != nil || state.ContentDigest != digest {
		return errors.Join(err, errors.New("登记后的 CatalogState 内容摘要与候选写集不匹配"))
	}
	intentBytes, err := marshalState(intent)
	if err != nil || len(intentBytes) > maxEnrollmentIntentBytes {
		return errors.Join(err, errors.New("登记 intent 超过单条预算"))
	}
	executionBytes, err := marshalState(execution)
	if err != nil || len(executionBytes) > maxEnrollmentExecutionBytes {
		return errors.Join(err, errors.New("登记 execution 超过单条预算"))
	}
	indexBytes, err := marshalState(indexRecord)
	if err != nil || len(indexBytes) > maxEnrollmentExecutionBytes {
		return errors.Join(err, errors.New("登记 UID index 超过单条预算"))
	}
	var priorBytes int
	for _, name := range [][]byte{bucketEnrollmentIntents, bucketEnrollmentExecutions, bucketEnrollmentNodeIndexes} {
		bucket := tx.Bucket(name)
		cursor := bucket.Cursor()
		for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
			if raw == nil || priorBytes > maxEnrollmentTotalBytes-len(raw) {
				return errors.New("已有登记 bucket 总字节超过预算或含嵌套 bucket")
			}
			priorBytes += len(raw)
		}
	}
	addedBytes := len(intentBytes) + len(executionBytes) + len(indexBytes)
	if priorBytes > maxEnrollmentTotalBytes-addedBytes {
		return errors.New("登记 bucket 写入将超过总字节预算")
	}
	return nil
}

func sortedEnrollmentIntentKeys(intents []meta.EnrollmentIntent) bool {
	for i := 1; i < len(intents); i++ {
		if bytes.Compare([]byte(intents[i-1].OperationID), []byte(intents[i].OperationID)) >= 0 {
			return false
		}
	}
	return true
}
