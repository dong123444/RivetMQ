package metastore

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

var catalogFeatureKey = []byte("feature")
var catalogBootstrapKey = []byte("snapshot")
var catalogStateKey = []byte("state")
var initialCatalogKey = []byte("singleton")

const (
	maxInitialCatalogBytes      = 64 << 10
	maxCatalogAttributeBytes    = 4 << 10
	maxCatalogAttributesRead    = 4 << 20
	maxCatalogFeatureBytes      = 2 << 10
	maxCatalogStateBytes        = 2 << 10
	maxEnrollmentIntentBytes    = 8 << 10
	maxEnrollmentExecutionBytes = 8 << 10
	maxEnrollmentTotalBytes     = 16 << 20
)

func readInitialCatalog(tx *bolt.Tx, logical meta.StateMeta) (meta.InitialCatalog, bool, error) {
	bucket := tx.Bucket(bucketInitialCatalog)
	if bucket == nil {
		return meta.InitialCatalog{}, false, errors.New("initial_catalog bucket 缺失")
	}
	if err := validateInitialCatalogState(tx, logical, nil); err != nil {
		return meta.InitialCatalog{}, false, err
	}
	if !logical.InitialCatalogPresent {
		return meta.InitialCatalog{}, false, nil
	}
	var catalog meta.InitialCatalog
	found, err := readStateValue(bucket, initialCatalogKey, &catalog)
	if err != nil {
		return meta.InitialCatalog{}, false, err
	}
	if !found {
		return meta.InitialCatalog{}, false, errors.New("InitialCatalog 标志存在但单例缺失")
	}
	return catalog, true, nil
}

func validateInitialCatalogState(tx *bolt.Tx, logical meta.StateMeta, initialPeers []Peer) error {
	bucket := tx.Bucket(bucketInitialCatalog)
	if bucket == nil {
		return errors.New("initial_catalog bucket 缺失")
	}
	cursor := bucket.Cursor()
	key, value := cursor.First()
	if !logical.InitialCatalogPresent {
		if key != nil {
			return errors.New("InitialCatalog 不存在标志下发现孤儿记录")
		}
		return nil
	}
	nextKey, _ := cursor.Next()
	if key == nil || !bytes.Equal(key, initialCatalogKey) || nextKey != nil {
		return errors.New("InitialCatalog 单例缺失或包含额外记录")
	}
	if len(value) == 0 || len(value) > maxInitialCatalogBytes {
		return errors.New("InitialCatalog 单例长度无效")
	}
	var catalog meta.InitialCatalog
	if err := decodeState(value, &catalog); err != nil {
		return fmt.Errorf("InitialCatalog 单例损坏: %w", err)
	}
	if err := catalog.Validate(); err != nil {
		return fmt.Errorf("InitialCatalog 无效: %w", err)
	}
	if catalog.ClusterUID != logical.ClusterUID || catalog.MetaGroupUID != logical.MetaGroupUID {
		return errors.New("InitialCatalog scope 与 logical_meta 不匹配")
	}
	digest, err := catalog.Digest()
	if err != nil || digest != logical.BootstrapDigest {
		return errors.New("InitialCatalog 摘要与 logical_meta 不匹配")
	}
	if initialPeers != nil && len(initialPeers) != len(catalog.Members) {
		return errors.New("InitialCatalog 成员数与 Identity 不匹配")
	}
	for i, member := range catalog.Members {
		if initialPeers != nil && (initialPeers[i].NodeUID != member.NodeUID || initialPeers[i].ReplicaID != member.ReplicaID) {
			return errors.New("InitialCatalog 成员与 Identity 不匹配")
		}
		var node meta.NodeRecord
		found, err := readStateValue(tx.Bucket(bucketNodes), []byte(member.NodeUID), &node)
		if err != nil || !found || node.UID != member.NodeUID || node.Validate() != nil {
			return fmt.Errorf("InitialCatalog 成员 %q 缺少有效当前 NodeRecord", member.NodeUID)
		}
		idKey, err := encodeUsedID(meta.UsedID{Kind: meta.IDNode, Value: string(member.NodeUID)})
		if err != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(idKey), []byte{1}) {
			return fmt.Errorf("InitialCatalog 成员 %q 的永久节点身份未保留", member.NodeUID)
		}
	}
	return nil
}

func validateInitialCatalogMutation(tx *bolt.Tx, current meta.StateMeta, initialPeers []Peer, batch meta.MutationBatch) error {
	if batch.InitialCatalogWrite == nil {
		if batch.MetaWrite != nil && batch.MetaWrite.InitialCatalogPresent != current.InitialCatalogPresent {
			return errors.New("InitialCatalog 存在标志只能与首次目录写入同时改变")
		}
		return nil
	}
	if current != (meta.StateMeta{}) || batch.MetaWrite == nil || !batch.MetaWrite.InitialCatalogPresent {
		return errors.New("InitialCatalog 只能在首次 Genesis 中建立")
	}
	bucket := tx.Bucket(bucketInitialCatalog)
	if bucket == nil || bucket.Stats().KeyN != 0 {
		return errors.New("首次 Genesis 前 InitialCatalog bucket 非空")
	}
	catalog := batch.InitialCatalogWrite.Clone()
	if err := catalog.Validate(); err != nil {
		return fmt.Errorf("Genesis InitialCatalog 无效: %w", err)
	}
	if catalog.ClusterUID != batch.MetaWrite.ClusterUID || catalog.MetaGroupUID != batch.MetaWrite.MetaGroupUID {
		return errors.New("Genesis InitialCatalog scope 不匹配")
	}
	digest, err := catalog.Digest()
	if err != nil || digest != batch.MetaWrite.BootstrapDigest {
		return errors.New("Genesis InitialCatalog 摘要不匹配")
	}
	if len(initialPeers) != len(catalog.Members) {
		return errors.New("Genesis InitialCatalog 成员数与 Identity 不匹配")
	}
	if len(batch.NodeWrites) != len(catalog.Members) {
		return errors.New("Genesis NodeWrites 与 InitialCatalog 成员数不匹配")
	}
	for i, member := range catalog.Members {
		if initialPeers[i].NodeUID != member.NodeUID || initialPeers[i].ReplicaID != member.ReplicaID {
			return errors.New("Genesis InitialCatalog 成员与 Identity 不匹配")
		}
		if batch.NodeWrites[i].UID != member.NodeUID || batch.NodeWrites[i].Revision != 1 || batch.NodeWrites[i].State != meta.NodeJoining || batch.NodeWrites[i].Endpoints.Raft != member.Endpoint || batch.NodeWrites[i].Binding.SAN != member.SAN || batch.NodeWrites[i].Binding.Fingerprint != member.Fingerprint {
			return errors.New("Genesis NodeWrites 与 InitialCatalog 不匹配")
		}
	}
	return nil
}

// CatalogFeature 返回版本化目录 feature；损坏状态被记录为 sticky error。
func (v *boltReadView) CatalogFeature() (meta.CatalogFeature, bool) {
	feature, found, err := readCatalogFeature(v.tx.Bucket(bucketCatalog))
	if err != nil {
		v.setError(err)
		return meta.CatalogFeature{}, false
	}
	return feature, found
}

func readCatalogFeature(bucket *bolt.Bucket) (meta.CatalogFeature, bool, error) {
	if bucket == nil {
		return meta.CatalogFeature{}, false, errors.New("catalog_v1 bucket 缺失")
	}
	var raw []byte
	cursor := bucket.Cursor()
	for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
		if !bytes.Equal(key, catalogFeatureKey) {
			return meta.CatalogFeature{}, false, errors.New("catalog_v1 含未知记录")
		}
		if value == nil {
			return meta.CatalogFeature{}, false, errors.New("catalog_v1 feature 键是嵌套 bucket")
		}
		if len(value) > maxCatalogFeatureBytes {
			return meta.CatalogFeature{}, false, errors.New("目录 feature 超过单条读取预算")
		}
		raw = value
	}
	if raw == nil {
		return meta.CatalogFeature{}, false, nil
	}
	var feature meta.CatalogFeature
	if err := decodeState(raw, &feature); err != nil {
		return meta.CatalogFeature{}, false, err
	}
	return feature, true, nil
}

// CatalogBootstrap 返回启用时固定保存的初始属性快照。
func (v *boltReadView) CatalogBootstrap() (meta.CatalogBootstrapSnapshot, bool) {
	feature, enabled := v.CatalogFeature()
	if err := v.Error(); err != nil {
		return meta.CatalogBootstrapSnapshot{}, false
	}
	if !enabled {
		bucket := v.tx.Bucket(bucketCatalogBootstrap)
		if bucket == nil {
			v.setError(errors.New("catalog_bootstrap_v1 bucket 缺失"))
			return meta.CatalogBootstrapSnapshot{}, false
		}
		if key, _ := bucket.Cursor().First(); key != nil {
			v.setError(errors.New("目录未启用时存在孤儿 bootstrap 快照"))
		}
		return meta.CatalogBootstrapSnapshot{}, false
	}
	var snapshot meta.CatalogBootstrapSnapshot
	found, err := readCatalogSingleton(v.tx.Bucket(bucketCatalogBootstrap), catalogBootstrapKey, maxCatalogAttributesRead, &snapshot)
	if err != nil {
		v.setError(err)
		return meta.CatalogBootstrapSnapshot{}, false
	}
	if !found || snapshot.Validate() != nil {
		v.setError(errors.New("目录 bootstrap 快照缺失或无效"))
		return meta.CatalogBootstrapSnapshot{}, false
	}
	digest, err := meta.CatalogAttributesDigest(snapshot.Attributes)
	if err != nil || digest != feature.AttributesHash {
		v.setError(errors.Join(err, errors.New("目录 bootstrap 摘要与 feature 不一致")))
		return meta.CatalogBootstrapSnapshot{}, false
	}
	return snapshot.Clone(), true
}

// CatalogState 返回经过结构和目录摘要校验的当前版本元数据。
func (v *boltReadView) CatalogState() (meta.CatalogState, bool) {
	feature, enabled := v.CatalogFeature()
	if err := v.Error(); err != nil {
		return meta.CatalogState{}, false
	}
	if !enabled {
		bucket := v.tx.Bucket(bucketCatalogCurrentState)
		if bucket == nil {
			v.setError(errors.New("catalog_state_v1 bucket 缺失"))
			return meta.CatalogState{}, false
		}
		if key, _ := bucket.Cursor().First(); key != nil {
			v.setError(errors.New("目录未启用时存在孤儿 CatalogState"))
		}
		return meta.CatalogState{}, false
	}
	var state meta.CatalogState
	found, err := readCatalogSingleton(v.tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state)
	if err != nil {
		v.setError(err)
		return meta.CatalogState{}, false
	}
	if !found || state.Validate() != nil || state.CommitPosition.Index > v.meta.AppliedPosition.Index || feature.CommitPosition.Index > v.meta.AppliedPosition.Index {
		v.setError(errors.New("目录 CatalogState 缺失或无效"))
		return meta.CatalogState{}, false
	}
	current, err := v.CatalogCurrentNodes()
	if err != nil {
		v.setError(err)
		return meta.CatalogState{}, false
	}
	digest, err := meta.CatalogCurrentDigest(current)
	if err != nil || state.NodeCount != uint32(len(current)) || state.ContentDigest != digest {
		v.setError(errors.Join(err, errors.New("CatalogState 与当前目录内容不匹配")))
		return meta.CatalogState{}, false
	}
	return state, true
}

// InitialCatalog 返回 Genesis 时持久化的初始目录事实。
func (v *boltReadView) InitialCatalog() (meta.InitialCatalog, bool) {
	if v == nil || v.tx == nil {
		return meta.InitialCatalog{}, false
	}
	catalog, found, err := readInitialCatalog(v.tx, v.meta)
	if err != nil {
		v.setError(err)
		return meta.InitialCatalog{}, false
	}
	return catalog.Clone(), found
}

func readCatalogSingleton(bucket *bolt.Bucket, key []byte, maxBytes int, target any) (bool, error) {
	if bucket == nil {
		return false, errors.New("版本化目录 bucket 缺失")
	}
	var raw []byte
	cursor := bucket.Cursor()
	for got, value := cursor.First(); got != nil; got, value = cursor.Next() {
		if !bytes.Equal(got, key) || value == nil {
			return false, errors.New("版本化目录 singleton 含未知记录或嵌套 bucket")
		}
		if len(value) == 0 || len(value) > maxBytes {
			return false, errors.New("版本化目录记录超过读取预算")
		}
		raw = value
	}
	if raw == nil {
		return false, nil
	}
	if err := decodeState(raw, target); err != nil {
		return false, err
	}
	return true, nil
}

// CatalogAttributes 读取一个按 NodeUID 存储的目录属性快照。
func (v *boltReadView) CatalogAttributes(uid meta.NodeUID) (meta.NodeAttributes, bool) {
	bucket := v.tx.Bucket(bucketCatalogAttributes)
	if bucket == nil {
		v.setError(errors.New("catalog_attributes_v1 bucket 缺失"))
		return meta.NodeAttributes{}, false
	}
	key := []byte(uid)
	raw := bucket.Get(key)
	if raw == nil {
		if bucket.Bucket(key) != nil {
			v.setError(errors.New("目录属性键是嵌套 bucket"))
			return meta.NodeAttributes{}, false
		}
		return meta.NodeAttributes{}, false
	}
	if len(raw) > maxCatalogAttributeBytes {
		v.setError(errors.New("目录属性超过单条读取预算"))
		return meta.NodeAttributes{}, false
	}
	var attributes meta.NodeAttributes
	if err := decodeState(raw, &attributes); err != nil {
		v.setError(err)
		return meta.NodeAttributes{}, false
	}
	if attributes.NodeUID != uid || attributes.Validate() != nil {
		v.setError(errors.New("目录属性 key 与对象身份不一致或对象无效"))
		return meta.NodeAttributes{}, false
	}
	return attributes, true
}

// CatalogNodes 返回 UID 升序的 NodeRecord 副本。
func (v *boltReadView) CatalogNodes() ([]meta.NodeRecord, error) {
	return readClusterNodes(v.tx)
}

// CatalogCurrentNodes 返回按 UID 排序且逐一匹配的当前节点与属性。
func (v *boltReadView) CatalogCurrentNodes() ([]meta.CatalogNode, error) {
	feature, enabled := v.CatalogFeature()
	if err := v.Error(); err != nil {
		return nil, err
	}
	if !enabled {
		if key, _ := v.tx.Bucket(bucketCatalogAttributes).Cursor().First(); key != nil {
			return nil, errors.New("目录未启用时存在孤儿属性")
		}
		return nil, nil
	}
	if feature.Revision != 1 || feature.CommitPosition.Index == 0 || feature.AttributesHash == ([32]byte{}) {
		return nil, errors.New("目录 feature 无效")
	}
	attributes, err := readCatalogAttributes(v.tx.Bucket(bucketCatalogAttributes))
	if err != nil {
		return nil, err
	}
	nodes, err := v.CatalogNodes()
	if err != nil {
		return nil, err
	}
	if len(nodes) != len(attributes) {
		return nil, errors.New("目录属性与 NodeRecord 数量不一致")
	}
	current := make([]meta.CatalogNode, len(nodes))
	for i, node := range nodes {
		attribute := attributes[i]
		if node.UID != attribute.NodeUID || node.Revision != attribute.NodeRevision {
			return nil, errors.New("目录属性与 NodeRecord 身份或 revision 不一致")
		}
		if node.State != meta.NodeActive && node.State != meta.NodeJoining {
			return nil, errors.New("控制目录包含不允许的节点状态")
		}
		current[i] = meta.CatalogNode{Node: node.Clone(), Attributes: attribute}
	}
	if _, err := meta.CatalogCurrentDigest(current); err != nil {
		return nil, err
	}
	return current, nil
}

func readCatalogAttributes(bucket *bolt.Bucket) ([]meta.NodeAttributes, error) {
	if bucket == nil {
		return nil, errors.New("catalog_attributes_v1 bucket 缺失")
	}
	attributes := make([]meta.NodeAttributes, 0, 16)
	bytesRead := 0
	cursor := bucket.Cursor()
	for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
		if len(attributes) >= MaxClusterNodes || len(raw) == 0 || len(raw) > maxCatalogAttributeBytes || bytesRead > maxCatalogAttributesRead-len(raw) {
			return nil, errors.New("目录属性清单超过条数或字节资源上限")
		}
		var attribute meta.NodeAttributes
		if err := decodeState(raw, &attribute); err != nil {
			return nil, err
		}
		if !bytes.Equal(key, []byte(attribute.NodeUID)) || attribute.Validate() != nil {
			return nil, errors.New("目录属性 key 与对象身份不一致或属性无效")
		}
		if len(attributes) > 0 && attributes[len(attributes)-1].NodeUID >= attribute.NodeUID {
			return nil, errors.New("目录属性 UID 未严格升序")
		}
		attributes = append(attributes, attribute)
		bytesRead += len(raw)
	}
	return attributes, nil
}

// MetaVoterNodes 返回 identity 中绑定的初始 voter NodeUID，不从 ReplicaID 推导。
func (v *boltReadView) MetaVoterNodes() ([]meta.NodeUID, error) {
	if !v.metaIdentityBound {
		return nil, errors.New("Meta voter NodeUID 缺少已校验的 Identity")
	}
	return append([]meta.NodeUID(nil), v.metaVoterNodes...), nil
}

func (v *boltReadView) controlCatalogSnapshot() (meta.CatalogSnapshot, bool, error) {
	feature, found := v.CatalogFeature()
	if err := v.Error(); err != nil {
		return meta.CatalogSnapshot{}, false, err
	}
	if !found {
		return meta.CatalogSnapshot{}, false, nil
	}
	if _, found := v.CatalogBootstrap(); !found {
		return meta.CatalogSnapshot{}, false, errors.Join(v.Error(), errors.New("目录 bootstrap 快照缺失"))
	}
	current, err := v.CatalogCurrentNodes()
	if err != nil {
		return meta.CatalogSnapshot{}, false, err
	}
	state, stateFound := v.CatalogState()
	if err := v.Error(); err != nil || !stateFound {
		return meta.CatalogSnapshot{}, false, errors.Join(err, errors.New("目录 current state 缺失"))
	}
	snapshot := meta.CatalogSnapshot{Feature: feature, State: state, Nodes: make([]meta.CatalogNode, len(current))}
	for i, node := range current {
		snapshot.Nodes[i] = meta.CatalogNode{Node: node.Node.Clone(), Attributes: node.Attributes}
	}
	return snapshot.Clone(), true, nil
}

func writeCatalogMutation(tx *bolt.Tx, batch meta.MutationBatch) error {
	if batch.CatalogFeatureWrite != nil {
		if err := putStateValue(tx.Bucket(bucketCatalog), catalogFeatureKey, *batch.CatalogFeatureWrite); err != nil {
			return err
		}
	}
	for _, attributes := range batch.CatalogAttributeWrites {
		if err := putStateValue(tx.Bucket(bucketCatalogAttributes), []byte(attributes.NodeUID), attributes); err != nil {
			return err
		}
	}
	if batch.CatalogBootstrapWrite != nil {
		if err := putStateValue(tx.Bucket(bucketCatalogBootstrap), catalogBootstrapKey, *batch.CatalogBootstrapWrite); err != nil {
			return err
		}
	}
	if batch.CatalogStateWrite != nil {
		if err := putStateValue(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, *batch.CatalogStateWrite); err != nil {
			return err
		}
	}
	return nil
}

// validateCatalogMutation 独立于 reducer 检查 feature、属性、审计和首次回执的同事务关系。
func validateCatalogMutation(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	if batch.InitialCatalogWrite != nil {
		return validateGenesisCatalogMutation(tx, view, batch, index)
	}
	_, enabled := view.CatalogFeature()
	if err := view.Error(); err != nil {
		return err
	}
	if enabled && batch.CatalogFeatureWrite == nil && batch.CatalogBootstrapWrite == nil && len(batch.EnrollmentIntentWrites)+len(batch.EnrollmentExecutionWrites)+len(batch.EnrollmentNodeIndexWrites) == 0 {
		return validateCatalogNodeMutation(view, batch, index)
	}

	if len(batch.EnrollmentIntentWrites) != 0 || len(batch.EnrollmentExecutionWrites) != 0 || len(batch.EnrollmentNodeIndexWrites) != 0 {
		if batch.CatalogFeatureWrite != nil || batch.CatalogBootstrapWrite != nil {
			return errors.New("登记 mutation 不能重写目录启用事实")
		}
		return nil
	}
	if batch.CatalogFeatureWrite == nil && len(batch.CatalogAttributeWrites) == 0 {
		for _, audit := range batch.AuditWrites {
			if audit.Kind == meta.CmdEnableControlCatalog && audit.Result.Code == meta.CodeApplied {
				return errors.New("已应用目录启用缺少 feature 与属性写入")
			}
		}
		if batch.CatalogBootstrapWrite != nil || batch.CatalogStateWrite != nil {
			return errors.New("bootstrap/current state 写必须属于目录启用或登记")
		}
		_, found := view.CatalogFeature()
		if view.Error() != nil {
			return view.Error()
		}
		if found && len(batch.NodeWrites) != 0 {
			return errors.New("目录启用后不允许旧节点写入")
		}
		return nil
	}
	if batch.CatalogFeatureWrite == nil || batch.CatalogBootstrapWrite == nil || batch.CatalogStateWrite == nil || len(batch.CatalogAttributeWrites) == 0 {
		return errors.New("目录启用必须同时写入 feature 与完整属性集合")
	}
	feature := *batch.CatalogFeatureWrite
	if feature.Revision != 1 || feature.EnableActionID == "" || feature.CommitPosition != (queue.Position{Index: index}) {
		return errors.New("目录 feature revision、action 或提交位置无效")
	}
	bootstrap := *batch.CatalogBootstrapWrite
	if err := bootstrap.Validate(); err != nil || !reflect.DeepEqual(bootstrap.Attributes, batch.CatalogAttributeWrites) {
		return errors.Join(err, errors.New("目录 bootstrap 快照必须与初始属性写一致"))
	}
	state := *batch.CatalogStateWrite
	if err := state.Validate(); err != nil || state.Revision != 1 || state.NodeCount != uint32(len(batch.CatalogAttributeWrites)) || state.LastActionID != feature.EnableActionID || state.CommitPosition != feature.CommitPosition {
		return errors.Join(err, errors.New("初始 CatalogState 与 feature/属性不一致"))
	}
	if _, found := view.CatalogFeature(); found || view.Error() != nil {
		return errors.New("目录 feature 只能首次创建")
	}
	if len(batch.CatalogAttributeWrites) > 1024 {
		return errors.New("目录属性数量超过上限")
	}
	attributeBytes := 0
	for i, attribute := range batch.CatalogAttributeWrites {
		if err := attribute.Validate(); err != nil {
			return err
		}
		raw, err := marshalState(attribute)
		if err != nil || len(raw) > maxCatalogAttributeBytes || attributeBytes > maxCatalogAttributesRead-len(raw) {
			return errors.Join(err, errors.New("目录属性写入超过单条或总字节预算"))
		}
		attributeBytes += len(raw)
		if i > 0 && batch.CatalogAttributeWrites[i-1].NodeUID >= attribute.NodeUID {
			return errors.New("目录属性写入必须按 NodeUID 严格升序")
		}
		if tx.Bucket(bucketCatalogAttributes).Get([]byte(attribute.NodeUID)) != nil {
			return errors.New("目录属性 key 已存在")
		}
	}
	if len(batch.NodeWrites) != 0 || len(batch.QueueWrites) != 0 || len(batch.PartitionWrites) != 0 || len(batch.NameWrites) != 0 || len(batch.UsedIDWrites) != 0 || len(batch.CreationWrites) != 0 || len(batch.ReadinessWrites) != 0 || batch.SecurityWrite != nil || len(batch.CredentialWrites) != 0 || len(batch.RoleWrites) != 0 || len(batch.EpochWrites) != 0 || len(batch.ServiceWrites)+len(batch.ServiceSessionWrites) != 0 || len(batch.EnforcementWrites) != 0 || len(batch.PolicyRolloutWrites) != 0 || len(batch.ReplicaReplacementWrites) != 0 || len(batch.EnrollmentIntentWrites) != 0 || len(batch.EnrollmentExecutionWrites) != 0 || len(batch.EnrollmentNodeIndexWrites) != 0 {
		return errors.New("目录启用批次不得混入其他状态写入")
	}
	if len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 {
		return errors.New("目录启用必须原子写入唯一 audit 与 receipt")
	}
	audit := batch.AuditWrites[0]
	receipt := batch.ActionWrites[0]
	if audit.Kind != meta.CmdEnableControlCatalog || audit.Result.Code != meta.CodeApplied || audit.Result.ActionID != feature.EnableActionID || audit.Context.ActionID != feature.EnableActionID || audit.Position != feature.CommitPosition || audit.AfterCatalog == nil || audit.AfterCatalogState == nil || *audit.AfterCatalogState != state {
		return errors.New("目录启用 Audit 与 feature 不一致")
	}
	if receipt.ActionID != feature.EnableActionID || receipt.AuditSequence != audit.Sequence || receipt.FirstResult != audit.Result || receipt.Fingerprint != audit.Fingerprint {
		return errors.New("目录启用 ActionReceipt 与 Audit 不一致")
	}
	digest, err := meta.CatalogAttributesDigest(batch.CatalogAttributeWrites)
	if err != nil || digest != feature.AttributesHash {
		return errors.Join(err, errors.New("目录属性摘要与 feature 不一致"))
	}
	summary := meta.CatalogAuditSummary{Revision: feature.Revision, NodeCount: uint32(len(batch.CatalogAttributeWrites)), AttributesHash: digest}
	if !reflect.DeepEqual(*audit.AfterCatalog, summary) {
		return errors.New("目录审计摘要与目录 feature 不一致")
	}
	nodes, err := view.CatalogNodes()
	if err != nil {
		return err
	}
	if len(nodes) != len(batch.CatalogAttributeWrites) {
		return errors.New("目录属性必须与现存 NodeRecord 一一对应")
	}
	voters, err := view.MetaVoterNodes()
	if err != nil {
		return err
	}
	nodeSet := make(map[meta.NodeUID]struct{}, len(nodes))
	for _, node := range nodes {
		nodeSet[node.UID] = struct{}{}
	}
	voterSet := make(map[meta.NodeUID]struct{}, len(voters))
	for _, voter := range voters {
		if _, exists := nodeSet[voter]; !exists {
			return errors.New("初始 Meta voter 缺少对应 NodeRecord")
		}
		if _, exists := voterSet[voter]; exists {
			return errors.New("初始 Meta voters 含重复 NodeUID")
		}
		voterSet[voter] = struct{}{}
	}
	for i, node := range nodes {
		attribute := batch.CatalogAttributeWrites[i]
		if node.State != meta.NodeActive || node.UID != attribute.NodeUID || node.Revision != attribute.NodeRevision {
			return errors.New("目录清单必须完整匹配 ACTIVE NodeRecord revision")
		}
		_, isVoter := voterSet[node.UID]
		if isVoter != (attribute.Roles&meta.NodeRoleController != 0) {
			return errors.New("目录 controller 角色必须与初始 Meta voter 身份一致")
		}
	}
	current := make([]meta.CatalogNode, len(nodes))
	for i, node := range nodes {
		current[i] = meta.CatalogNode{Node: node, Attributes: batch.CatalogAttributeWrites[i]}
	}
	currentDigest, err := meta.CatalogCurrentDigest(current)
	if err != nil || state.ContentDigest != currentDigest {
		return errors.Join(err, errors.New("初始 CatalogState 内容摘要不匹配"))
	}
	return nil
}

func validateCatalogState(tx *bolt.Tx, logical meta.StateMeta, initialPeers []Peer) error {
	feature, found, err := readCatalogFeature(tx.Bucket(bucketCatalog))
	if err != nil {
		return err
	}
	attributes, err := readCatalogAttributes(tx.Bucket(bucketCatalogAttributes))
	if err != nil {
		return err
	}
	var bootstrap meta.CatalogBootstrapSnapshot
	bootstrapFound, err := readCatalogSingleton(tx.Bucket(bucketCatalogBootstrap), catalogBootstrapKey, maxCatalogAttributesRead, &bootstrap)
	if err != nil {
		return err
	}
	var state meta.CatalogState
	stateFound, err := readCatalogSingleton(tx.Bucket(bucketCatalogCurrentState), catalogStateKey, maxCatalogStateBytes, &state)
	if err != nil {
		return err
	}
	if !found {
		if len(attributes) != 0 || bootstrapFound || stateFound {
			return errors.New("目录未启用时存在孤儿属性、bootstrap 或 state")
		}
		if logical.InitialCatalogPresent {
			return errors.New("Genesis 初始目录缺少当前控制目录")
		}
		return nil
	}
	if feature.Revision != 1 || feature.CommitPosition.Index == 0 || feature.CommitPosition.Ordinal != 0 || feature.CommitPosition.Index > logical.AppliedPosition.Index || !bootstrapFound || !stateFound {
		return errors.New("目录 feature、bootstrap 或 state 缺失或无效")
	}
	// 永久 ID 的精确 marker 是存储格式约束，不能只依赖视图的存在性判断。
	for _, attr := range attributes {
		key, err := encodeUsedID(meta.UsedID{Kind: meta.IDNode, Value: string(attr.NodeUID)})
		if err != nil || !bytes.Equal(tx.Bucket(bucketUsedIDs).Get(key), []byte{1}) {
			return errors.Join(err, errors.New("当前目录节点永久 ID marker 缺失或无效"))
		}
	}
	// 存储层独立验证原始编码、精确键和值预算，业务关系复用纯域验证。
	view := newBoltReadView(tx)
	view.meta = logical
	view.metaIdentityBound = true
	view.metaInitialPeers = append([]Peer(nil), initialPeers...)
	for _, peer := range initialPeers {
		view.metaVoterNodes = append(view.metaVoterNodes, peer.NodeUID)
	}
	if err := meta.ValidateCurrentCatalog(view); err != nil {
		return err
	}
	// 存储层仍独立核验首次启用及最近目录回执的原始审计链接。
	for _, action := range []meta.ActionID{feature.EnableActionID, state.LastActionID} {
		if action == "" {
			continue
		}
		receipt, found := view.Action(action)
		if !found {
			return errors.Join(view.Error(), errors.New("目录关联 ActionReceipt 缺失"))
		}
		if err := validateStoredAction(tx, logical, action, receipt); err != nil {
			return err
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found {
			return errors.Join(view.Error(), errors.New("目录关联 Audit 缺失"))
		}
		if err := validateAuditRecord(audit, logical); err != nil {
			return err
		}
		if action == state.LastActionID && (audit.AfterCatalogState == nil || *audit.AfterCatalogState != state) {
			return errors.New("最近目录 state 与持久化审计不匹配")
		}
	}
	return view.Error()
}

func validateGenesisCatalogMutation(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	if view.meta != (meta.StateMeta{}) || batch.MetaWrite == nil || batch.CatalogFeatureWrite == nil || batch.CatalogBootstrapWrite == nil || batch.CatalogStateWrite == nil {
		return errors.New("Genesis 初始目录必须原子建立 feature、bootstrap、属性与 state")
	}
	if len(batch.AuditWrites)+len(batch.ActionWrites)+len(batch.EnrollmentIntentWrites)+len(batch.EnrollmentExecutionWrites)+len(batch.EnrollmentNodeIndexWrites) != 0 {
		return errors.New("Genesis 目录不能携带管理员回执、审计或登记写")
	}
	for _, name := range [][]byte{bucketCatalog, bucketCatalogAttributes, bucketCatalogBootstrap, bucketCatalogCurrentState} {
		bucket := tx.Bucket(name)
		if bucket == nil {
			return errors.New("Genesis 目录 bucket 缺失")
		}
		if key, _ := bucket.Cursor().First(); key != nil {
			return errors.New("Genesis 目录 bucket 必须为空")
		}
	}
	attrs := make([]meta.NodeAttributes, len(batch.InitialCatalogWrite.Members))
	nodes := make(map[meta.NodeUID]meta.NodeRecord, len(batch.NodeWrites))
	for _, node := range batch.NodeWrites {
		nodes[node.UID] = node
	}
	for i, member := range batch.InitialCatalogWrite.Members {
		attrs[i] = meta.NodeAttributes{NodeUID: member.NodeUID, NodeRevision: 1, Roles: member.Roles, FaultDomain: member.FaultDomain}
	}
	sort.Slice(attrs, func(i, j int) bool { return attrs[i].NodeUID < attrs[j].NodeUID })
	if !reflect.DeepEqual(attrs, batch.CatalogAttributeWrites) || !reflect.DeepEqual(attrs, batch.CatalogBootstrapWrite.Attributes) {
		return errors.New("Genesis 目录属性必须精确来自 InitialCatalog")
	}
	current := make([]meta.CatalogNode, len(attrs))
	for i, attr := range attrs {
		node, found := nodes[attr.NodeUID]
		if !found {
			return errors.New("Genesis 目录缺少节点")
		}
		current[i] = meta.CatalogNode{Node: node, Attributes: attr}
	}
	attrDigest, err := meta.CatalogAttributesDigest(attrs)
	if err != nil {
		return err
	}
	digest, err := meta.CatalogCurrentDigest(current)
	if err != nil {
		return err
	}
	position := queue.Position{Index: index}
	if batch.MetaWrite.GenesisPosition != position || *batch.CatalogFeatureWrite != (meta.CatalogFeature{Revision: 1, CommitPosition: position, AttributesHash: attrDigest}) || *batch.CatalogStateWrite != (meta.CatalogState{Revision: 1, NodeCount: uint32(len(attrs)), ContentDigest: digest, CommitPosition: position}) {
		return errors.New("Genesis 目录 feature/state 必须精确绑定初始属性、节点和 Genesis 位置")
	}
	return nil
}

func validateCatalogNodeMutation(view *boltReadView, batch meta.MutationBatch, index uint64) error {
	hasWrites := len(batch.NodeWrites)+len(batch.CatalogAttributeWrites) != 0 || batch.CatalogStateWrite != nil
	if !hasWrites {
		for _, audit := range batch.AuditWrites {
			if audit.AfterCatalogState != nil || (audit.Kind == meta.CmdActivateNode || audit.Kind == meta.CmdUpdateNodeEndpoints) && audit.Result.Code == meta.CodeApplied {
				return errors.New("成功节点变更缺少原子目录写集")
			}
		}
		return nil
	}
	if len(batch.NodeWrites) != 1 || len(batch.CatalogAttributeWrites) != 1 || batch.CatalogStateWrite == nil || len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 {
		return errors.New("目录节点变更必须精确包含唯一节点、属性、state、审计和回执")
	}
	if len(batch.QueueWrites)+len(batch.PartitionWrites)+len(batch.NameWrites)+len(batch.UsedIDWrites)+len(batch.CreationWrites)+len(batch.ReadinessWrites)+len(batch.CredentialWrites)+len(batch.RoleWrites)+len(batch.EpochWrites)+len(batch.ServiceWrites)+len(batch.ServiceSessionWrites)+len(batch.EnforcementWrites)+len(batch.PolicyRolloutWrites)+len(batch.ReplicaReplacementWrites) != 0 || batch.SecurityWrite != nil {
		return errors.New("目录节点变更不能携带无关写入")
	}
	audit := batch.AuditWrites[0]
	node := batch.NodeWrites[0]
	attr := batch.CatalogAttributeWrites[0]
	state := *batch.CatalogStateWrite
	if (audit.Kind != meta.CmdActivateNode && audit.Kind != meta.CmdUpdateNodeEndpoints) || audit.Result.Code != meta.CodeApplied || audit.AfterCatalogState == nil || *audit.AfterCatalogState != state || audit.Position != (queue.Position{Index: index}) || state.LastActionID != audit.Context.ActionID || state.CommitPosition != audit.Position {
		return errors.New("目录节点变更与成功审计不匹配")
	}
	if _, exists := view.Action(audit.Context.ActionID); exists {
		return errors.New("重放不能重写当前目录")
	}
	receipt := batch.ActionWrites[0]
	if receipt.ActionID != audit.Context.ActionID || receipt.Fingerprint != audit.Fingerprint || receipt.AuditSequence != audit.Sequence || receipt.FirstResult != audit.Result {
		return errors.New("目录节点变更回执与审计不匹配")
	}
	old, found := view.Node(node.UID)
	if !found || old.Revision == ^uint64(0) || node.Revision != old.Revision+1 || audit.BeforeNode == nil || audit.AfterNode == nil || *audit.BeforeNode != old || *audit.AfterNode != node {
		return errors.New("目录节点变更必须匹配前后节点并递增 revision")
	}
	// 两种节点命令只允许各自的状态转换，不能借目录演进偷改其他节点字段。
	if audit.Kind == meta.CmdActivateNode {
		if old.State != meta.NodeJoining || node.State != meta.NodeActive || node.Endpoints != old.Endpoints || node.Binding != old.Binding {
			return errors.New("节点激活只能将 JOINING 改为 ACTIVE 并保持端点与绑定")
		}
	} else if node.State != old.State {
		return errors.New("端点更新不能改变节点状态")
	}
	oldAttr, found := view.CatalogAttributes(node.UID)
	if !found || attr.NodeUID != node.UID || attr.NodeRevision != node.Revision || attr.Roles != oldAttr.Roles || attr.FaultDomain != oldAttr.FaultDomain || attr.Validate() != nil || node.Validate() != nil {
		return errors.New("目录节点变更不能改变角色、故障域或身份")
	}
	prior, found := view.CatalogState()
	if !found || prior.Revision == ^uint64(0) || state.Validate() != nil || state.Revision != prior.Revision+1 || state.NodeCount != prior.NodeCount {
		return errors.New("目录节点变更 state 必须精确递增")
	}
	current, err := view.CatalogCurrentNodes()
	if err != nil {
		return err
	}
	for i := range current {
		if current[i].Node.UID == node.UID {
			current[i] = meta.CatalogNode{Node: node, Attributes: attr}
		}
	}
	digest, err := meta.CatalogCurrentDigest(current)
	if err != nil || digest != state.ContentDigest {
		return errors.Join(err, errors.New("目录节点变更摘要与候选投影不匹配"))
	}
	return view.Error()
}
