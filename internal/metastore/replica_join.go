package metastore

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

const QueryOwnReplicaReplacement QueryKind = "OWN_REPLICA_REPLACEMENT"

// ReplicaJoinView仅描述同一意图的复制准备来源，不授予业务或通用Meta权限。
type ReplicaJoinView struct {
	Replacement       meta.ReplicaReplacementRecord
	Genesis           meta.DataGenesisOrigin
	OriginalReadiness []meta.ReplicaReadiness
	Target            meta.NodeRecord
	// CurrentClaims 仅含本次替换四个参与者中已取得当前代次且仍可参与复制的节点。
	CurrentClaims []meta.ServiceClaim
}

func (v ReplicaJoinView) Clone() ReplicaJoinView {
	v.Replacement = v.Replacement.Clone()
	v.Genesis = v.Genesis.Clone()
	v.Target = v.Target.Clone()
	v.CurrentClaims = slices.Clone(v.CurrentClaims)
	v.OriginalReadiness = slices.Clone(v.OriginalReadiness)
	for i := range v.OriginalReadiness {
		v.OriginalReadiness[i] = v.OriginalReadiness[i].Clone()
	}
	return v
}

func (v ReplicaJoinView) Validate(t QueueTopology, subject meta.NodeUID) error {
	r := v.Replacement
	if r.Validate() != nil || v.Genesis.Validate() != nil || len(v.Genesis.Replicas) != 3 || t.Definition.Validate() != nil || t.Definition.UID != r.QueueUID || t.Definition.Revision != r.QueueRevision || t.Definition.LifecycleEpoch != r.LifecycleEpoch || t.Definition.Mode != queue.ModeActive || t.Definition.RF != 3 || len(t.Partitions) != len(t.Definition.Partitions) {
		return errors.New("加入意图与当前源队列不一致")
	}
	allowed := subject == r.TargetNodeUID
	for _, p := range r.SourceReplicas {
		allowed = allowed || p.NodeUID == subject
	}
	if !allowed {
		return errors.New("调用者不是源或目标副本")
	}
	var source *meta.PartitionDefinition
	wantNodes := make(map[meta.NodeUID]bool)
	for i, p := range t.Partitions {
		if p.ValidateFor(t.Definition) != nil || p.UID != t.Definition.Partitions[i] {
			return errors.New("加入源拓扑不完整")
		}
		for _, replica := range p.Replicas {
			wantNodes[replica.NodeUID] = true
		}
		if p.UID == r.PartitionUID {
			copy := p
			source = &copy
		}
	}
	if len(t.Nodes) != len(wantNodes) {
		return errors.New("加入源目录未完整覆盖当前拓扑")
	}
	for i, node := range t.Nodes {
		if node.Validate() != nil || node.State != meta.NodeActive || !wantNodes[node.UID] || i > 0 && t.Nodes[i-1].UID >= node.UID {
			return errors.New("加入源目录不是完整规范成员集合")
		}
	}
	if source == nil || source.OwnerGroupUID != r.OwnerGroupUID || source.State != meta.PartitionActive || source.PlacementEpoch != r.SourcePlacementEpoch || !slices.Equal(source.Replicas, r.SourceReplicas) {
		return errors.New("加入源放置已变化")
	}
	wantScope := logcodec.Scope{ClusterUID: string(r.ClusterUID), QueueUID: r.QueueUID, PartitionUID: r.PartitionUID, OwnerGroupUID: r.OwnerGroupUID}
	if v.Genesis.Scope != wantScope || t.Creation == nil || t.Creation.AttemptID != v.Genesis.AttemptID {
		return errors.New("加入Genesis不是原组来源")
	}
	origin, err := meta.DataGenesisFromReadiness(wantScope, t.Creation.AttemptID, v.OriginalReadiness)
	if err != nil || !reflect.DeepEqual(origin, v.Genesis) {
		return errors.New("加入Genesis未由完整原回执证明")
	}
	if v.Target.Validate() != nil || v.Target.UID != r.TargetNodeUID || v.Target.State != meta.NodeActive || v.Target.Revision != r.TargetNodeRevision || v.Target.Endpoints != r.TargetEndpoints || v.Target.Binding != r.TargetBinding {
		return errors.New("加入目标目录绑定已变化")
	}
	if len(v.CurrentClaims) > 4 {
		return errors.New("替换参与者身份超过预算")
	}
	for i, c := range v.CurrentClaims {
		eligible := c.Instance.NodeUID == r.TargetNodeUID || slices.ContainsFunc(r.SourceReplicas, func(m meta.ReplicaPlacement) bool { return m.NodeUID == c.Instance.NodeUID })
		if !eligible || c.Validate() != nil || c.ClusterUID != r.ClusterUID || c.MetaGroupUID != r.MetaGroupUID || i > 0 && v.CurrentClaims[i-1].Instance.NodeUID >= c.Instance.NodeUID {
			return errors.New("替换参与者当前身份无效")
		}
	}
	return nil
}

// readReplicaJoinProjection只构建原生当前来源；调用者仍须在同事务核当前Claim及目录角色。
func readReplicaJoinProjection(tx *bolt.Tx, logical meta.StateMeta, subject meta.NodeUID, action meta.ActionID) (*ReplicaJoinView, *QueueTopology, error) {
	r, found, err := readReplicaReplacement(tx, logical, action)
	if err != nil || !found {
		return nil, nil, err
	}
	allowed := subject == r.TargetNodeUID
	for _, replica := range r.SourceReplicas {
		allowed = allowed || replica.NodeUID == subject
	}
	if !allowed {
		return nil, nil, nil
	}
	active, ok, err := readActiveReplicaReplacement(tx, logical, r.PartitionUID)
	if err != nil {
		return nil, nil, err
	}
	if !ok || !reflect.DeepEqual(active, r) {
		return nil, nil, nil
	}
	topology, ok, err := readQueueTopology(tx, r.QueueUID)
	if err != nil {
		return nil, nil, err
	}
	if !ok || topology.Creation == nil {
		return nil, nil, nil
	}
	// 正式放置和切换证明已在同一事务提交。等待旧副本封口时，活动意图仍存在，准备查询应正常未命中。
	for _, cutover := range topology.Cutovers {
		if cutover.Intent.ActionID == r.ActionID {
			return nil, nil, nil
		}
	}
	view := &boltReadView{tx: tx, meta: logical}
	target, ok := view.Node(r.TargetNodeUID)
	if view.Error() != nil {
		return nil, nil, view.Error()
	}
	if !ok {
		return nil, nil, nil
	}
	scope := logcodec.Scope{ClusterUID: string(r.ClusterUID), QueueUID: r.QueueUID, PartitionUID: r.PartitionUID, OwnerGroupUID: r.OwnerGroupUID}
	origin, receipts, err := readDataGenesis(tx, scope, topology.Creation.AttemptID)
	if err != nil {
		return nil, nil, err
	}
	projection := ReplicaJoinView{Replacement: r, Genesis: origin, OriginalReadiness: receipts, Target: target}
	participants := []meta.NodeUID{target.UID}
	for _, member := range r.SourceReplicas {
		participants = append(participants, member.NodeUID)
	}
	slices.Sort(participants)
	for _, uid := range participants {
		head, found := view.ServiceSession(uid)
		if !found {
			if err := view.Error(); err != nil {
				return nil, nil, err
			}
			continue
		}
		if head.Validate() != nil || head.NodeUID != uid || head.ClusterUID != logical.ClusterUID || head.ClaimPosition.Compare(logical.AppliedPosition) > 0 {
			return nil, nil, errors.New("替换参与者的当前会话记录不一致")
		}
		node, ok := view.Node(uid)
		attrs, hasAttrs := view.CatalogAttributes(uid)
		service, registered := view.ServiceInstance(head.Instance)
		if err := view.Error(); err != nil {
			return nil, nil, err
		}
		if !ok || node.State != meta.NodeActive || !hasAttrs || attrs.NodeRevision != node.Revision || attrs.Roles&meta.NodeRoleData == 0 || registered && (service.Stop != nil || service.PublicKey != head.PublicKey) {
			continue
		}
		projection.CurrentClaims = append(projection.CurrentClaims, meta.ServiceClaim{ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: head.Instance, PublicKey: head.PublicKey, ActionID: head.ClaimActionID, Position: head.ClaimPosition})
	}
	if err := projection.Validate(topology, subject); err != nil {
		return nil, nil, fmt.Errorf("原替换动作不能生成join投影: %w", err)
	}
	return &projection, &topology, nil
}

// readDataGenesis有界读取完整原始回执；不得从当前放置选择部分旧回执生成新Genesis。
func readDataGenesis(tx *bolt.Tx, scope logcodec.Scope, attempt meta.AttemptID) (meta.DataGenesisOrigin, []meta.ReplicaReadiness, error) {
	fail := func(err error) (meta.DataGenesisOrigin, []meta.ReplicaReadiness, error) {
		return meta.DataGenesisOrigin{}, nil, err
	}
	if tx == nil || attempt == (meta.AttemptID{}) {
		return fail(errors.New("原Genesis事务或attempt缺失"))
	}
	bucket := tx.Bucket(bucketReplicaReadiness)
	if bucket == nil {
		return fail(errors.New("原Genesis回执桶缺失"))
	}
	key := readinessRecordKey(attempt, scope.PartitionUID, 0)
	prefix := key[:len(key)-8]
	cursor := bucket.Cursor()
	receipts := make([]meta.ReplicaReadiness, 0, 3)
	for key, raw := cursor.Seek(prefix); key != nil && bytes.HasPrefix(key, prefix); key, raw = cursor.Next() {
		if len(receipts) >= 3 || len(key) != len(prefix)+8 || len(raw) > 8<<10 {
			return fail(errors.New("原Genesis回执超预算或键损坏"))
		}
		var receipt meta.ReplicaReadiness
		if err := decodeState(raw, &receipt); err != nil {
			return fail(err)
		}
		if !bytes.Equal(key, readinessRecordKey(attempt, scope.PartitionUID, receipt.ReplicaID)) {
			return fail(errors.New("原Genesis回执键与身份不一致"))
		}
		receipts = append(receipts, receipt.Clone())
	}
	origin, err := meta.DataGenesisFromReadiness(scope, attempt, receipts)
	if err != nil {
		return fail(err)
	}
	return origin, receipts, nil
}
