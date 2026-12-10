package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

const (
	QueryOwnDataAssignments  QueryKind = "OWN_DATA_ASSIGNMENTS"
	QueryOwnDataTopology     QueryKind = "OWN_DATA_TOPOLOGY"
	QueryOwnDataPolicy       QueryKind = "OWN_DATA_POLICY"
	MaxOwnDataAssignmentPage           = 32
)

// readOwnDataLayout把当前claim、目录角色和布局放在同一个原生事务内读取。
// 此查询不返回凭据或一般Meta权限；无匹配当前主体时不返回任何布局。
func readOwnDataLayout(tx *bolt.Tx, view *boltReadView, query Query) (ReadValue, error) {
	claim := query.Authority.Claim
	if claim.ClusterUID != view.meta.ClusterUID || claim.MetaGroupUID != view.meta.MetaGroupUID {
		return ReadValue{}, nil
	}
	head, found := view.ServiceSession(claim.Instance.NodeUID)
	if err := view.Error(); err != nil {
		return ReadValue{}, err
	}
	if !found || head.Instance != claim.Instance || head.PublicKey != claim.PublicKey || head.ClaimActionID != claim.ActionID || head.ClaimPosition != claim.Position {
		return ReadValue{}, nil
	}
	node, found := view.Node(claim.Instance.NodeUID)
	if err := view.Error(); err != nil {
		return ReadValue{}, err
	}
	if !found || node.State != meta.NodeActive {
		return ReadValue{}, nil
	}
	attributes, found := view.CatalogAttributes(node.UID)
	if err := view.Error(); err != nil {
		return ReadValue{}, err
	}
	if !found || attributes.NodeRevision != node.Revision {
		return ReadValue{}, errors.New("自身布局缺少同版本目录属性")
	}
	if attributes.Roles&meta.NodeRoleData == 0 {
		return ReadValue{}, nil
	}
	service, registered := view.ServiceInstance(claim.Instance)
	if err := view.Error(); err != nil {
		return ReadValue{}, err
	}
	if registered && service.Stop != nil {
		return ReadValue{}, nil
	}
	value := ReadValue{Found: true, Node: &node, ServiceSession: &head, NodeAttributes: []meta.NodeDirectoryAttributes{{Source: meta.NodeAttributesControlCatalog, Attributes: attributes}}}
	if query.Kind == QueryOwnReplicaRetirement {
		retirement, err := readOwnReplicaRetirement(view, node.UID, query.ActionID)
		if err != nil || retirement == nil {
			return ReadValue{}, err
		}
		value.ReplicaRetirement = retirement
		return value, nil
	}
	if query.Kind == QueryOwnReplicaReplacement {
		projection, topology, err := readReplicaJoinProjection(tx, view.meta, node.UID, query.ActionID)
		if err != nil {
			return ReadValue{}, err
		}
		if projection == nil {
			return ReadValue{}, nil
		}
		targetAttrs, ok := view.CatalogAttributes(projection.Target.UID)
		if view.Error() != nil {
			return ReadValue{}, view.Error()
		}
		if !ok || targetAttrs.NodeRevision != projection.Target.Revision || targetAttrs.Roles&meta.NodeRoleData == 0 {
			return ReadValue{}, nil
		}
		value.ReplicaJoin, value.Topology = projection, topology
		return value, nil
	}
	if query.Kind == QueryOwnDataPolicy {
		records, err := pendingPolicyRollouts(tx)
		if err != nil {
			return ReadValue{}, err
		}
		value.PendingPolicyRollouts = []meta.PolicyRolloutRecord{}
		bytes := 0
		for _, record := range records {
			topology, found, err := readQueueTopology(tx, record.QueueUID)
			if err != nil {
				return ReadValue{}, err
			}
			if !found {
				continue
			}
			assigned := false
			for _, part := range topology.Partitions {
				for _, replica := range part.Replicas {
					assigned = assigned || replica.NodeUID == node.UID
				}
			}
			if !assigned {
				continue
			}
			raw, err := marshalState(record)
			if err != nil {
				return ReadValue{}, err
			}
			bytes += len(raw)
			if bytes > 8<<20 {
				return ReadValue{}, errors.New("自身活动策略超过8MiB预算")
			}
			value.PendingPolicyRollouts = append(value.PendingPolicyRollouts, record)
		}
		return value, nil
	}
	if query.Kind == QueryOwnDataControl {
		return readOwnDataControl(tx, view, query, value)
	}
	if query.Kind == QueryOwnDataAssignments {
		page, err := readNodeAssignments(tx, node.UID, query.Cursor, query.Limit)
		if err != nil {
			return ReadValue{}, err
		}
		value.Assignments = ptrNodeAssignments(page)
		return value, nil
	}
	topology, found, err := readQueueTopology(tx, query.QueueUID)
	if err != nil || !found {
		return ReadValue{}, err
	}
	for _, part := range topology.Partitions {
		for _, replica := range part.Replicas {
			if replica.NodeUID == node.UID {
				value.Topology = ptrQueueTopology(topology)
				return value, nil
			}
		}
	}
	return ReadValue{}, nil
}
