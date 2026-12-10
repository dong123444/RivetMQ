package metastore

import (
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

const (
	// MaxClusterNodes 限定单次权威节点清单的最大条数。
	MaxClusterNodes = 1024
	// MaxClusterNodeReadBytes 限定单次权威节点清单的序列化预算。
	MaxClusterNodeReadBytes = 4 << 20
)

var errClusterNodesResource = errors.New("集群节点清单超过资源上限")

// NodeBootstrapView 只包含已登记数据节点自身的当前事实与原始操作摘要。
type NodeBootstrapView struct {
	Node       meta.NodeRecord
	Attributes meta.NodeDirectoryAttributes
	Operation  meta.OperationView
}

// Clone 深复制操作执行摘要，避免读者修改共享投影。
func (v NodeBootstrapView) Clone() NodeBootstrapView {
	v.Node = v.Node.Clone()
	v.Operation = v.Operation.Clone()
	return v
}

// Validate 校验只允许 data-only 节点及其成功的原始登记操作摘要。
func (v NodeBootstrapView) Validate() error {
	if err := v.Node.Validate(); err != nil {
		return err
	}
	if err := v.Attributes.Validate(); err != nil {
		return err
	}
	if err := v.Operation.Validate(); err != nil {
		return err
	}
	if v.Node.State != meta.NodeJoining && v.Node.State != meta.NodeActive {
		return errors.New("引导节点必须处于 JOINING 或 ACTIVE")
	}
	a := v.Attributes
	o := v.Operation
	if a.Source != meta.NodeAttributesControlCatalog || a.Attributes.NodeUID != v.Node.UID || a.Attributes.NodeRevision != v.Node.Revision || a.Attributes.Roles != meta.NodeRoleData {
		return errors.New("引导节点目录属性与当前 data-only 节点不匹配")
	}
	if o.Kind != meta.CmdEnrollDataNode || o.Source != meta.OperationSourceControlOperation || o.FirstResult.Code != meta.CodeApplied || o.FirstResult.NodeUID != v.Node.UID || o.FirstResult.Revision != 1 || o.Execution == nil || !meta.ValidEnrollmentPhase(o.Execution.Revision, o.Execution.Phase, o.Execution.Completed) || (v.Node.State == meta.NodeJoining) != (o.Execution.Revision == 1) {
		return errors.New("引导节点缺少成功登记的原始操作摘要")
	}
	return nil
}

// readNodeBootstrap 在同一事务内只投影目标节点及已持久化的原登记摘要。
func readNodeBootstrap(view *boltReadView, uid meta.NodeUID) (NodeBootstrapView, bool, error) {
	node, found := view.Node(uid)
	if err := view.Error(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	if !found {
		return NodeBootstrapView{}, false, nil
	}
	// 初始 Meta 成员从不使用动态登记旁路。
	for _, peer := range view.metaInitialPeers {
		if peer.NodeUID == uid {
			return NodeBootstrapView{}, false, nil
		}
	}
	_, enabled := view.CatalogFeature()
	if err := view.Error(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	if !enabled {
		return NodeBootstrapView{}, false, nil
	}
	attributes, hasAttributes := view.CatalogAttributes(uid)
	if err := view.Error(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	if !hasAttributes || attributes.NodeRevision != node.Revision {
		return NodeBootstrapView{}, false, errors.New("引导节点缺少匹配当前 revision 的目录属性")
	}
	if attributes.Roles != meta.NodeRoleData {
		return NodeBootstrapView{}, false, nil
	}
	operationID, hasIndex := view.EnrollmentOperationForNode(uid)
	if err := view.Error(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	if !hasIndex {
		// Query 已校验全库登记闭包；没有登记索引的初始目录数据节点不走旁路。
		return NodeBootstrapView{}, false, nil
	}
	intent, hasIntent := view.EnrollmentIntent(operationID)
	if err := view.Error(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	if !hasIntent || intent.NodeUID != uid || intent.ClusterUID != view.meta.ClusterUID || intent.MetaGroupUID != view.meta.MetaGroupUID || intent.CommitPosition.Index > view.meta.AppliedPosition.Index {
		return NodeBootstrapView{}, false, errors.New("引导节点登记意图缺失或 scope/位置不匹配")
	}
	if err := validateEnrollmentOperation(view.tx, view.meta, intent); err != nil {
		return NodeBootstrapView{}, false, err
	}
	operation, hasOperation, err := readOperation(view, operationID)
	if err != nil || !hasOperation {
		return NodeBootstrapView{}, false, errors.Join(err, errors.New("引导节点缺少完整原始登记操作"))
	}
	result := NodeBootstrapView{Node: node, Attributes: meta.NodeDirectoryAttributes{Attributes: attributes, Source: meta.NodeAttributesControlCatalog}, Operation: operation}
	if err := result.Validate(); err != nil {
		return NodeBootstrapView{}, false, err
	}
	return result.Clone(), true, nil
}

// readClusterNodes 在单个 bbolt 只读事务中读取完整节点清单。
func readClusterNodes(tx *bolt.Tx) ([]meta.NodeRecord, error) {
	nodes, _, err := readClusterNodesWithBytes(tx)
	return nodes, err
}

func readClusterNodesWithBytes(tx *bolt.Tx) ([]meta.NodeRecord, int, error) {
	if tx == nil || tx.Bucket(bucketNodes) == nil {
		return nil, 0, errors.New("节点状态 bucket 缺失")
	}
	bucket := tx.Bucket(bucketNodes)
	cursor := bucket.Cursor()
	nodes := make([]meta.NodeRecord, 0, 64)
	serializedBytes := 2 // JSON 数组方括号。
	for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
		if len(nodes) >= MaxClusterNodes {
			return nil, 0, errClusterNodesResource
		}
		separatorBytes := 0
		if len(nodes) > 0 {
			separatorBytes = 1 // 节点间的 JSON 逗号。
		}
		if len(raw) > MaxClusterNodeReadBytes-serializedBytes-separatorBytes {
			return nil, 0, errClusterNodesResource
		}
		var node meta.NodeRecord
		if err := decodeState(raw, &node); err != nil {
			return nil, 0, fmt.Errorf("节点状态记录损坏: %w", err)
		}
		if string(key) != string(node.UID) {
			return nil, 0, errors.New("节点状态键与记录 UID 不匹配")
		}
		if err := node.Validate(); err != nil {
			return nil, 0, fmt.Errorf("节点状态记录无效: %w", err)
		}
		serializedBytes += separatorBytes + len(raw)
		nodes = append(nodes, node.Clone())
	}
	return nodes, serializedBytes, nil
}

// readClusterNodeAttributes 在节点清单的同一只读事务中选择当前权威属性来源。
func readClusterNodeAttributes(tx *bolt.Tx, view *boltReadView, logical meta.StateMeta, nodes []meta.NodeRecord, serializedBytes int) ([]meta.NodeDirectoryAttributes, error) {
	_, enabled := view.CatalogFeature()
	if err := view.Error(); err != nil {
		return nil, fmt.Errorf("读取目录启用状态失败: %w", err)
	}
	attributes := make([]meta.NodeDirectoryAttributes, 0, len(nodes))
	if enabled {
		for _, node := range nodes {
			attribute, found := view.CatalogAttributes(node.UID)
			if err := view.Error(); err != nil {
				return nil, fmt.Errorf("读取控制目录属性失败: %w", err)
			}
			if !found {
				return nil, errors.New("控制目录缺少当前 NodeRecord 的属性")
			}
			if attribute.NodeUID != node.UID || attribute.NodeRevision != node.Revision {
				return nil, errors.New("控制目录属性与当前 NodeRecord 身份或 revision 不匹配")
			}
			entry := meta.NodeDirectoryAttributes{Attributes: attribute, Source: meta.NodeAttributesControlCatalog}
			if err := entry.Validate(); err != nil {
				return nil, fmt.Errorf("控制目录属性损坏: %w", err)
			}
			attributes = append(attributes, entry)
		}
	} else {
		catalog, found, err := readInitialCatalog(tx, logical)
		if err != nil {
			return nil, fmt.Errorf("读取初始目录失败: %w", err)
		}
		if found {
			byUID := make(map[meta.NodeUID]meta.InitialCatalogMember, len(catalog.Members))
			for _, member := range catalog.Members {
				byUID[member.NodeUID] = member
			}
			for _, node := range nodes {
				member, ok := byUID[node.UID]
				if !ok {
					continue
				}
				entry := meta.NodeDirectoryAttributes{Attributes: meta.NodeAttributes{NodeUID: node.UID, NodeRevision: node.Revision, Roles: member.Roles, FaultDomain: member.FaultDomain}, Source: meta.NodeAttributesInitialCatalog}
				if err := entry.Validate(); err != nil {
					return nil, fmt.Errorf("初始目录属性损坏: %w", err)
				}
				attributes = append(attributes, entry)
			}
		}
	}
	attributeBytes := 2 // 属性 JSON 数组的方括号，即使没有属性项也计入预算。
	if serializedBytes > MaxClusterNodeReadBytes-attributeBytes {
		return nil, errClusterNodesResource
	}
	for i, attribute := range attributes {
		raw, err := marshalState(attribute)
		if err != nil {
			return nil, err
		}
		separatorBytes := 0
		if i > 0 {
			separatorBytes = 1
		}
		if len(raw) > MaxClusterNodeReadBytes-serializedBytes-attributeBytes-separatorBytes {
			return nil, errClusterNodesResource
		}
		attributeBytes += separatorBytes + len(raw)
	}
	return attributes, nil
}
