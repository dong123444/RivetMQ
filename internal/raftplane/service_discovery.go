package raftplane

import (
	"errors"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func validateServiceDiscoveryRequest(r SessionRequest) error {
	c, b := r.Control, r.Bootstrap
	if c.Query == nil || c.Nonce != b.Nonce || hasLegacyControlFieldsExceptQuery(c) || hasSecurityControlPayload(c) || c.ServiceAction != nil {
		return errors.New("受控发现混入其他载荷")
	}
	q := c.Query
	if !metastore.IsServiceDiscoveryQuery(q.Kind) || q.Validate() != nil {
		return errors.New("受控发现查询不在固定范围")
	}
	claim := q.ManagementClaim
	if string(claim.ClusterUID) != b.ClusterUID || string(claim.MetaGroupUID) != b.MetaGroupUID || string(claim.Instance.NodeUID) != b.FromNodeUID || claim.Instance.BootID != b.FromBootID {
		return errors.New("受控发现来源未绑定请求者")
	}
	return nil
}

func hasLegacyControlFieldsExceptQuery(c ControlRequest) bool {
	c.Query = nil
	return hasLegacyControlFields(c)
}

func validateServiceDiscoveryResponse(request SessionRequest, response SessionResponse) error {
	b, q, p := request.Bootstrap, request.Control.Query, response.Control.Proof
	if p == nil || p.ManagementClaim != q.ManagementClaim || p.RequestID != b.Nonce || string(p.ClusterUID) != b.ClusterUID || string(p.MetaGroupUID) != b.MetaGroupUID || p.ReplicaID != b.ControllerReplicaID || p.RunID == ([16]byte{}) || p.ObservedTerm == 0 || p.ReadIndex == 0 || p.CommitIndex < p.AppliedIndex || p.AppliedIndex < p.ReadIndex || q.ManagementClaim.Position.Index > p.ReadIndex {
		return errors.New("受控发现线性证明或来源无效")
	}
	v := p.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != p.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("受控发现Meta范围无效")
	}
	expected := metastore.ReadValue{Found: v.Found, Meta: v.Meta}
	if !v.Found {
		if !reflect.DeepEqual(v, expected) {
			return errors.New("未命中发现夹带载荷")
		}
		return nil
	}
	switch q.Kind {
	case metastore.QueryServiceDirectory:
		if len(v.Nodes) == 0 || len(v.Nodes) > metastore.MaxClusterNodes || len(v.NodeAttributes) != len(v.Nodes) {
			return errors.New("受控发现目录不完整")
		}
		caller := false
		for i, node := range v.Nodes {
			a := v.NodeAttributes[i]
			if node.Validate() != nil || i > 0 && v.Nodes[i-1].UID >= node.UID || a.Validate() != nil || a.Source != meta.NodeAttributesControlCatalog || a.Attributes.NodeUID != node.UID || a.Attributes.NodeRevision != node.Revision {
				return errors.New("受控发现目录绑定无效")
			}
			caller = caller || string(node.UID) == b.FromNodeUID && node.State == meta.NodeActive && a.Attributes.Roles&meta.NodeRoleData != 0
		}
		if !caller {
			return errors.New("受控发现目录缺少当前DATA请求者")
		}
		expected.Nodes, expected.NodeAttributes = v.Nodes, v.NodeAttributes
	case metastore.QueryServiceQueueName:
		if !validBootstrapText(string(v.QueueUID)) {
			return errors.New("名称发现缺少队列UID")
		}
		expected.QueueUID = v.QueueUID
	case metastore.QueryServiceQueueTopology:
		t := v.Topology
		if v.Node == nil || v.Node.Validate() != nil || string(v.Node.UID) != b.ToNodeUID || v.Node.State != meta.NodeActive {
			return errors.New("受控发现缺少同事务Meta观测节点")
		}
		if t == nil || t.Definition.UID != q.QueueUID || t.Definition.Validate() != nil || len(t.Partitions) != len(t.Definition.Partitions) || len(t.Nodes) > metastore.MaxClusterNodes {
			return errors.New("受控发现队列拓扑不完整")
		}
		for i, part := range t.Partitions {
			if part.ValidateFor(t.Definition) != nil || part.UID != t.Definition.Partitions[i] {
				return errors.New("受控发现分区集合无效")
			}
		}
		for i, node := range t.Nodes {
			if node.Validate() != nil || i > 0 && t.Nodes[i-1].UID >= node.UID {
				return errors.New("受控发现节点集合无效")
			}
		}
		expected.Topology, expected.Node = t, v.Node
	default:
		return errors.New("未知受控发现类型")
	}
	if !reflect.DeepEqual(v, expected) {
		return errors.New("受控发现夹带其他Meta载荷")
	}
	return nil
}
