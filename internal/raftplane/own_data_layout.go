package raftplane

import (
	"errors"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func validateOwnDataLayoutRequest(r SessionRequest) error {
	c, b := r.Control, r.Bootstrap
	if c.Nonce != b.Nonce || c.Query == nil || c.QueueUID != "" || c.PartitionUID != "" || c.AttemptID != (meta.AttemptID{}) || hasSecurityControlPayload(c) || c.ServiceAction != nil {
		return errors.New("自身布局混入其他控制载荷")
	}
	q := c.Query
	if q.Kind != metastore.QueryOwnDataAssignments && q.Kind != metastore.QueryOwnDataTopology && q.Kind != metastore.QueryOwnDataControl && q.Kind != metastore.QueryOwnDataPolicy && q.Kind != metastore.QueryOwnReplicaReplacement && q.Kind != metastore.QueryOwnReplicaRetirement {
		return errors.New("自身布局类型不在固定白名单")
	}
	if err := q.Validate(); err != nil {
		return err
	}
	claim := q.Authority.Claim
	if string(claim.ClusterUID) != b.ClusterUID || string(claim.MetaGroupUID) != b.MetaGroupUID || string(claim.Instance.NodeUID) != b.FromNodeUID || claim.Instance.BootID != b.FromBootID {
		return errors.New("自身布局claim未绑定真实请求者范围")
	}
	return nil
}

func validateOwnDataLayoutResponse(request SessionRequest, response SessionResponse) error {
	b, q, p := request.Bootstrap, request.Control.Query, response.Control.Proof
	if p == nil || p.ManagementClaim != (meta.ServiceClaim{}) || p.RequestID != b.Nonce || string(p.ClusterUID) != b.ClusterUID || string(p.MetaGroupUID) != b.MetaGroupUID || p.ReplicaID != b.ControllerReplicaID || p.RunID == ([16]byte{}) || p.ObservedTerm == 0 || p.ReadIndex == 0 || p.CommitIndex < p.ReadIndex || p.AppliedIndex < p.ReadIndex || p.AppliedIndex > p.CommitIndex {
		return errors.New("自身布局线性证明无效")
	}
	v := p.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != p.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("自身布局Meta范围或位置无效")
	}
	if !v.Found {
		if !reflect.DeepEqual(v, metastore.ReadValue{Meta: v.Meta}) {
			return errors.New("未命中自身布局夹带数据")
		}
		return nil
	}
	claim := q.Authority.Claim
	h, n := v.ServiceSession, v.Node
	if h == nil || h.Validate() != nil || h.ClusterUID != claim.ClusterUID || h.Instance != claim.Instance || h.PublicKey != claim.PublicKey || h.ClaimActionID != claim.ActionID || h.ClaimPosition != claim.Position || h.ClaimPosition.Index > p.ReadIndex || n == nil || n.Validate() != nil || n.UID != claim.Instance.NodeUID || n.State != meta.NodeActive || len(v.NodeAttributes) != 1 {
		return errors.New("自身布局当前claim或节点不匹配")
	}
	a := v.NodeAttributes[0]
	if a.Validate() != nil || a.Source != meta.NodeAttributesControlCatalog || a.Attributes.NodeUID != n.UID || a.Attributes.NodeRevision != n.Revision || a.Attributes.Roles&meta.NodeRoleData == 0 {
		return errors.New("自身布局缺少当前DATA角色")
	}
	expected := metastore.ReadValue{Found: true, Meta: v.Meta, Node: n, NodeAttributes: v.NodeAttributes, ServiceSession: h}
	if q.Kind == metastore.QueryOwnReplicaRetirement {
		if v.ReplicaRetirement == nil || v.ReplicaRetirement.Validate(q.ActionID, n.UID, p.ReadIndex) != nil {
			return errors.New("旧副本退役投影来源不匹配")
		}
		expected.ReplicaRetirement = v.ReplicaRetirement
	} else if q.Kind == metastore.QueryOwnReplicaReplacement {
		join := v.ReplicaJoin
		if join == nil || v.Topology == nil || join.Replacement.ActionID != q.ActionID || join.Replacement.ClusterUID != p.ClusterUID || join.Replacement.MetaGroupUID != p.MetaGroupUID || join.Replacement.CommitPosition.Index > p.ReadIndex || join.Validate(*v.Topology, n.UID) != nil {
			return errors.New("自身替换来源与原动作或线性范围不一致")
		}
		expected.ReplicaJoin, expected.Topology = join, v.Topology
		for _, current := range join.CurrentClaims {
			if current.Position.Index > p.AppliedIndex {
				return errors.New("替换参与者声明超过本次已应用位置")
			}
		}
	} else if q.Kind == metastore.QueryOwnDataPolicy {
		if len(v.PendingPolicyRollouts) > 64 {
			return errors.New("自身策略集合缺失或超预算")
		}
		for i, record := range v.PendingPolicyRollouts {
			if record.Validate() != nil || record.Status() != meta.WorkflowPending || record.CommitPosition.Index > p.ReadIndex || i > 0 && v.PendingPolicyRollouts[i-1].ActionID >= record.ActionID {
				return errors.New("自身策略记录或线性位置错误")
			}
		}
		expected.PendingPolicyRollouts = v.PendingPolicyRollouts
	} else if q.Kind == metastore.QueryOwnDataAssignments {
		page := v.Assignments
		if page == nil || len(page.Partitions) > int(q.Limit) {
			return errors.New("自身分配分页超出原预算")
		}
		if len(page.Replacements) > metastore.MaxNodeReplacementWork || q.Cursor != nil && len(page.Replacements) != 0 {
			return errors.New("自身替换提示超过首页预算")
		}
		for i, work := range page.Replacements {
			if work.NodeUID != n.UID || work.Retiring && work.Joining || !validBootstrapText(string(work.ActionID)) || !validBootstrapText(string(work.QueueUID)) || !validBootstrapText(string(work.PartitionUID)) || !validBootstrapText(string(work.OwnerGroupUID)) || i > 0 && page.Replacements[i-1].PartitionUID >= work.PartitionUID {
				return errors.New("自身替换提示身份或顺序无效")
			}
		}
		var previous string
		if q.Cursor != nil {
			previous = string(q.Cursor.PartitionUID)
		}
		for _, part := range page.Partitions {
			if string(part.UID) <= previous || part.QueueUID == "" || part.OwnerGroupUID == "" || part.PlacementEpoch == 0 || !ownPlacement(part.Replicas, n.UID) {
				return errors.New("自身分配不是规范本机集合")
			}
			previous = string(part.UID)
		}
		if page.Next != nil && (len(page.Partitions) != int(q.Limit) || string(page.Next.PartitionUID) != previous) {
			return errors.New("自身分配游标不绑定当前末项")
		}
		expected.Assignments = page
	} else {
		t := v.Topology
		queueUID := q.QueueUID
		if q.OwnDataControl != nil {
			queueUID = q.OwnDataControl.QueueUID
		}
		if t == nil || t.Definition.UID != queueUID || t.Definition.Validate() != nil || len(t.Partitions) != len(t.Definition.Partitions) {
			return errors.New("自身拓扑缺完整队列")
		}
		assigned := false
		for i, part := range t.Partitions {
			if part.ValidateFor(t.Definition) != nil || part.UID != t.Definition.Partitions[i] {
				return errors.New("自身拓扑分区集合错误")
			}
			assigned = assigned || ownPlacement(part.Replicas, n.UID)
		}
		if !assigned {
			return errors.New("自身拓扑没有本机placement")
		}
		expected.Topology = t
		if q.Kind == metastore.QueryOwnDataControl {
			if err := validateOwnDataControlContext(*q, v); err != nil {
				return err
			}
			expected.OwnDataControl = v.OwnDataControl
		}
	}
	if !reflect.DeepEqual(v, expected) {
		return errors.New("自身布局夹带其他Meta载荷")
	}
	return nil
}

func ownPlacement(replicas []meta.ReplicaPlacement, node meta.NodeUID) bool {
	for _, replica := range replicas {
		if replica.NodeUID == node && replica.ReplicaID != 0 {
			return true
		}
	}
	return false
}
