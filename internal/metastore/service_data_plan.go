package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// ServiceDataPlan是自身管理投影中的控制协调提示，不是可安装的DATA权限。
type ServiceDataPlan struct {
	Ledger meta.ServiceDataLedger
	Grant  *meta.ServiceDataGrant
}

func (p ServiceDataPlan) Clone() ServiceDataPlan {
	p.Ledger = p.Ledger.Clone()
	if p.Grant != nil {
		g := p.Grant.Clone()
		p.Grant = &g
	}
	return p
}

func (p ServiceDataPlan) Validate(claim meta.ServiceClaim) error {
	l := p.Ledger
	if l.Validate() != nil || l.Claim != claim || l.FrozenBy != (meta.ServiceClaim{}) {
		return errors.New("DATA规划账本不是当前完整claim")
	}
	if l.Latest == (meta.ServiceGrantHead{}) {
		if p.Grant != nil {
			return errors.New("空规划根夹带授权")
		}
		return nil
	}
	g := p.Grant
	if g == nil || g.Validate() != nil || g.Claim != claim || l.Latest != (meta.ServiceGrantHead{ActionID: g.ActionID, Position: g.Position, Digest: g.Digest, SecurityEpoch: g.SecurityEpoch, SecurityDigest: g.SecurityDigest}) {
		return errors.New("DATA规划当前grant与账本头不匹配")
	}
	return nil
}

func readServiceDataPlan(view *boltReadView, claim meta.ServiceClaim) (*ServiceDataPlan, error) {
	node, found := view.Node(claim.Instance.NodeUID)
	if view.Error() != nil {
		return nil, view.Error()
	}
	if !found || node.State != meta.NodeActive {
		return nil, nil
	}
	attrs, found := view.CatalogAttributes(node.UID)
	if view.Error() != nil {
		return nil, view.Error()
	}
	if !found || attrs.NodeRevision != node.Revision {
		return nil, errors.New("DATA规划节点属性来源损坏")
	}
	if attrs.Roles&meta.NodeRoleData == 0 {
		return nil, nil
	}
	ledger, found := view.ServiceGrantLedger(claim.Instance)
	if view.Error() != nil {
		return nil, view.Error()
	}
	if !found {
		return nil, errors.New("DATA规划缺当前完整账本根")
	}
	plan := &ServiceDataPlan{Ledger: ledger}
	if ledger.Latest != (meta.ServiceGrantHead{}) {
		grant, found := view.ServiceDataGrant(ledger.Latest.ActionID)
		if view.Error() != nil {
			return nil, view.Error()
		}
		if !found {
			return nil, errors.New("DATA规划缺当前不可变授权")
		}
		plan.Grant = &grant
	}
	if err := plan.Validate(claim); err != nil {
		return nil, err
	}
	return plan, nil
}

func estimateServiceDataPlan(p ServiceDataPlan) uint64 {
	if len(p.Ledger.Targets) > 1024 || len(p.Ledger.ObservedPositions) > 1024 || p.Grant != nil && len(p.Grant.Targets) > 1024 {
		return 8<<20 + 1
	}
	n := uint64(8192)
	targets := func(values []queue.ServiceTarget) {
		for _, t := range values {
			n += 1024 + 6*uint64(len(t.ClusterUID)+len(t.MetaGroupUID)+len(t.QueueUID)+len(t.PartitionUID)+len(t.OwnerGroupUID))
		}
	}
	targets(p.Ledger.Targets)
	for _, s := range []string{string(p.Ledger.Claim.ClusterUID), string(p.Ledger.Claim.MetaGroupUID), string(p.Ledger.Claim.Instance.NodeUID), string(p.Ledger.Claim.ActionID), string(p.Ledger.Latest.ActionID)} {
		n += 6 * uint64(len(s))
	}
	if p.Grant != nil {
		targets(p.Grant.Targets)
		n += 6 * uint64(len(p.Grant.ActionID)+len(p.Grant.Claim.ActionID)+len(p.Grant.Claim.ClusterUID)+len(p.Grant.Claim.MetaGroupUID)+len(p.Grant.Claim.Instance.NodeUID))
	}
	return n
}

// readCurrentServiceDataPlan只供固定Meta内部调度，旧代或尚未登记的实例不命中。
func readCurrentServiceDataPlan(view *boltReadView, id meta.ServiceInstanceID) (*ServiceDataPlan, error) {
	session, found := view.ServiceSession(id.NodeUID)
	if view.Error() != nil {
		return nil, view.Error()
	}
	if !found || session.Instance != id {
		return nil, nil
	}
	service, found := view.ServiceInstance(id)
	if view.Error() != nil {
		return nil, view.Error()
	}
	if !found || service.Stop != nil {
		return nil, nil
	}
	claim := meta.ServiceClaim{ClusterUID: session.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Instance: id, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}
	matches, err := authSnapshotClaimMatchesRegistered(view, view.meta, service, claim)
	if err != nil {
		return nil, err
	}
	if !matches {
		return nil, nil
	}
	plan, err := readServiceDataPlan(view, claim)
	if err != nil || plan == nil {
		return plan, err
	}
	if estimateServiceDataPlan(*plan) > 8<<20 {
		return nil, errors.New("内部DATA规划超过编码预算")
	}
	copy := plan.Clone()
	return &copy, nil
}
