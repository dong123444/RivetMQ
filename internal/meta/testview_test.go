package meta

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// metaTestView 是独立测试物化器。候选先克隆、校验，再整体替换底层状态。
type metaTestView struct {
	ledgers               map[ServiceInstanceID]ServiceDataLedger
	grants                map[ActionID]ServiceDataGrant
	retirements           map[ServiceInstanceID]ServiceRetirementRecord
	sessions              map[NodeUID]ServiceSessionRecord
	meta                  StateMeta
	nodes                 map[NodeUID]NodeRecord
	queues                map[queue.QueueUID]QueueDefinition
	parts                 map[queue.PartitionUID]PartitionDefinition
	names                 map[string]queue.QueueUID
	used                  map[UsedID]struct{}
	owners                map[queue.OwnerGroupUID]queue.PartitionUID
	replicas              map[uint64]queue.PartitionUID
	actions               map[ActionID]ActionReceipt
	audits                map[uint64]AuditRecord
	catalogFeature        *CatalogFeature
	catalogAttributes     map[NodeUID]NodeAttributes
	catalogBootstrap      *CatalogBootstrapSnapshot
	catalogState          *CatalogState
	initialCatalog        *InitialCatalog
	enrollmentIntents     map[ActionID]EnrollmentIntent
	enrollmentExecutions  map[ActionID]EnrollmentExecution
	enrollmentNodeIndexes map[NodeUID]ActionID
	voterNodes            []NodeUID
}

func newMetaTestView() *metaTestView {
	return &metaTestView{ledgers: map[ServiceInstanceID]ServiceDataLedger{}, grants: map[ActionID]ServiceDataGrant{}, retirements: map[ServiceInstanceID]ServiceRetirementRecord{},
		sessions: map[NodeUID]ServiceSessionRecord{},
		nodes:    map[NodeUID]NodeRecord{}, queues: map[queue.QueueUID]QueueDefinition{},
		parts: map[queue.PartitionUID]PartitionDefinition{}, names: map[string]queue.QueueUID{},
		used: map[UsedID]struct{}{}, owners: map[queue.OwnerGroupUID]queue.PartitionUID{},
		replicas: map[uint64]queue.PartitionUID{}, actions: map[ActionID]ActionReceipt{},
		audits:            map[uint64]AuditRecord{},
		catalogAttributes: map[NodeUID]NodeAttributes{},
		enrollmentIntents: map[ActionID]EnrollmentIntent{}, enrollmentExecutions: map[ActionID]EnrollmentExecution{}, enrollmentNodeIndexes: map[NodeUID]ActionID{},
	}
}

func metaTestServiceClaim(cluster ClusterUID, group MetaGroupUID, instance ServiceInstanceID, key [32]byte, action ActionID, position uint64) ServiceClaim {
	return ServiceClaim{ClusterUID: cluster, MetaGroupUID: group, Instance: instance, PublicKey: key, ActionID: action, Position: queue.Position{Index: position}}
}

func metaTestInstallServiceClaim(v *metaTestView, claim ServiceClaim) {
	ledger, _ := NewServiceDataLedger(claim)
	v.ledgers[claim.Instance] = ledger
	v.sessions[claim.Instance.NodeUID] = ServiceSessionRecord{ClusterUID: claim.ClusterUID, NodeUID: claim.Instance.NodeUID, Epoch: claim.Instance.ServiceEpoch, Instance: claim.Instance, PublicKey: claim.PublicKey, Phase: ServiceSessionClaimed, ClaimActionID: claim.ActionID, ClaimPosition: claim.Position}
}

func metaTestActivateServiceNode(v *metaTestView, uid NodeUID) {
	node := v.nodes[uid]
	node.State = NodeActive
	v.nodes[uid] = node
}

func (v *metaTestView) ServiceSession(id NodeUID) (ServiceSessionRecord, bool) {
	x, ok := v.sessions[id]
	return x, ok
}
func (v *metaTestView) Meta() StateMeta { return v.meta }
func (v *metaTestView) Node(id NodeUID) (NodeRecord, bool) {
	x, ok := v.nodes[id]
	return x.Clone(), ok
}
func (v *metaTestView) Queue(id queue.QueueUID) (QueueDefinition, bool) {
	x, ok := v.queues[id]
	return x.Clone(), ok
}
func (v *metaTestView) Partition(id queue.PartitionUID) (PartitionDefinition, bool) {
	x, ok := v.parts[id]
	return x.Clone(), ok
}
func (v *metaTestView) QueueByName(name string) (queue.QueueUID, bool) {
	x, ok := v.names[name]
	return x, ok
}
func (v *metaTestView) IDUsed(id UsedID) bool { _, ok := v.used[id]; return ok }
func (v *metaTestView) OwnerGroupPartition(id queue.OwnerGroupUID) (queue.PartitionUID, bool) {
	x, ok := v.owners[id]
	return x, ok
}
func (v *metaTestView) ReplicaPartition(id uint64) (queue.PartitionUID, bool) {
	x, ok := v.replicas[id]
	return x, ok
}
func (v *metaTestView) Action(id ActionID) (ActionReceipt, bool) {
	x, ok := v.actions[id]
	return x, ok
}
func (v *metaTestView) Audit(id uint64) (AuditRecord, bool) {
	x, ok := v.audits[id]
	return cloneMetaTestAudit(x), ok
}
func (v *metaTestView) CatalogFeature() (CatalogFeature, bool) {
	if v.catalogFeature == nil {
		return CatalogFeature{}, false
	}
	return *v.catalogFeature, true
}
func (v *metaTestView) CatalogBootstrap() (CatalogBootstrapSnapshot, bool) {
	if v.catalogBootstrap == nil {
		return CatalogBootstrapSnapshot{}, false
	}
	return v.catalogBootstrap.Clone(), true
}
func (v *metaTestView) CatalogState() (CatalogState, bool) {
	if v.catalogState == nil {
		return CatalogState{}, false
	}
	return *v.catalogState, true
}
func (v *metaTestView) InitialCatalog() (InitialCatalog, bool) {
	if v.initialCatalog == nil {
		return InitialCatalog{}, false
	}
	return v.initialCatalog.Clone(), true
}
func (v *metaTestView) CatalogAttributes(id NodeUID) (NodeAttributes, bool) {
	x, ok := v.catalogAttributes[id]
	return x, ok
}
func (v *metaTestView) CatalogNodes() ([]NodeRecord, error) {
	out := make([]NodeRecord, 0, len(v.nodes))
	for _, n := range v.nodes {
		out = append(out, n.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	return out, nil
}
func (v *metaTestView) CatalogCurrentNodes() ([]CatalogNode, error) {
	nodes, err := v.CatalogNodes()
	if err != nil {
		return nil, err
	}
	out := make([]CatalogNode, 0, len(nodes))
	for _, node := range nodes {
		attr, ok := v.catalogAttributes[node.UID]
		if !ok {
			return nil, fmt.Errorf("缺少 CatalogAttribute: %s", node.UID)
		}
		out = append(out, CatalogNode{Node: node, Attributes: attr})
	}
	return out, nil
}
func (v *metaTestView) EnrollmentIntent(id ActionID) (EnrollmentIntent, bool) {
	x, ok := v.enrollmentIntents[id]
	return x, ok
}
func (v *metaTestView) EnrollmentExecution(id ActionID) (EnrollmentExecution, bool) {
	x, ok := v.enrollmentExecutions[id]
	return x, ok
}
func (v *metaTestView) EnrollmentOperationForNode(id NodeUID) (ActionID, bool) {
	x, ok := v.enrollmentNodeIndexes[id]
	return x, ok
}
func (v *metaTestView) EnrollmentIntents() ([]EnrollmentIntent, error) {
	out := make([]EnrollmentIntent, 0, len(v.enrollmentIntents))
	for _, x := range v.enrollmentIntents {
		out = append(out, x)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OperationID < out[j].OperationID })
	return out, nil
}
func (v *metaTestView) EnrollmentExecutions() ([]EnrollmentExecution, error) {
	out := make([]EnrollmentExecution, 0, len(v.enrollmentExecutions))
	for _, x := range v.enrollmentExecutions {
		out = append(out, x)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OperationID < out[j].OperationID })
	return out, nil
}
func (v *metaTestView) EnrollmentNodeIndexes() ([]EnrollmentNodeIndex, error) {
	out := make([]EnrollmentNodeIndex, 0, len(v.enrollmentNodeIndexes))
	for uid, id := range v.enrollmentNodeIndexes {
		out = append(out, EnrollmentNodeIndex{NodeUID: uid, OperationID: id})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeUID < out[j].NodeUID })
	return out, nil
}
func (v *metaTestView) MetaVoterNodes() ([]NodeUID, error) {
	if v.voterNodes != nil {
		return append([]NodeUID(nil), v.voterNodes...), nil
	}
	if v.initialCatalog == nil {
		return nil, nil
	}
	out := make([]NodeUID, 0, len(v.initialCatalog.Members))
	for _, member := range v.initialCatalog.Members {
		out = append(out, member.NodeUID)
	}
	return out, nil
}

func (v *metaTestView) clone() *metaTestView {
	n := newMetaTestView()
	for k, x := range v.ledgers {
		n.ledgers[k] = x.Clone()
	}
	for k, x := range v.grants {
		n.grants[k] = x.Clone()
	}
	for k, x := range v.retirements {
		n.retirements[k] = x.Clone()
	}
	n.meta = v.meta
	for k, x := range v.sessions {
		n.sessions[k] = x
	}
	for k, x := range v.nodes {
		n.nodes[k] = x.Clone()
	}
	for k, x := range v.queues {
		n.queues[k] = x.Clone()
	}
	for k, x := range v.parts {
		n.parts[k] = x.Clone()
	}
	for k, x := range v.names {
		n.names[k] = x
	}
	for k := range v.used {
		n.used[k] = struct{}{}
	}
	for k, x := range v.owners {
		n.owners[k] = x
	}
	for k, x := range v.replicas {
		n.replicas[k] = x
	}
	for k, x := range v.actions {
		n.actions[k] = x
	}
	for k, x := range v.audits {
		n.audits[k] = cloneMetaTestAudit(x)
	}
	if v.catalogFeature != nil {
		x := *v.catalogFeature
		n.catalogFeature = &x
	}
	if v.catalogBootstrap != nil {
		x := v.catalogBootstrap.Clone()
		n.catalogBootstrap = &x
	}
	if v.catalogState != nil {
		x := *v.catalogState
		n.catalogState = &x
	}
	if v.initialCatalog != nil {
		x := v.initialCatalog.Clone()
		n.initialCatalog = &x
	}
	for k, x := range v.enrollmentIntents {
		n.enrollmentIntents[k] = x
	}
	for k, x := range v.enrollmentExecutions {
		n.enrollmentExecutions[k] = x
	}
	for k, x := range v.enrollmentNodeIndexes {
		n.enrollmentNodeIndexes[k] = x
	}
	for k, x := range v.catalogAttributes {
		n.catalogAttributes[k] = x
	}
	n.voterNodes = append([]NodeUID(nil), v.voterNodes...)
	return n
}

func cloneMetaTestAudit(a AuditRecord) AuditRecord {
	out := a.Clone()
	if a.BeforeNode != nil {
		x := *a.BeforeNode
		out.BeforeNode = &x
	}
	if a.AfterNode != nil {
		x := *a.AfterNode
		out.AfterNode = &x
	}
	if a.BeforeQueue != nil {
		x := *a.BeforeQueue
		x.Partitions = append([]queue.PartitionUID(nil), a.BeforeQueue.Partitions...)
		out.BeforeQueue = &x
	}
	if a.AfterQueue != nil {
		x := *a.AfterQueue
		x.Partitions = append([]queue.PartitionUID(nil), a.AfterQueue.Partitions...)
		out.AfterQueue = &x
	}
	if a.AfterCatalog != nil {
		x := *a.AfterCatalog
		out.AfterCatalog = &x
	}
	return out
}

func cloneMetaTestBatch(b MutationBatch) MutationBatch {
	out := MutationBatch{}
	if b.ServiceLifecycle != nil {
		w := b.ServiceLifecycle.Clone()
		out.ServiceLifecycle = &w
	}
	if b.MetaWrite != nil {
		x := *b.MetaWrite
		out.MetaWrite = &x
	}
	out.NodeWrites = append([]NodeRecord(nil), b.NodeWrites...)
	out.QueueWrites = make([]QueueDefinition, len(b.QueueWrites))
	for i := range b.QueueWrites {
		q := b.QueueWrites[i]
		q.Partitions = append([]queue.PartitionUID(nil), q.Partitions...)
		out.QueueWrites[i] = q
	}
	out.PartitionWrites = make([]PartitionDefinition, len(b.PartitionWrites))
	for i := range b.PartitionWrites {
		p := b.PartitionWrites[i]
		p.Replicas = append([]ReplicaPlacement(nil), p.Replicas...)
		out.PartitionWrites[i] = p
	}
	out.NameWrites = append([]NameMapping(nil), b.NameWrites...)
	out.UsedIDWrites = append([]UsedID(nil), b.UsedIDWrites...)
	out.AuditWrites = make([]AuditRecord, len(b.AuditWrites))
	for i := range b.AuditWrites {
		out.AuditWrites[i] = cloneMetaTestAudit(b.AuditWrites[i])
	}
	out.ActionWrites = append([]ActionReceipt(nil), b.ActionWrites...)
	out.ServiceSessionWrites = append([]ServiceSessionRecord(nil), b.ServiceSessionWrites...)
	if b.CatalogFeatureWrite != nil {
		x := *b.CatalogFeatureWrite
		out.CatalogFeatureWrite = &x
	}
	out.CatalogAttributeWrites = append([]NodeAttributes(nil), b.CatalogAttributeWrites...)
	if b.CatalogBootstrapWrite != nil {
		x := b.CatalogBootstrapWrite.Clone()
		out.CatalogBootstrapWrite = &x
	}
	if b.CatalogStateWrite != nil {
		x := *b.CatalogStateWrite
		out.CatalogStateWrite = &x
	}
	if b.InitialCatalogWrite != nil {
		x := b.InitialCatalogWrite.Clone()
		out.InitialCatalogWrite = &x
	}
	out.EnrollmentIntentWrites = append([]EnrollmentIntent(nil), b.EnrollmentIntentWrites...)
	out.EnrollmentExecutionWrites = append([]EnrollmentExecution(nil), b.EnrollmentExecutionWrites...)
	out.EnrollmentNodeIndexWrites = append([]EnrollmentNodeIndex(nil), b.EnrollmentNodeIndexWrites...)
	return out
}

// apply 检查完整候选状态及所有反查索引，成功后才用克隆状态替换原视图。
func (v *metaTestView) apply(batch MutationBatch) error {
	batch = cloneMetaTestBatch(batch)
	n := v.clone()
	if batch.MetaWrite == nil || batch.MetaWrite.AppliedPosition.Compare(v.meta.AppliedPosition) <= 0 {
		return errors.New("测试应用器拒绝空 batch 或缺少 MetaWrite")
	}
	if err := n.validateWholeView(); err != nil {
		return fmt.Errorf("应用前视图损坏: %w", err)
	}
	if err := n.validateBatch(batch); err != nil {
		return err
	}
	if batch.ServiceLifecycle != nil {
		for _, l := range batch.ServiceLifecycle.Ledgers {
			n.ledgers[l.Claim.Instance] = l.Clone()
		}
		if g := batch.ServiceLifecycle.Grant; g != nil {
			n.grants[g.ActionID] = g.Clone()
		}
		if r := batch.ServiceLifecycle.Retirement; r != nil {
			n.retirements[r.Subject.Instance] = r.Clone()
		}
	}
	n.meta = *batch.MetaWrite
	for _, x := range batch.NodeWrites {
		n.nodes[x.UID] = x.Clone()
	}
	for _, x := range batch.QueueWrites {
		n.queues[x.UID] = x.Clone()
	}
	for _, x := range batch.PartitionWrites {
		n.parts[x.UID] = x.Clone()
	}
	for _, x := range batch.NameWrites {
		n.names[x.Name] = x.QueueUID
	}
	for _, x := range batch.UsedIDWrites {
		n.used[x] = struct{}{}
	}
	for _, x := range batch.AuditWrites {
		n.audits[x.Sequence] = cloneMetaTestAudit(x)
	}
	for _, x := range batch.ActionWrites {
		n.actions[x.ActionID] = x
	}
	if batch.CatalogFeatureWrite != nil {
		x := *batch.CatalogFeatureWrite
		n.catalogFeature = &x
	}
	if batch.CatalogBootstrapWrite != nil {
		x := batch.CatalogBootstrapWrite.Clone()
		n.catalogBootstrap = &x
	}
	if batch.CatalogStateWrite != nil {
		x := *batch.CatalogStateWrite
		n.catalogState = &x
	}
	if batch.InitialCatalogWrite != nil {
		x := batch.InitialCatalogWrite.Clone()
		n.initialCatalog = &x
	}
	for _, x := range batch.ServiceSessionWrites {
		n.sessions[x.NodeUID] = x
	}
	for _, x := range batch.CatalogAttributeWrites {
		n.catalogAttributes[x.NodeUID] = x
	}
	for _, x := range batch.EnrollmentIntentWrites {
		n.enrollmentIntents[x.OperationID] = x
	}
	for _, x := range batch.EnrollmentExecutionWrites {
		n.enrollmentExecutions[x.OperationID] = x
	}
	for _, x := range batch.EnrollmentNodeIndexWrites {
		n.enrollmentNodeIndexes[x.NodeUID] = x.OperationID
	}
	if err := n.rebuildReverseIndexes(); err != nil {
		return err
	}
	if err := n.validateWholeView(); err != nil {
		return err
	}
	v.cloneFrom(n)
	return nil
}

func (v *metaTestView) validateBatch(b MutationBatch) error {
	if b.ServiceLifecycle != nil || len(b.AuditWrites) == 1 && b.AuditWrites[0].Kind == CmdGrantServiceData {
		return b.Validate()
	}
	if len(b.ServiceSessionWrites) != 0 {
		if e := b.Validate(); e != nil {
			return e
		}
	}
	if b.MetaWrite == nil {
		return errors.New("batch 缺少 MetaWrite")
	}
	if err := b.MetaWrite.Validate(); err != nil {
		return fmt.Errorf("batch MetaWrite 无效: %w", err)
	}
	if b.MetaWrite.ClusterUID != v.meta.ClusterUID && v.meta != (StateMeta{}) {
		return errors.New("batch 改变 ClusterUID")
	}
	if b.MetaWrite.MetaGroupUID != v.meta.MetaGroupUID && v.meta != (StateMeta{}) {
		return errors.New("batch 改变 MetaGroupUID")
	}
	checkKeys := func(name string, n int, key func(int) string, existing func(string) bool, mayUpdate bool) error {
		seen := map[string]bool{}
		for i := 0; i < n; i++ {
			k := key(i)
			if k == "" || seen[k] {
				return fmt.Errorf("batch %s 重复或空 key: %q", name, k)
			}
			seen[k] = true
			if existing(k) && !mayUpdate {
				return fmt.Errorf("batch %s 覆盖既有永久对象: %q", name, k)
			}
		}
		return nil
	}
	if err := checkKeys("Node", len(b.NodeWrites), func(i int) string { return string(b.NodeWrites[i].UID) }, func(k string) bool { _, ok := v.nodes[NodeUID(k)]; return ok }, true); err != nil {
		return err
	}
	if err := checkKeys("Queue", len(b.QueueWrites), func(i int) string { return string(b.QueueWrites[i].UID) }, func(k string) bool { _, ok := v.queues[queue.QueueUID(k)]; return ok }, true); err != nil {
		return err
	}
	if err := checkKeys("Partition", len(b.PartitionWrites), func(i int) string { return string(b.PartitionWrites[i].UID) }, func(k string) bool { _, ok := v.parts[queue.PartitionUID(k)]; return ok }, false); err != nil {
		return err
	}
	if err := checkKeys("Name", len(b.NameWrites), func(i int) string { return b.NameWrites[i].Name }, func(k string) bool { _, ok := v.names[k]; return ok }, false); err != nil {
		return err
	}
	if err := checkKeys("Audit", len(b.AuditWrites), func(i int) string { return fmt.Sprint(b.AuditWrites[i].Sequence) }, func(k string) bool { n, _ := strconv.ParseUint(k, 10, 64); _, ok := v.audits[n]; return ok }, false); err != nil {
		return err
	}
	if err := checkKeys("Action", len(b.ActionWrites), func(i int) string { return string(b.ActionWrites[i].ActionID) }, func(k string) bool { _, ok := v.actions[ActionID(k)]; return ok }, false); err != nil {
		return err
	}
	if b.CatalogFeatureWrite != nil && v.catalogFeature != nil {
		return errors.New("batch 覆盖既有 CatalogFeature")
	}
	if err := checkKeys("CatalogAttribute", len(b.CatalogAttributeWrites), func(i int) string { return string(b.CatalogAttributeWrites[i].NodeUID) }, func(k string) bool { _, ok := v.catalogAttributes[NodeUID(k)]; return ok }, true); err != nil {
		return err
	}
	for _, attr := range b.CatalogAttributeWrites {
		old, exists := v.catalogAttributes[attr.NodeUID]
		if !exists {
			continue
		}
		valid := attr.NodeRevision == old.NodeRevision+1 && attr.Roles == old.Roles && attr.FaultDomain == old.FaultDomain && b.CatalogStateWrite != nil && len(b.NodeWrites) == 1 && b.NodeWrites[0].UID == attr.NodeUID && b.NodeWrites[0].Revision == attr.NodeRevision && len(b.AuditWrites) == 1
		if valid {
			a := b.AuditWrites[0]
			valid = (a.Kind == CmdActivateNode || a.Kind == CmdUpdateNodeEndpoints) && a.Result.Code == CodeApplied && a.BeforeNode != nil && a.AfterNode != nil && a.BeforeNode.UID == attr.NodeUID && a.AfterNode.UID == attr.NodeUID && a.AfterNode.Revision == attr.NodeRevision && a.AfterCatalogState != nil && *a.AfterCatalogState == *b.CatalogStateWrite
		}
		if !valid {
			return fmt.Errorf("batch CatalogAttribute 更新不是匹配的节点目录演进: %q", attr.NodeUID)
		}
	}
	used := map[UsedID]bool{}
	for _, id := range b.UsedIDWrites {
		if id.Validate() != nil || used[id] || v.IDUsed(id) {
			return fmt.Errorf("永久身份无效、重复或已使用: %+v", id)
		}
		used[id] = true
	}
	for i, a := range b.AuditWrites {
		if a.Sequence != v.meta.AuditSequence+uint64(i)+1 || a.Position != b.MetaWrite.AppliedPosition || !validResultCode(a.Result.Code) {
			return errors.New("batch Audit sequence/position 不连续")
		}
		if a.Context.ActionID == "" || a.Context.Validate() != nil || a.Kind != CmdRegisterNode && a.Kind != CmdUpdateNodeEndpoints && a.Kind != CmdActivateNode && a.Kind != CmdCreateQueue && a.Kind != CmdUpdateQueuePolicy && a.Kind != CmdEnableControlCatalog && a.Kind != CmdEnrollDataNode && a.Kind != CmdBeginServiceTakeover {
			return errors.New("batch Audit context 无效")
		}
		if a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != a.Sequence || a.Result.AppliedPosition != a.Position {
			return errors.New("batch Audit Result 标识与记录不一致")
		}
		if a.BeforeNode != nil && a.BeforeNode.Validate() != nil || a.AfterNode != nil && a.AfterNode.Validate() != nil || a.BeforeQueue != nil && a.BeforeQueue.Validate() != nil || a.AfterQueue != nil && a.AfterQueue.Validate() != nil {
			return errors.New("batch Audit 摘要无效")
		}
		if a.Kind == CmdRegisterNode || a.Kind == CmdUpdateNodeEndpoints || a.Kind == CmdActivateNode || a.Kind == CmdEnrollDataNode {
			if a.Result.NodeUID == "" || a.Result.QueueUID != "" || (a.BeforeNode != nil && a.BeforeNode.UID != a.Result.NodeUID) || (a.AfterNode != nil && a.AfterNode.UID != a.Result.NodeUID) || a.BeforeQueue != nil || a.AfterQueue != nil {
				return errors.New("batch Audit 的 Node 目标或摘要关系无效")
			}
		} else if a.Kind == CmdBeginServiceTakeover {
			if err := b.Validate(); err != nil {
				return err
			}
		} else if a.Kind == CmdEnableControlCatalog {
			if a.Result.QueueUID != "" || a.Result.NodeUID != "" || a.BeforeNode != nil || a.AfterNode != nil || a.BeforeQueue != nil || a.AfterQueue != nil {
				return errors.New("batch Audit 的 Catalog 目标或摘要关系无效")
			}
		} else if a.Result.QueueUID == "" || a.Result.NodeUID != "" || (a.BeforeQueue != nil && a.BeforeQueue.UID != a.Result.QueueUID) || (a.AfterQueue != nil && a.AfterQueue.UID != a.Result.QueueUID) || a.BeforeNode != nil || a.AfterNode != nil {
			return errors.New("batch Audit 的 Queue 目标或摘要关系无效")
		}
		if a.Result.Code == CodeApplied && a.Kind == CmdUpdateNodeEndpoints && a.BeforeNode == nil || a.Result.Code == CodeApplied && a.Kind == CmdUpdateQueuePolicy && a.BeforeQueue == nil {
			return errors.New("batch Audit 成功更新缺少 Before 摘要")
		}
		if a.Result.Code == CodeApplied {
			switch a.Kind {
			case CmdRegisterNode:
				if len(b.NodeWrites) != 1 || a.AfterNode == nil || !reflect.DeepEqual(b.NodeWrites[0], *a.AfterNode) || a.Result.Revision != b.NodeWrites[0].Revision {
					return errors.New("成功 Register Audit 与 NodeWrite 不一致")
				}
			case CmdUpdateNodeEndpoints:
				if len(b.NodeWrites) != 1 || a.BeforeNode == nil || a.AfterNode == nil || !reflect.DeepEqual(b.NodeWrites[0], *a.AfterNode) || a.AfterNode.Revision != a.BeforeNode.Revision+1 || a.Result.Revision != a.AfterNode.Revision {
					return errors.New("成功 Endpoints Audit 与 NodeWrite 不一致")
				}
			case CmdCreateQueue:
				if len(b.QueueWrites) != 1 || a.AfterQueue == nil || !reflect.DeepEqual(b.QueueWrites[0], *a.AfterQueue) || a.Result.Revision != b.QueueWrites[0].Revision {
					return errors.New("成功 Create Audit 与 QueueWrite 不一致")
				}
			case CmdUpdateQueuePolicy:
				if len(b.QueueWrites) != 1 || a.BeforeQueue == nil || a.AfterQueue == nil || !reflect.DeepEqual(b.QueueWrites[0], *a.AfterQueue) || a.AfterQueue.Revision != a.BeforeQueue.Revision+1 || a.Result.Revision != a.AfterQueue.Revision {
					return errors.New("成功 Policy Audit 与 QueueWrite 不一致")
				}
			}
		} else {
			if (a.BeforeNode != nil || a.AfterNode != nil) && (a.BeforeNode == nil || a.AfterNode == nil || !reflect.DeepEqual(a.BeforeNode, a.AfterNode) || a.Result.Revision != a.BeforeNode.Revision) {
				return errors.New("拒绝 Node Audit 摘要不成对或 Revision 错误")
			}
			if (a.BeforeQueue != nil || a.AfterQueue != nil) && (a.BeforeQueue == nil || a.AfterQueue == nil || !reflect.DeepEqual(a.BeforeQueue, a.AfterQueue) || a.Result.Revision != a.BeforeQueue.Revision) {
				return errors.New("拒绝 Queue Audit 摘要不成对或 Revision 错误")
			}
		}
	}
	if b.MetaWrite.AuditSequence != v.meta.AuditSequence+uint64(len(b.AuditWrites)) {
		return errors.New("batch AuditSequence 与审计写数量不一致")
	}
	for _, a := range b.ActionWrites {
		if a.ActionID == "" || a.AuditSequence == 0 {
			return errors.New("batch Action 回执无效")
		}
		audit, ok := findTestBatchAudit(b.AuditWrites, a.AuditSequence)
		if !ok || audit.Context.ActionID != a.ActionID || audit.Fingerprint != a.Fingerprint || !sameResult(audit.Result, a.FirstResult) {
			return errors.New("batch Action/Audit 首次链不一致")
		}
	}
	for _, a := range b.AuditWrites {
		if _, exists := v.actions[a.Context.ActionID]; !exists {
			if _, paired := findTestBatchAction(b.ActionWrites, a.Context.ActionID); !paired {
				return errors.New("新增 Action 审计缺少首次回执")
			}
		} else if a.Result.Code != CodeConflict {
			return errors.New("已存在 Action 只允许追加冲突审计")
		}
	}
	genesisInitialNodes := v.meta == (StateMeta{}) && b.InitialCatalogWrite != nil && validateGenesisMutation(b) == nil
	for _, node := range b.NodeWrites {
		matched := false
		for _, audit := range b.AuditWrites {
			if audit.Result.Code == CodeApplied && ((audit.Kind == CmdRegisterNode || audit.Kind == CmdUpdateNodeEndpoints) && audit.AfterNode != nil && reflect.DeepEqual(node, *audit.AfterNode) || audit.Kind == CmdEnrollDataNode && audit.AfterEnrollment != nil && node.UID == audit.AfterEnrollment.NodeUID && node.Revision == audit.AfterEnrollment.NodeRevision && node.State == NodeJoining) {
				if _, paired := findTestBatchAction(b.ActionWrites, audit.Context.ActionID); paired {
					matched = true
					break
				}
			}
		}
		if !matched && !genesisInitialNodes {
			return errors.New("NodeWrite 缺少同批成功 AfterNode 审计与首次 Action")
		}
	}
	for _, definition := range b.QueueWrites {
		matched := false
		for _, audit := range b.AuditWrites {
			if audit.Result.Code == CodeApplied && (audit.Kind == CmdCreateQueue || audit.Kind == CmdUpdateQueuePolicy) && audit.AfterQueue != nil && reflect.DeepEqual(definition, *audit.AfterQueue) {
				if _, paired := findTestBatchAction(b.ActionWrites, audit.Context.ActionID); paired {
					matched = true
					break
				}
			}
		}
		if !matched {
			return errors.New("QueueWrite 缺少同批成功 AfterQueue 审计与首次 Action")
		}
	}
	return nil
}

func findTestBatchAudit(records []AuditRecord, seq uint64) (AuditRecord, bool) {
	for _, a := range records {
		if a.Sequence == seq {
			return a, true
		}
	}
	return AuditRecord{}, false
}

func findTestBatchAction(records []ActionReceipt, id ActionID) (ActionReceipt, bool) {
	for _, a := range records {
		if a.ActionID == id {
			return a, true
		}
	}
	return ActionReceipt{}, false
}

func (v *metaTestView) rebuildReverseIndexes() error {
	owners := map[queue.OwnerGroupUID]queue.PartitionUID{}
	replicas := map[uint64]queue.PartitionUID{}
	for pid, p := range v.parts {
		if old, ok := owners[p.OwnerGroupUID]; ok {
			return fmt.Errorf("OwnerGroup 重复: %s/%s", old, pid)
		}
		owners[p.OwnerGroupUID] = pid
		for _, r := range p.Replicas {
			if old, ok := replicas[r.ReplicaID]; ok {
				return fmt.Errorf("ReplicaID 重复: %s/%s", old, pid)
			}
			replicas[r.ReplicaID] = pid
		}
	}
	v.owners, v.replicas = owners, replicas
	return nil
}

func (v *metaTestView) cloneFrom(n *metaTestView) {
	v.ledgers = n.ledgers
	v.grants = n.grants
	v.retirements = n.retirements
	*v = *n
}

func (v *metaTestView) validateWholeView() error {
	if err := v.meta.Validate(); err != nil {
		return fmt.Errorf("Meta 不合法: %w", err)
	}
	if v.meta == (StateMeta{}) {
		if len(v.nodes)+len(v.queues)+len(v.parts)+len(v.names)+len(v.used)+len(v.actions)+len(v.audits)+len(v.catalogAttributes) != 0 || v.catalogFeature != nil {
			return errors.New("未初始化视图包含对象")
		}
		return nil
	}
	if _, ok := v.used[UsedID{Kind: IDOwnerGroup, Value: string(v.meta.MetaGroupUID)}]; !ok {
		return errors.New("MetaGroup 缺少永久 OwnerGroup ID")
	}
	for _, p := range v.parts {
		if p.OwnerGroupUID == queue.OwnerGroupUID(v.meta.MetaGroupUID) {
			return errors.New("数据 Partition 占用了 MetaGroup OwnerGroup ID")
		}
	}
	expectedIDs := map[UsedID]bool{{Kind: IDOwnerGroup, Value: string(v.meta.MetaGroupUID)}: true}
	for id, n := range v.nodes {
		if id != n.UID || n.Validate() != nil {
			return fmt.Errorf("Node key/内容不一致: %q", id)
		}
		if _, ok := v.used[UsedID{Kind: IDNode, Value: string(id)}]; !ok {
			return fmt.Errorf("Node 缺少永久 ID: %q", id)
		}
		expectedIDs[UsedID{Kind: IDNode, Value: string(id)}] = true
	}
	for id, q := range v.queues {
		if id != q.UID || q.Validate() != nil {
			return fmt.Errorf("Queue key/内容不一致: %q", id)
		}
		if mapped, ok := v.names[q.Name]; !ok || mapped != id {
			return fmt.Errorf("Queue 名称映射不一致: %q", q.Name)
		}
		if _, ok := v.used[UsedID{Kind: IDQueue, Value: string(id)}]; !ok {
			return fmt.Errorf("Queue 缺少永久 ID: %q", id)
		}
		expectedIDs[UsedID{Kind: IDQueue, Value: string(id)}] = true
		for _, pid := range q.Partitions {
			p, ok := v.parts[pid]
			if !ok || p.ValidateFor(q) != nil {
				return fmt.Errorf("Queue 分区关联不一致: %q", pid)
			}
		}
	}
	if len(v.names) != len(v.queues) {
		return errors.New("存在孤立名称映射")
	}
	for name, id := range v.names {
		q, ok := v.queues[id]
		if !ok || q.Name != name {
			return fmt.Errorf("名称映射目标不一致: %q", name)
		}
	}
	owners := map[queue.OwnerGroupUID]queue.PartitionUID{}
	replicas := map[uint64]queue.PartitionUID{}
	for id, p := range v.parts {
		if id != p.UID || p.Validate() != nil {
			return fmt.Errorf("Partition key/内容不一致: %q", id)
		}
		q, ok := v.queues[p.QueueUID]
		if !ok || p.ValidateFor(q) != nil {
			return fmt.Errorf("Partition 缺少 Queue 关联: %q", id)
		}
		if _, ok := v.used[UsedID{Kind: IDPartition, Value: string(id)}]; !ok {
			return fmt.Errorf("Partition 缺少永久 ID: %q", id)
		}
		expectedIDs[UsedID{Kind: IDPartition, Value: string(id)}] = true
		if _, ok := v.used[UsedID{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}]; !ok {
			return fmt.Errorf("OwnerGroup 缺少永久 ID: %q", p.OwnerGroupUID)
		}
		expectedIDs[UsedID{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}] = true
		if old, ok := owners[p.OwnerGroupUID]; ok {
			return fmt.Errorf("OwnerGroup 被重复占用: %q 与 %q", old, id)
		}
		owners[p.OwnerGroupUID] = id
		if indexed, ok := v.owners[p.OwnerGroupUID]; !ok || indexed != id {
			return fmt.Errorf("OwnerGroup 反查不一致: %q", p.OwnerGroupUID)
		}
		for _, r := range p.Replicas {
			idText := strconv.FormatUint(r.ReplicaID, 10)
			if _, ok := v.used[UsedID{Kind: IDReplica, Value: idText}]; !ok {
				return fmt.Errorf("Replica 缺少永久 ID: %s", idText)
			}
			expectedIDs[UsedID{Kind: IDReplica, Value: idText}] = true
			if _, ok := v.nodes[r.NodeUID]; !ok {
				return fmt.Errorf("Replica 节点未登记: %q", r.NodeUID)
			}
			if old, ok := replicas[r.ReplicaID]; ok {
				return fmt.Errorf("ReplicaID 被重复占用: %q 与 %q", old, id)
			}
			replicas[r.ReplicaID] = id
			if indexed, ok := v.replicas[r.ReplicaID]; !ok || indexed != id {
				return fmt.Errorf("Replica 反查不一致: %d", r.ReplicaID)
			}
		}
	}
	if len(owners) != len(v.owners) || len(replicas) != len(v.replicas) {
		return errors.New("存在孤立 OwnerGroup/Replica 反查")
	}
	if len(expectedIDs) != len(v.used) {
		return errors.New("存在孤立永久 UsedID")
	}
	for id := range v.used {
		if !expectedIDs[id] {
			return fmt.Errorf("UsedID 没有关联对象: %+v", id)
		}
	}
	for id, action := range v.actions {
		if id == "" || action.ActionID != id || action.AuditSequence == 0 || action.AuditSequence > v.meta.AuditSequence {
			return fmt.Errorf("Action 回执索引损坏: %q", id)
		}
		a, ok := v.audits[action.AuditSequence]
		if !ok || a.Context.ActionID != id || a.Fingerprint != action.Fingerprint || !sameResult(a.Result, action.FirstResult) {
			return fmt.Errorf("Action/Audit 链损坏: %q", id)
		}
	}
	for seq, a := range v.audits {
		if seq == 0 || seq != a.Sequence || seq > v.meta.AuditSequence || a.Context.ActionID == "" {
			return fmt.Errorf("Audit 索引损坏: %d", seq)
		}
		if a.Position.Index == 0 || a.Position.Compare(v.meta.GenesisPosition) <= 0 || a.Position.Compare(v.meta.AppliedPosition) > 0 || a.Position.Ordinal != 0 {
			return fmt.Errorf("Audit 位置越界: %d", seq)
		}
		if isSecurityCommand(a.Kind) || isServiceCommand(a.Kind) || isPolicyWorkflowCommand(a.Kind) {
			if a.Validate() != nil || validateStoredAudit(a, v.meta) != nil {
				return fmt.Errorf("typed Audit 链损坏: %d", seq)
			}
			continue
		}
		if !validResultCode(a.Result.Code) || a.Context.Validate() != nil || a.Kind != CmdRegisterNode && a.Kind != CmdUpdateNodeEndpoints && a.Kind != CmdActivateNode && a.Kind != CmdCreateQueue && a.Kind != CmdUpdateQueuePolicy && a.Kind != CmdEnableControlCatalog && a.Kind != CmdEnrollDataNode || a.Result.ActionID != a.Context.ActionID || a.Result.AuditSequence != seq || a.Result.AppliedPosition != a.Position {
			return fmt.Errorf("Audit Result/Context/Kind 自校验失败: %d", seq)
		}
		if a.BeforeNode != nil && a.BeforeNode.Validate() != nil || a.AfterNode != nil && a.AfterNode.Validate() != nil || a.BeforeQueue != nil && a.BeforeQueue.Validate() != nil || a.AfterQueue != nil && a.AfterQueue.Validate() != nil {
			return fmt.Errorf("Audit 摘要损坏: %d", seq)
		}
		if a.Kind == CmdRegisterNode || a.Kind == CmdUpdateNodeEndpoints || a.Kind == CmdActivateNode || a.Kind == CmdEnrollDataNode {
			if a.Result.NodeUID == "" || a.Result.QueueUID != "" || a.BeforeQueue != nil || a.AfterQueue != nil || a.BeforeNode != nil && a.BeforeNode.UID != a.Result.NodeUID || a.AfterNode != nil && a.AfterNode.UID != a.Result.NodeUID {
				return fmt.Errorf("Audit Node 目标或摘要不一致: %d", seq)
			}
		} else if a.Kind == CmdEnableControlCatalog {
			if a.Result.NodeUID != "" || a.Result.QueueUID != "" || a.AfterCatalog != nil && (a.AfterCatalog.Revision != 1 || a.AfterCatalog.NodeCount == 0) {
				return fmt.Errorf("Audit Catalog 摘要无效: %d", seq)
			}
		} else if a.Result.QueueUID == "" || a.Result.NodeUID != "" || a.BeforeNode != nil || a.AfterNode != nil || a.BeforeQueue != nil && a.BeforeQueue.UID != a.Result.QueueUID || a.AfterQueue != nil && a.AfterQueue.UID != a.Result.QueueUID {
			return fmt.Errorf("Audit Queue 目标或摘要不一致: %d", seq)
		}
		if a.Result.Code == CodeApplied {
			switch a.Kind {
			case CmdRegisterNode:
				if a.BeforeNode != nil || a.AfterNode == nil || a.Result.Revision != a.AfterNode.Revision {
					return fmt.Errorf("成功 Register Audit 摘要无效: %d", seq)
				}
			case CmdUpdateNodeEndpoints:
				if a.BeforeNode == nil || a.AfterNode == nil || a.AfterNode.Revision != a.BeforeNode.Revision+1 || a.Result.Revision != a.AfterNode.Revision {
					return fmt.Errorf("成功 Endpoints Audit 摘要无效: %d", seq)
				}
			case CmdCreateQueue:
				if a.BeforeQueue != nil || a.AfterQueue == nil || a.Result.Revision != a.AfterQueue.Revision {
					return fmt.Errorf("成功 Create Audit 摘要无效: %d", seq)
				}
			case CmdUpdateQueuePolicy:
				if a.BeforeQueue == nil || a.AfterQueue == nil || a.AfterQueue.Revision != a.BeforeQueue.Revision+1 || a.Result.Revision != a.AfterQueue.Revision {
					return fmt.Errorf("成功 Policy Audit 摘要无效: %d", seq)
				}
			}
		} else {
			if (a.BeforeNode != nil || a.AfterNode != nil) && (a.BeforeNode == nil || a.AfterNode == nil || !reflect.DeepEqual(a.BeforeNode, a.AfterNode) || a.Result.Revision != a.BeforeNode.Revision) {
				return fmt.Errorf("拒绝 Node Audit 摘要无效: %d", seq)
			}
			if (a.BeforeQueue != nil || a.AfterQueue != nil) && (a.BeforeQueue == nil || a.AfterQueue == nil || !reflect.DeepEqual(a.BeforeQueue, a.AfterQueue) || a.Result.Revision != a.BeforeQueue.Revision) {
				return fmt.Errorf("拒绝 Queue Audit 摘要无效: %d", seq)
			}
		}
	}
	if uint64(len(v.audits)) != v.meta.AuditSequence {
		return errors.New("审计序号不连续")
	}
	if v.catalogFeature == nil {
		if len(v.catalogAttributes) != 0 || v.catalogBootstrap != nil || v.catalogState != nil || v.initialCatalog != nil || v.meta.InitialCatalogPresent || len(v.enrollmentIntents) != 0 || len(v.enrollmentExecutions) != 0 || len(v.enrollmentNodeIndexes) != 0 {
			return errors.New("无目录 feature 时不能有属性")
		}
	} else {
		feature := v.catalogFeature
		if feature.Revision != 1 || feature.CommitPosition.Index == 0 || feature.AttributesHash == ([32]byte{}) || v.catalogBootstrap == nil || v.catalogState == nil {
			return errors.New("CatalogFeature 或 bootstrap/current 状态无效")
		}
		if err := validateCurrentCatalog(v); err != nil {
			return err
		}
	}
	return nil
}

func sameResult(a, b Result) bool { return a == b }

func metaTestAdmin(id string) *AdminContext {
	return &AdminContext{ActionID: ActionID(id), Principal: "operator", Reason: "测试声明", RequestID: "req", Source: "test", ObservedWallTime: "wall"}
}

func metaTestGenesisView(t *testing.T) *metaTestView {
	t.Helper()
	v := newMetaTestView()
	v.meta = StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 1}}
	v.used[UsedID{Kind: IDOwnerGroup, Value: string(v.meta.MetaGroupUID)}] = struct{}{}
	return v
}

func metaTestNodes(t *testing.T, v *metaTestView) {
	t.Helper()
	for i, id := range []NodeUID{"node-a", "node-b", "node-c"} {
		node := NodeRecord{UID: id, Revision: 1, Endpoints: EndpointSet{Raft: fmt.Sprintf("127.0.0.1:%d", 9101+i)}, Binding: CertificateBinding{SAN: string(id), Fingerprint: [32]byte{byte(i + 1)}}, State: NodeJoining}
		if err := node.Validate(); err != nil {
			t.Fatalf("测试节点 %s 无效: %v", id, err)
		}
		position := queue.Position{Index: uint64(i + 2)}
		admin := *metaTestAdmin(fmt.Sprintf("register-%s", id))
		fingerprint := [32]byte{byte(i + 1)}
		result := Result{Code: CodeApplied, ActionID: admin.ActionID, AuditSequence: uint64(i + 1), AppliedPosition: position, NodeUID: id, Revision: 1}
		after := node.Clone()
		v.nodes[id] = node
		v.used[UsedID{Kind: IDNode, Value: string(id)}] = struct{}{}
		v.audits[uint64(i+1)] = AuditRecord{Sequence: uint64(i + 1), Position: position, Context: admin, Kind: CmdRegisterNode, Fingerprint: fingerprint, AfterNode: &after, Result: result}
		v.actions[admin.ActionID] = ActionReceipt{ActionID: admin.ActionID, Fingerprint: fingerprint, AuditSequence: uint64(i + 1), FirstResult: result}
	}
	v.meta.AuditSequence = 3
	v.meta.AppliedPosition = queue.Position{Index: 4}
}

func metaTestRegisterNodes(t *testing.T, v *metaTestView) {
	t.Helper()
	for i, id := range []NodeUID{"node-a", "node-b", "node-c"} {
		cmd := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin(fmt.Sprintf("sequence-register-%s", id)), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: id, Revision: 1, Endpoints: EndpointSet{Raft: fmt.Sprintf("127.0.0.1:%d", 9101+i)}, Binding: CertificateBinding{SAN: string(id), Fingerprint: [32]byte{byte(i + 1)}}, State: NodeJoining}}}
		metaTestReduceApply(t, v, cmd)
	}
}

func TestMetaReduceTestViewValidatesWholeCandidateBeforeAtomicReplace(t *testing.T) {
	v := newMetaTestView()
	v.meta = StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 1}}
	v.used[UsedID{Kind: IDOwnerGroup, Value: "meta-a"}] = struct{}{}
	before := v.clone()
	node := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
	bad := MutationBatch{MetaWrite: &StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 2}}, NodeWrites: []NodeRecord{node}}
	if err := v.apply(bad); err == nil {
		t.Fatal("不完整候选缺少永久 Node ID，应被拒绝")
	}
	if !reflect.DeepEqual(v, before) {
		t.Fatal("整批校验失败后测试视图发生部分替换")
	}
	good := bad
	good.NodeWrites = []NodeRecord{node, node}
	good.UsedIDWrites = []UsedID{{Kind: IDNode, Value: string(node.UID)}}
	if err := v.apply(good); err == nil {
		t.Fatal("候选内部重复 Node key 应被拒绝")
	}
	if !reflect.DeepEqual(v, before) {
		t.Fatal("重复 key 失败后测试视图发生部分替换")
	}
}

func TestMetaReduceTestViewDerivesPartitionReverseIndexesFromInventory(t *testing.T) {
	v := newMetaTestView()
	v.meta = StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 1}}
	v.used[UsedID{Kind: IDOwnerGroup, Value: "meta-a"}] = struct{}{}
	q := QueueDefinition{UID: "queue-a", Name: "a", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"part-a"}}
	n := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
	p := PartitionDefinition{UID: "part-a", QueueUID: q.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: PartitionCreating, Replicas: []ReplicaPlacement{{NodeUID: n.UID, ReplicaID: 17}}}
	v.nodes[n.UID] = n
	v.queues[q.UID] = q
	v.parts[p.UID] = p
	v.names[q.Name] = q.UID
	for _, id := range []UsedID{{Kind: IDNode, Value: string(n.UID)}, {Kind: IDQueue, Value: string(q.UID)}, {Kind: IDPartition, Value: string(p.UID)}, {Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}, {Kind: IDReplica, Value: "17"}} {
		v.used[id] = struct{}{}
	}
	if err := v.rebuildReverseIndexes(); err != nil {
		t.Fatalf("从分区库存构建反查失败: %v", err)
	}
	if err := v.validateWholeView(); err != nil {
		t.Fatalf("完整合法库存应通过视图校验: %v", err)
	}
	if got, ok := v.OwnerGroupPartition(p.OwnerGroupUID); !ok || got != p.UID {
		t.Fatalf("测试应用器未从 Partition 库生成 OwnerGroup 反查: %q %t", got, ok)
	}
	if got, ok := v.ReplicaPartition(17); !ok || got != p.UID {
		t.Fatalf("测试应用器未从 Partition 库生成 Replica 反查: %q %t", got, ok)
	}
}

func TestMetaReduceTestViewRejectsCorruptAuditBeforeAtomicReplace(t *testing.T) {
	newView := func() *metaTestView {
		v := newMetaTestView()
		v.meta = StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 1}}
		v.used[UsedID{Kind: IDOwnerGroup, Value: "meta-a"}] = struct{}{}
		return v
	}
	t.Run("unknown result code", func(t *testing.T) {
		v := newView()
		node := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
		admin := *metaTestAdmin("invalid-audit-code")
		position := queue.Position{Index: 2}
		fingerprint := [32]byte{1}
		result := Result{Code: ResultCode("BROKEN"), ActionID: admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: node.UID, Revision: node.Revision}
		after := node.Clone()
		batch := MutationBatch{
			MetaWrite:  &StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: position, AuditSequence: 1},
			NodeWrites: []NodeRecord{node}, UsedIDWrites: []UsedID{{Kind: IDNode, Value: string(node.UID)}},
			AuditWrites:  []AuditRecord{{Sequence: 1, Position: position, Context: admin, Kind: CmdRegisterNode, Fingerprint: fingerprint, AfterNode: &after, Result: result}},
			ActionWrites: []ActionReceipt{{ActionID: admin.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: result}},
		}
		before := v.clone()
		if err := v.apply(batch); err == nil {
			t.Fatal("独立测试视图必须拒绝未知 Audit ResultCode")
		}
		if !reflect.DeepEqual(v, before) {
			t.Fatal("损坏审计拒绝后测试视图发生部分替换")
		}
	})
	t.Run("business write without audit", func(t *testing.T) {
		v := newView()
		node := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
		batch := MutationBatch{
			MetaWrite:  &StateMeta{FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 2}},
			NodeWrites: []NodeRecord{node}, UsedIDWrites: []UsedID{{Kind: IDNode, Value: string(node.UID)}},
		}
		before := v.clone()
		if err := v.apply(batch); err == nil {
			t.Fatal("业务对象写入必须和成功审计及首次 Action 同批")
		}
		if !reflect.DeepEqual(v, before) {
			t.Fatal("缺少审计的业务写拒绝后测试视图发生部分替换")
		}
	})
}

func (v *metaTestView) ServiceGrantLedger(id ServiceInstanceID) (ServiceDataLedger, bool) {
	l, ok := v.ledgers[id]
	return l.Clone(), ok
}
func (v *metaTestView) ServiceDataGrant(id ActionID) (ServiceDataGrant, bool) {
	g, ok := v.grants[id]
	return g.Clone(), ok
}
func (v *metaTestView) ServiceRetirement(id ServiceInstanceID) (ServiceRetirementRecord, bool) {
	r, ok := v.retirements[id]
	return r.Clone(), ok
}
