package meta

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// membershipTestView 仅为成员替换测试增加专用记录与索引，不改变旧 ReadView 测试夹具。
type membershipTestView struct {
	*metaTestView
	replacements  map[ActionID]ReplicaReplacementRecord
	active        map[queue.PartitionUID]ActionID
	metaReplicaID map[uint64]bool
	countOverride *uint64
}

func newMembershipTestView(t *testing.T) *membershipTestView {
	t.Helper()
	base := newMetaTestView()
	base.meta = StateMeta{
		FormatVersion: 1, ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a",
		GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 20},
	}
	base.used[UsedID{Kind: IDOwnerGroup, Value: string(base.meta.MetaGroupUID)}] = struct{}{}
	for i, uid := range []NodeUID{"node-a", "node-b", "node-c", "node-d"} {
		node := NodeRecord{
			UID: uid, Revision: 1,
			Endpoints: EndpointSet{Raft: fmt.Sprintf("127.0.0.1:%d", 9101+i)},
			Binding:   CertificateBinding{SAN: string(uid), Fingerprint: [32]byte{byte(i + 1)}},
			State:     NodeActive,
		}
		if err := node.Validate(); err != nil {
			t.Fatalf("测试节点 %s 无效: %v", uid, err)
		}
		base.nodes[uid] = node
		base.used[UsedID{Kind: IDNode, Value: string(uid)}] = struct{}{}
	}
	q := QueueDefinition{
		UID: "queue-a", Name: "a", Revision: 7, Policy: queue.DefaultTaskPolicy(1),
		RF: 3, LifecycleEpoch: 4, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"part-a"},
	}
	p := PartitionDefinition{
		UID: "part-a", QueueUID: q.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 9, State: PartitionActive,
		Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 33}},
	}
	if err := q.Validate(); err != nil {
		t.Fatalf("测试 Queue 无效: %v", err)
	}
	if err := p.ValidateFor(q); err != nil {
		t.Fatalf("测试 Partition 无效: %v", err)
	}
	base.queues[q.UID], base.parts[p.UID], base.names[q.Name] = q, p, q.UID
	for _, id := range []UsedID{
		{Kind: IDQueue, Value: string(q.UID)},
		{Kind: IDPartition, Value: string(p.UID)},
		{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)},
		{Kind: IDReplica, Value: "11"}, {Kind: IDReplica, Value: "22"}, {Kind: IDReplica, Value: "33"},
	} {
		base.used[id] = struct{}{}
	}
	if err := base.rebuildReverseIndexes(); err != nil {
		t.Fatalf("测试反查索引无效: %v", err)
	}
	return &membershipTestView{
		metaTestView:  base,
		replacements:  map[ActionID]ReplicaReplacementRecord{},
		active:        map[queue.PartitionUID]ActionID{},
		metaReplicaID: map[uint64]bool{},
	}
}

func (v *membershipTestView) ReplicaReplacement(id ActionID) (ReplicaReplacementRecord, bool) {
	record, ok := v.replacements[id]
	return record.Clone(), ok
}

func (v *membershipTestView) ActiveReplicaReplacement(partition queue.PartitionUID) (ReplicaReplacementRecord, bool) {
	id, ok := v.active[partition]
	if !ok {
		return ReplicaReplacementRecord{}, false
	}
	return v.ReplicaReplacement(id)
}

func (v *membershipTestView) ReplicaReplacementCount() (uint64, error) {
	if v.countOverride != nil {
		return *v.countOverride, nil
	}
	return uint64(len(v.replacements)), nil
}

// MetaReplicaIDUsed 单独表示永久 Meta raft 身份，不借用 Data ReplicaPartition。
func (v *membershipTestView) MetaReplicaIDUsed(id uint64) bool { return v.metaReplicaID[id] }

func membershipTestCommand(v *membershipTestView, action string) Command {
	return Command{
		Kind: CmdBeginReplicaReplacement, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID,
		Admin: metaTestAdmin(action),
		BeginReplicaReplacement: &BeginReplicaReplacementInput{
			QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a",
			ExpectedQueueRevision: 7, ExpectedLifecycleEpoch: 4, ExpectedPlacementEpoch: 9,
			OldNodeUID: "node-a", OldReplicaID: 11,
			TargetNodeUID: "node-d", ExpectedTargetNodeRevision: 1, TargetReplicaID: 44,
			AttemptID: AttemptID{1, 2, 3},
		},
	}
}

func membershipTestContext(v *membershipTestView, index uint64) ApplyContext {
	return ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: index}}
}

// applyMembership 只应用 Meta 候选及本测试新增的替换状态；不会构建 target ReplicaPartition 反查。
func (v *membershipTestView) applyMembership(t *testing.T, batch MutationBatch) {
	t.Helper()
	if err := batch.Validate(); err != nil {
		t.Fatalf("成员替换候选无效: %v", err)
	}
	if batch.MetaWrite != nil {
		v.meta = *batch.MetaWrite
	}
	for _, id := range batch.UsedIDWrites {
		v.used[id] = struct{}{}
	}
	for _, audit := range batch.AuditWrites {
		v.audits[audit.Sequence] = audit.Clone()
	}
	for _, action := range batch.ActionWrites {
		v.actions[action.ActionID] = action
	}
	for _, record := range batch.ReplicaReplacementWrites {
		v.replacements[record.ActionID] = record.Clone()
		v.active[record.PartitionUID] = record.ActionID
	}
}

func TestBeginReplicaReplacementProducesOnePlannedRecordWithoutChangingPlacement(t *testing.T) {
	v := newMembershipTestView(t)
	before, found := v.Partition("part-a")
	if !found {
		t.Fatal("测试 Partition 缺失")
	}
	command := membershipTestCommand(v, "replace-a")
	position := v.meta.AppliedPosition.Index + 1

	batch, result, err := Reduce(v, command, membershipTestContext(v, position))
	if err != nil {
		t.Fatalf("有效 RF3 ACTIVE 替换意图应被接纳: %v", err)
	}
	if result.Code != CodeApplied || result.ActionID != command.Admin.ActionID || result.AppliedPosition.Index != position {
		t.Fatalf("首次意图结果错误: %+v", result)
	}
	if len(batch.ReplicaReplacementWrites) != 1 || len(batch.UsedIDWrites) != 1 || len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 {
		t.Fatalf("接纳必须原子写记录、永久 ID、审计和首次回执: %+v", batch)
	}
	if len(batch.PartitionWrites) != 0 || len(batch.QueueWrites) != 0 {
		t.Fatalf("待执行意图不得更改当前 Partition/Queue: %+v", batch)
	}
	record := batch.ReplicaReplacementWrites[0]
	if record.Status != ReplicaReplacementPlanned || record.Revision != 1 || record.CommitPosition.Index != position {
		t.Fatalf("意图必须为 revision 1、PLANNED 且记录原提交位置: %+v", record)
	}
	if !reflect.DeepEqual(record.SourceReplicas, before.Replicas) {
		t.Fatalf("源集合没有冻结当前稳定副本: got=%+v want=%+v", record.SourceReplicas, before.Replicas)
	}
	wantTarget := []ReplicaPlacement{{NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 33}, {NodeUID: "node-d", ReplicaID: 44}}
	if !reflect.DeepEqual(record.TargetReplicas, wantTarget) {
		t.Fatalf("目标集合应只替换旧副本且按 ReplicaID 排序: got=%+v want=%+v", record.TargetReplicas, wantTarget)
	}
	if record.SourcePlacementEpoch != 9 || record.TargetPlacementEpoch != 10 {
		t.Fatalf("意图 epoch 错误: source=%d target=%d", record.SourcePlacementEpoch, record.TargetPlacementEpoch)
	}
	if batch.UsedIDWrites[0] != (UsedID{Kind: IDReplica, Value: "44"}) {
		t.Fatalf("必须永久预留且只预留 target ReplicaID: %+v", batch.UsedIDWrites)
	}
	if batch.AuditWrites[0].Kind != CmdBeginReplicaReplacement || batch.AuditWrites[0].AfterReplicaReplacement == nil || batch.AuditWrites[0].BeforeReplicaReplacement != nil {
		t.Fatalf("成功审计必须配对新记录: %+v", batch.AuditWrites[0])
	}
	if batch.ActionWrites[0].FirstResult != result {
		t.Fatalf("首次 Action 回执与结果不一致: %+v", batch.ActionWrites[0])
	}

	v.applyMembership(t, batch)
	if got, _ := v.Partition("part-a"); !reflect.DeepEqual(got, before) {
		t.Fatalf("应用意图后当前 Partition 定义改变: got=%+v want=%+v", got, before)
	}
	if v.IDUsed(UsedID{Kind: IDReplica, Value: "44"}) != true {
		t.Fatal("应用意图后 target ReplicaID 未永久预留")
	}
	if _, ok := v.ReplicaPartition(44); ok {
		t.Fatal("PLANNED target ReplicaID 不得进入 ReplicaPartition 反查")
	}
	if got, ok := v.ActiveReplicaReplacement("part-a"); !ok || got.ActionID != command.Admin.ActionID {
		t.Fatalf("活动分区索引未指向新意图: %+v %t", got, ok)
	}
}

func TestBeginReplicaReplacementRejectsMetaPermanentReplicaID(t *testing.T) {
	v := newMembershipTestView(t)
	v.metaReplicaID[44] = true
	command := membershipTestCommand(v, "replace-meta-id")
	batch, result, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
	if err != nil {
		t.Fatalf("Meta 永久身份冲突应产生可审计业务拒绝: %v", err)
	}
	if result.Code != CodeConflict {
		t.Fatalf("已使用 Meta ReplicaID 必须拒绝: %+v", result)
	}
	assertMembershipBusinessReject(t, batch, result)
}

func assertMembershipBusinessReject(t *testing.T, batch MutationBatch, result Result) {
	t.Helper()
	if result.Code == CodeApplied || result.Code == CodeAlreadyApplied || len(batch.ReplicaReplacementWrites) != 0 || len(batch.UsedIDWrites) != 0 || len(batch.PartitionWrites) != 0 {
		t.Fatalf("拒绝必须不产生记录、预留或当前成员写: result=%+v batch=%+v", result, batch)
	}
	if len(batch.AuditWrites) != 1 || len(batch.ActionWrites) != 1 || batch.AuditWrites[0].Result != result {
		t.Fatalf("合法业务拒绝必须固定首次 Action/Audit: result=%+v batch=%+v", result, batch)
	}
}

func TestBeginReplicaReplacementRejectsBoundaryConditionsWithoutReservation(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, *membershipTestView, *Command)
		code  ResultCode
	}{
		{name: "RF1", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			q := v.queues["queue-a"]
			q.RF, q.DevelopmentSingleNode = 1, true
			v.queues[q.UID] = q
			p := v.parts["part-a"]
			p.Replicas = p.Replicas[:1]
			v.parts[p.UID] = p
			delete(v.used, UsedID{Kind: IDReplica, Value: "22"})
			delete(v.used, UsedID{Kind: IDReplica, Value: "33"})
			if err := v.rebuildReverseIndexes(); err != nil {
				t.Fatalf("RF1 测试反查索引无效: %v", err)
			}
		}, code: CodeInvalidState},
		{name: "queue inactive", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			q := v.queues["queue-a"]
			q.Mode = queue.ModePausedAll
			v.queues[q.UID] = q
		}, code: CodeInvalidState},
		{name: "partition inactive", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			p := v.parts["part-a"]
			p.State = PartitionCreating
			v.parts[p.UID] = p
		}, code: CodeInvalidState},
		{name: "queue missing", setup: func(_ *testing.T, _ *membershipTestView, c *Command) {
			c.BeginReplicaReplacement.QueueUID = "queue-missing"
		}, code: CodeNotFound},
		{name: "partition missing", setup: func(_ *testing.T, _ *membershipTestView, c *Command) {
			c.BeginReplicaReplacement.PartitionUID = "partition-missing"
		}, code: CodeNotFound},
		{name: "owner mismatch", setup: func(_ *testing.T, _ *membershipTestView, c *Command) {
			c.BeginReplicaReplacement.OwnerGroupUID = "other-owner"
		}, code: CodeConflict},
		{name: "queue revision stale", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			q := v.queues["queue-a"]
			q.Revision++
			v.queues[q.UID] = q
		}, code: CodeStaleFence},
		{name: "lifecycle epoch stale", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			q := v.queues["queue-a"]
			q.LifecycleEpoch++
			v.queues[q.UID] = q
		}, code: CodeStaleFence},
		{name: "placement epoch stale", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			p := v.parts["part-a"]
			p.PlacementEpoch++
			v.parts[p.UID] = p
		}, code: CodeStaleFence},
		{name: "old replica mismatch", setup: func(_ *testing.T, _ *membershipTestView, c *Command) { c.BeginReplicaReplacement.OldReplicaID = 99 }, code: CodeConflict},
		{name: "target revision stale", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			n := v.nodes["node-d"]
			n.Revision++
			v.nodes[n.UID] = n
		}, code: CodeStaleFence},
		{name: "target node missing", setup: func(_ *testing.T, _ *membershipTestView, c *Command) {
			c.BeginReplicaReplacement.TargetNodeUID = "node-missing"
		}, code: CodeNotFound},
		{name: "target node inactive", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			n := v.nodes["node-d"]
			n.State = NodeCordoned
			v.nodes[n.UID] = n
		}, code: CodeInvalidState},
		{name: "target already in source", setup: func(_ *testing.T, _ *membershipTestView, c *Command) {
			c.BeginReplicaReplacement.TargetNodeUID = "node-b"
		}, code: CodeConflict},
		{name: "target replica ID used by data", setup: func(_ *testing.T, _ *membershipTestView, c *Command) { c.BeginReplicaReplacement.TargetReplicaID = 22 }, code: CodeConflict},
		{name: "target replica ID used by Meta", setup: func(_ *testing.T, v *membershipTestView, _ *Command) { v.metaReplicaID[44] = true }, code: CodeConflict},
		{name: "active workflow exists", setup: func(t *testing.T, v *membershipTestView, _ *Command) {
			first := membershipTestCommand(v, "existing-workflow")
			b, r, err := Reduce(v, first, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
			if err != nil || r.Code != CodeApplied {
				t.Fatalf("准备已存在意图失败: result=%+v err=%v", r, err)
			}
			if len(b.ReplicaReplacementWrites) != 1 {
				t.Fatalf("准备活动意图时 reducer 未返回记录写: %+v", b)
			}
			v.applyMembership(t, b)
		}, code: CodeConflict},
		{name: "record capacity", setup: func(_ *testing.T, v *membershipTestView, _ *Command) {
			count := uint64(membershipTestMaxRecords)
			v.countOverride = &count
		}, code: CodeInvalidState},
		{name: "placement epoch overflow", setup: func(_ *testing.T, v *membershipTestView, c *Command) {
			p := v.parts["part-a"]
			p.PlacementEpoch = ^uint64(0)
			v.parts[p.UID] = p
			c.BeginReplicaReplacement.ExpectedPlacementEpoch = ^uint64(0)
		}, code: CodeInvalidState},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newMembershipTestView(t)
			command := membershipTestCommand(v, "reject-"+tt.name)
			tt.setup(t, v, &command)
			batch, result, err := Reduce(v, command, membershipTestContext(v, v.meta.AppliedPosition.Index+1))
			if err != nil {
				t.Fatalf("合法前态的业务拒绝不应变成 reducer 错误: %v", err)
			}
			if result.Code != tt.code {
				t.Fatalf("拒绝结果错误: got=%s want=%s result=%+v", result.Code, tt.code, result)
			}
			assertMembershipBusinessReject(t, batch, result)
		})
	}
}

func TestBeginReplicaReplacementRequiresMembershipView(t *testing.T) {
	base := newMembershipTestView(t).metaTestView
	command := membershipTestCommand(&membershipTestView{metaTestView: base}, "missing-membership-view")
	_, _, err := Reduce(base, command, ApplyContext{ClusterUID: base.meta.ClusterUID, MetaGroupUID: base.meta.MetaGroupUID, Position: queue.Position{Index: base.meta.AppliedPosition.Index + 1}})
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("缺少 MembershipView 必须返回 ErrInvalidView: %v", err)
	}
}

const membershipTestMaxRecords = 1024
