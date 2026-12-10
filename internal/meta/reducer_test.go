package meta

import (
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaTestContext(v *metaTestView, index uint64) ApplyContext {
	return ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: index}}
}

func metaTestQueue(uid queue.QueueUID, name string, partIDs []queue.PartitionUID) QueueDefinition {
	return QueueDefinition{UID: uid, Name: name, Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: append([]queue.PartitionUID(nil), partIDs...)}
}

func metaTestCreate(v *metaTestView, id ActionID, q QueueDefinition, partitions []PartitionDefinition) Command {
	return Command{Kind: CmdCreateQueue, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin(string(id)), CreateQueue: &CreateQueueInput{Definition: q.Clone(), Partitions: cloneMetaTestPartitions(partitions)}}
}

func cloneMetaTestPartitions(in []PartitionDefinition) []PartitionDefinition {
	out := make([]PartitionDefinition, len(in))
	for i := range in {
		out[i] = in[i].Clone()
	}
	return out
}

func metaTestPartitions(q QueueDefinition, start uint64, nodeIDs []NodeUID) []PartitionDefinition {
	out := make([]PartitionDefinition, 0, len(q.Partitions))
	for i, id := range q.Partitions {
		out = append(out, PartitionDefinition{UID: id, QueueUID: q.UID, OwnerGroupUID: queue.OwnerGroupUID("owner-" + string(id)), PlacementEpoch: 1, State: PartitionCreating, Replicas: []ReplicaPlacement{{NodeUID: nodeIDs[0], ReplicaID: start + uint64(i*3)}, {NodeUID: nodeIDs[1], ReplicaID: start + uint64(i*3+1)}, {NodeUID: nodeIDs[2], ReplicaID: start + uint64(i*3+2)}}})
	}
	return out
}

func metaTestReduceApply(t *testing.T, v *metaTestView, cmd Command) Result {
	t.Helper()
	ctx := metaTestContext(v, v.meta.AppliedPosition.Index+1)
	b, result, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("Reduce %s: %v", cmd.Kind, err)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("测试应用器拒绝 %s batch: %v", cmd.Kind, err)
	}
	return result
}

func requireMetaZeroBatch(t *testing.T, batch MutationBatch) {
	t.Helper()
	if !batch.Empty() {
		t.Fatalf("错误返回必须是零 batch: %#v", batch)
	}
}

func TestMetaReduceGenesisAndRepeatedGenesis(t *testing.T) {
	v := newMetaTestView()
	cmd := Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", Genesis: &GenesisInput{FormatVersion: 1}}
	b, first, err := Reduce(v, cmd, ApplyContext{ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", Position: queue.Position{Index: 1}})
	if err != nil {
		t.Fatalf("Genesis 被拒绝: %v", err)
	}
	if first.Code != CodeApplied || b.MetaWrite == nil || b.MetaWrite.ClusterUID != "cluster-a" || b.MetaWrite.MetaGroupUID != "meta-group-a" || b.MetaWrite.GenesisPosition.Index != 1 || b.MetaWrite.AppliedPosition.Index != 1 {
		t.Fatalf("Genesis 事实不完整: result=%+v batch=%+v", first, b)
	}
	if len(b.AuditWrites)+len(b.ActionWrites) != 0 || !reflect.DeepEqual(b.UsedIDWrites, []UsedID{{Kind: IDOwnerGroup, Value: "meta-group-a"}}) {
		t.Fatalf("Genesis 必须无审计且预留 MetaGroup: %+v", b)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("应用 Genesis: %v", err)
	}
	b, again, err := Reduce(v, cmd, ApplyContext{ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", Position: queue.Position{Index: 2}})
	if err != nil || again.Code != CodeAlreadyApplied || b.MetaWrite == nil || b.MetaWrite.AppliedPosition.Index != 2 || len(b.AuditWrites)+len(b.ActionWrites)+len(b.UsedIDWrites) != 0 {
		t.Fatalf("重复 Genesis 不符合幂等推进: result=%+v batch=%+v err=%v", again, b, err)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("应用重复 Genesis: %v", err)
	}
}

func TestMetaReduceGenesisWritesInitialCatalogMembersJoiningAtomically(t *testing.T) {
	catalog := testInitialCatalog()
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command{Kind: CmdGenesis, ClusterUID: catalog.ClusterUID, MetaGroupUID: catalog.MetaGroupUID, Genesis: &GenesisInput{FormatVersion: 1, BootstrapDigest: digest, InitialCatalog: &catalog}}
	view := newMetaTestView()
	ctx := ApplyContext{ClusterUID: catalog.ClusterUID, MetaGroupUID: catalog.MetaGroupUID, Position: queue.Position{Index: 1}}
	batch, _, err := Reduce(view, cmd, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if batch.MetaWrite == nil || !batch.MetaWrite.InitialCatalogPresent || batch.InitialCatalogWrite == nil || !reflect.DeepEqual(*batch.InitialCatalogWrite, catalog) {
		t.Fatalf("Genesis initial catalog mismatch: %+v", batch)
	}
	if err := batch.Validate(); err != nil {
		t.Fatalf("valid Genesis mutation rejected: %v", err)
	}
	if len(batch.NodeWrites) != len(catalog.Members) {
		t.Fatalf("NodeWrites=%d", len(batch.NodeWrites))
	}
	for i, member := range catalog.Members {
		want := NodeRecord{UID: member.NodeUID, Revision: 1, Endpoints: EndpointSet{Raft: member.Endpoint}, Binding: CertificateBinding{SAN: member.SAN, Fingerprint: member.Fingerprint}, State: NodeJoining}
		if !reflect.DeepEqual(batch.NodeWrites[i], want) {
			t.Fatalf("member %d not JOINING as specified: %+v", i, batch.NodeWrites[i])
		}
	}
	if err := view.apply(batch); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(view.initialCatalog, &catalog) {
		t.Fatal("test view did not retain cloned InitialCatalog")
	}
	bad := batch.Clone()
	bad.NodeWrites[0].State = NodeActive
	if err := bad.Validate(); err == nil {
		t.Fatal("Genesis mutation accepted pre-activated member")
	}
	bad = batch.Clone()
	bad.AuditWrites = []AuditRecord{{}}
	if err := bad.Validate(); err == nil {
		t.Fatal("Genesis mutation accepted unrelated audit write")
	}
	inputClone := cmd.Clone()
	inputClone.Genesis.InitialCatalog.Members[0].FaultDomain = "mutated"
	if cmd.Genesis.InitialCatalog.Members[0].FaultDomain == "mutated" {
		t.Fatal("Command.Clone leaked InitialCatalog member mutation")
	}
	batchClone := batch.Clone()
	batchClone.InitialCatalogWrite.Members[0].FaultDomain = "mutated"
	if batch.InitialCatalogWrite.Members[0].FaultDomain == "mutated" {
		t.Fatal("MutationBatch.Clone leaked InitialCatalog member mutation")
	}
	if _, _, err := Reduce(view, cmd, metaTestContext(view, 2)); err != nil {
		t.Fatalf("same Genesis should remain idempotent: %v", err)
	}
}

func TestMetaReduceRepeatedGenesisRejectsInitialCatalogPresenceChange(t *testing.T) {
	catalog := testInitialCatalog()
	digest, err := catalog.Digest()
	if err != nil {
		t.Fatal(err)
	}
	view := newMetaTestView()
	first := Command{Kind: CmdGenesis, ClusterUID: catalog.ClusterUID, MetaGroupUID: catalog.MetaGroupUID, Genesis: &GenesisInput{FormatVersion: 1, BootstrapDigest: digest}}
	ctx := ApplyContext{ClusterUID: catalog.ClusterUID, MetaGroupUID: catalog.MetaGroupUID, Position: queue.Position{Index: 1}}
	batch, _, err := Reduce(view, first, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.apply(batch); err != nil {
		t.Fatal(err)
	}
	second := first.Clone()
	second.Genesis.InitialCatalog = &catalog
	if _, _, err := Reduce(view, second, metaTestContext(view, 2)); err == nil {
		t.Fatal("Genesis added InitialCatalog after hash-only Genesis")
	}
}

func TestMetaReduceRepeatedGenesisRejectsDifferentBootstrapDigest(t *testing.T) {
	var original, changed [32]byte
	original[0] = 1
	changed[0] = 2
	view := newMetaTestView()
	cmd := Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-group-a", Genesis: &GenesisInput{FormatVersion: 1, BootstrapDigest: original}}
	batch, _, err := Reduce(view, cmd, ApplyContext{ClusterUID: cmd.ClusterUID, MetaGroupUID: cmd.MetaGroupUID, Position: queue.Position{Index: 1}})
	if err != nil {
		t.Fatalf("首次 Genesis 被拒绝: %v", err)
	}
	if err := view.apply(batch); err != nil {
		t.Fatalf("应用首次 Genesis: %v", err)
	}
	if view.Meta().BootstrapDigest != original {
		t.Fatal("首次Genesis摘要未保存到逻辑状态")
	}
	cmd.Genesis.BootstrapDigest = changed
	if _, _, err = Reduce(view, cmd, metaTestContext(view, 2)); err == nil {
		t.Fatal("不同 BootstrapDigest 的重复 Genesis 被接受")
	}
}

func TestMetaReduceRegisterNodeJoining(t *testing.T) {
	v := metaTestGenesisView(t)
	n := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Client: "127.0.0.1:9201", Admin: "127.0.0.1:9202", Raft: "127.0.0.1:9203"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{7}}, State: NodeJoining}
	res := metaTestReduceApply(t, v, Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("register-a"), RegisterNode: &RegisterNodeInput{Node: n}})
	got, ok := v.Node("node-a")
	if !ok || got != n || res.Code != CodeApplied || res.NodeUID != "node-a" || res.Revision != 1 || !v.IDUsed(UsedID{Kind: IDNode, Value: "node-a"}) {
		t.Fatalf("Register 必须登记 JOINING 与永久 ID: got=%+v ok=%t result=%+v", got, ok, res)
	}
}

func TestMetaReduceCreateQueueIsAtomicAndReservesAllIdentities(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-a", "orders", []queue.PartitionUID{"part-a", "part-b"})
	parts := metaTestPartitions(q, 100, []NodeUID{"node-a", "node-b", "node-c"})
	cmd := metaTestCreate(v, "create-a", q, parts)
	res := metaTestReduceApply(t, v, cmd)
	if res.Code != CodeApplied || res.QueueUID != q.UID || res.Revision != 1 {
		t.Fatalf("Create result 不正确: %+v", res)
	}
	got, ok := v.Queue(q.UID)
	if !ok || !reflect.DeepEqual(got, q) {
		t.Fatalf("Queue 未按输入完整登记: %+v", got)
	}
	if name, ok := v.QueueByName(q.Name); !ok || name != q.UID {
		t.Fatalf("名称索引缺失: %q %t", name, ok)
	}
	for _, p := range parts {
		stored, ok := v.Partition(p.UID)
		if !ok || !reflect.DeepEqual(stored, p) {
			t.Fatalf("Partition %s 缺失或被改写: %+v", p.UID, stored)
		}
		if id, ok := v.OwnerGroupPartition(p.OwnerGroupUID); !ok || id != p.UID || !v.IDUsed(UsedID{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}) {
			t.Fatalf("OwnerGroup 反查/永久索引不一致: %+v", p)
		}
		if !v.IDUsed(UsedID{Kind: IDPartition, Value: string(p.UID)}) {
			t.Fatalf("Partition 永久索引缺失: %s", p.UID)
		}
		for _, r := range p.Replicas {
			if id, ok := v.ReplicaPartition(r.ReplicaID); !ok || id != p.UID || !v.IDUsed(UsedID{Kind: IDReplica, Value: strconvMetaID(r.ReplicaID)}) {
				t.Fatalf("Replica 反查/永久索引不一致: %+v", r)
			}
		}
	}
	if len(v.audits) != 4 || len(v.actions) != 4 {
		t.Fatalf("Genesis 后三登记加 Create 应有四条管理审计与回执: audits=%d actions=%d", len(v.audits), len(v.actions))
	}
}

func strconvMetaID(id uint64) string { return strconv.FormatUint(id, 10) }

func TestMetaReducePolicyCASPreservesFullIdentityAndAuditSnapshots(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-a", "orders", []queue.PartitionUID{"part-a"})
	parts := metaTestPartitions(q, 100, []NodeUID{"node-a", "node-b", "node-c"})
	metaTestReduceApply(t, v, metaTestCreate(v, "create-a", q, parts))
	before, _ := v.Queue(q.UID)
	newPolicy := before.Policy
	newPolicy.PolicyVersion = 2
	newPolicy.MaxDeliveryAttempts++
	newPolicy.LeaseDuration += time.Second
	newPolicy.RetryBaseDelay += time.Second
	newPolicy.RetryMultiplier++
	newPolicy.RetryMaxDelay += time.Second
	newPolicy.TerminalResultRetention += time.Second
	newPolicy.RedriveCooldown += time.Second
	newPolicy.MaxMessageBytes++
	cmd := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("policy-a"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: q.UID, ExpectedRevision: 1, Policy: newPolicy}}
	res := metaTestReduceApply(t, v, cmd)
	audit := v.audits[res.AuditSequence]
	after, ok := v.Queue(q.UID)
	if !ok || after.Revision != 2 || after.Policy != newPolicy || after.UID != before.UID || after.Name != before.Name || after.RF != before.RF || after.DevelopmentSingleNode != before.DevelopmentSingleNode || after.LifecycleEpoch != before.LifecycleEpoch || after.Mode != before.Mode || !reflect.DeepEqual(after.Partitions, before.Partitions) {
		t.Fatalf("Policy CAS 未保留定义身份: before=%+v after=%+v", before, after)
	}
	if audit.BeforeQueue == nil || audit.AfterQueue == nil || !reflect.DeepEqual(*audit.BeforeQueue, before) || !reflect.DeepEqual(*audit.AfterQueue, after) {
		t.Fatalf("策略审计缺少完整前后摘要: %+v", audit)
	}
	clone := audit.Clone()
	clone.BeforeQueue.Partitions[0] = "mutated"
	clone.AfterQueue.Partitions[0] = "mutated"
	if audit.BeforeQueue.Partitions[0] != "part-a" || audit.AfterQueue.Partitions[0] != "part-a" {
		t.Fatal("AuditRecord.Clone 别名了策略摘要中的分区 slice")
	}
}

func TestMetaReduceSameActionReplayReturnsFirstResultWithoutNewAudit(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-a", "orders", []queue.PartitionUID{"part-a"})
	cmd := metaTestCreate(v, "create-a", q, metaTestPartitions(q, 100, []NodeUID{"node-a", "node-b", "node-c"}))
	first := metaTestReduceApply(t, v, cmd)
	priorAuditCount, priorActionCount := len(v.audits), len(v.actions)
	ctx := metaTestContext(v, v.meta.AppliedPosition.Index+1)
	b, replay, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatalf("重复 Create action: %v", err)
	}
	if replay.Code != CodeAlreadyApplied || replay.AuditSequence != first.AuditSequence || replay.AppliedPosition != first.AppliedPosition || replay.Revision != first.Revision || replay.QueueUID != first.QueueUID {
		t.Fatalf("重放未返回首次逻辑结果: first=%+v replay=%+v", first, replay)
	}
	if len(b.AuditWrites) != 0 || len(b.ActionWrites) != 0 || b.MetaWrite == nil || b.MetaWrite.AppliedPosition != ctx.Position {
		t.Fatalf("action 重放只能推进 AppliedPosition: %+v", b)
	}
	if err := v.apply(b); err != nil {
		t.Fatalf("应用重放推进: %v", err)
	}
	if len(v.audits) != priorAuditCount || len(v.actions) != priorActionCount {
		t.Fatal("相同 action 重放新增了审计或回执")
	}
}

func TestMetaReduceSameActionDifferentFingerprintAuditsConflictWithoutReplacingFirstReceipt(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-a", "orders", []queue.PartitionUID{"part-a"})
	cmd := metaTestCreate(v, "create-a", q, metaTestPartitions(q, 100, []NodeUID{"node-a", "node-b", "node-c"}))
	first := metaTestReduceApply(t, v, cmd)
	original, _ := v.Action("create-a")
	different := metaTestCreate(v, "create-a", metaTestQueue("queue-b", "other", []queue.PartitionUID{"part-b"}), metaTestPartitions(metaTestQueue("queue-b", "other", []queue.PartitionUID{"part-b"}), 200, []NodeUID{"node-a", "node-b", "node-c"}))
	res := metaTestReduceApply(t, v, different)
	got, _ := v.Action("create-a")
	if res.Code != CodeConflict || got != original || len(v.audits) != int(v.meta.AuditSequence) || len(v.audits) != int(first.AuditSequence)+1 {
		t.Fatalf("action 冲突必须审计但保留首次回执: result=%+v original=%+v got=%+v", res, original, got)
	}
}

func TestMetaReduceBusinessRejectionsAreAuditedAtomically(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	baseAudits := len(v.audits)
	duplicate := NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9301"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}
	result := metaTestReduceApply(t, v, Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("duplicate-node"), RegisterNode: &RegisterNodeInput{Node: duplicate}})
	if result.Code != CodeConflict || len(v.audits) != baseAudits+1 || len(v.actions) != baseAudits+1 || len(v.nodes) != 3 {
		t.Fatalf("重复 Node 应原子拒绝并审计: %+v", result)
	}
	result = metaTestReduceApply(t, v, Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("missing-node"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "missing", ExpectedRevision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9401"}, Binding: CertificateBinding{SAN: "missing", Fingerprint: [32]byte{2}}}})
	if result.Code != CodeNotFound || len(v.audits) != baseAudits+2 {
		t.Fatalf("未知 Node 应审计 NOT_FOUND: %+v", result)
	}
}

func TestMetaReduceEndpointUpdateHasCompleteBeforeAfterAndPreservesState(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	before, _ := v.Node("node-a")
	endpoints := EndpointSet{Client: "127.0.0.1:9701", Admin: "127.0.0.1:9702", Raft: "127.0.0.1:9703"}
	binding := CertificateBinding{SAN: "node-a-new", Fingerprint: [32]byte{9}}
	cmd := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("endpoint-a"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: before.UID, ExpectedRevision: before.Revision, Endpoints: endpoints, Binding: binding}}
	result := metaTestReduceApply(t, v, cmd)
	after, _ := v.Node(before.UID)
	audit := v.audits[result.AuditSequence]
	if result.Code != CodeApplied || after.Revision != before.Revision+1 || after.State != before.State || after.Endpoints != endpoints || after.Binding != binding {
		t.Fatalf("Endpoints 更新字段不正确: %+v", after)
	}
	if audit.BeforeNode == nil || audit.AfterNode == nil || *audit.BeforeNode != before || *audit.AfterNode != after {
		t.Fatalf("Endpoints 审计缺少前后 Node: %+v", audit)
	}
}

func TestMetaReduceRejectedExistingTargetAuditKeepsEqualSnapshots(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	before, _ := v.Node("node-a")
	cmd := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("stale-endpoint"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: before.UID, ExpectedRevision: before.Revision + 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9801"}, Binding: before.Binding}}
	result := metaTestReduceApply(t, v, cmd)
	audit := v.audits[result.AuditSequence]
	if result.Code != CodeStaleFence || audit.BeforeNode == nil || audit.AfterNode == nil || *audit.BeforeNode != before || *audit.AfterNode != before {
		t.Fatalf("已知旧 revision 拒绝必须保存等值快照: result=%+v audit=%+v", result, audit)
	}
}

func TestMetaReduceTypedNilViewReturnsInvalidViewWithoutPanic(t *testing.T) {
	var v *metaTestView
	cmd := Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Genesis: &GenesisInput{FormatVersion: 1}}
	b, _, err := Reduce(v, cmd, ApplyContext{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Position: queue.Position{Index: 1}})
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("typed nil view 必须返回 ErrInvalidView: %v", err)
	}
	requireMetaZeroBatch(t, b)
}

func TestMetaReduceGenesisRequiresReservedMetaOwnerIdentity(t *testing.T) {
	v := metaTestGenesisView(t)
	delete(v.used, UsedID{Kind: IDOwnerGroup, Value: string(v.meta.MetaGroupUID)})
	cmd := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("must-detect-genesis-corruption"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-x", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9901"}, Binding: CertificateBinding{SAN: "node-x", Fingerprint: [32]byte{8}}, State: NodeJoining}}}
	b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("MetaGroup 永久 ID 缺失应为视图损坏: %v", err)
	}
	requireMetaZeroBatch(t, b)
}

func TestMetaReduceStaticContextAndPositionErrorsReturnZeroBatch(t *testing.T) {
	v := metaTestGenesisView(t)
	valid := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("register-a"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9501"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}}}
	cases := []struct {
		name string
		cmd  Command
		ctx  ApplyContext
		want error
	}{
		{"scope", valid, ApplyContext{ClusterUID: "other", MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: 3}}, ErrInvalidContext},
		{"old_position", valid, metaTestContext(v, v.meta.AppliedPosition.Index), ErrInvalidContext},
		{"invalid_payload", Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("bad"), RegisterNode: valid.RegisterNode, Genesis: &GenesisInput{FormatVersion: 1}}, metaTestContext(v, v.meta.AppliedPosition.Index+1), ErrInvalidCommand},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, _, err := Reduce(v, tc.cmd, tc.ctx)
			if !errors.Is(err, tc.want) {
				t.Fatalf("错误哨兵不匹配: got=%v want=%v", err, tc.want)
			}
			requireMetaZeroBatch(t, b)
		})
	}
}

func TestMetaReduceInvalidExistingOwnerOrReplicaReverseIndexIsCorrupt(t *testing.T) {
	for _, which := range []string{"owner", "replica"} {
		t.Run(which, func(t *testing.T) {
			v := metaTestGenesisView(t)
			metaTestNodes(t, v)
			oldQ := metaTestQueue("old-queue", "old", []queue.PartitionUID{"old-part"})
			oldP := metaTestPartitions(oldQ, 401, []NodeUID{"node-a", "node-b", "node-c"})[0]
			v.queues[oldQ.UID] = oldQ.Clone()
			v.parts[oldP.UID] = oldP.Clone()
			v.names[oldQ.Name] = oldQ.UID
			v.used[UsedID{Kind: IDQueue, Value: string(oldQ.UID)}] = struct{}{}
			v.used[UsedID{Kind: IDPartition, Value: string(oldP.UID)}] = struct{}{}
			v.owners[oldP.OwnerGroupUID] = oldP.UID
			for _, r := range oldP.Replicas {
				v.replicas[r.ReplicaID] = oldP.UID
				v.used[UsedID{Kind: IDReplica, Value: strconvMetaID(r.ReplicaID)}] = struct{}{}
			}
			v.used[UsedID{Kind: IDOwnerGroup, Value: string(oldP.OwnerGroupUID)}] = struct{}{}
			if which == "owner" {
				delete(v.used, UsedID{Kind: IDOwnerGroup, Value: string(oldP.OwnerGroupUID)})
			} else {
				delete(v.used, UsedID{Kind: IDReplica, Value: strconvMetaID(oldP.Replicas[0].ReplicaID)})
			}
			newQ := metaTestQueue("new-queue", "new", []queue.PartitionUID{"new-part"})
			newP := metaTestPartitions(newQ, 401, []NodeUID{"node-a", "node-b", "node-c"})[0]
			cmd := metaTestCreate(v, "new-action", newQ, []PartitionDefinition{newP})
			if which == "owner" {
				newP.OwnerGroupUID = oldP.OwnerGroupUID
				cmd = metaTestCreate(v, "new-action", newQ, []PartitionDefinition{newP})
			} else {
				newP.Replicas[0].ReplicaID = oldP.Replicas[0].ReplicaID
				cmd = metaTestCreate(v, "new-action", newQ, []PartitionDefinition{newP})
			}
			before := v.clone()
			b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("缺失 UsedID 的既有 %s 反查应判损坏，得 %v", which, err)
			}
			requireMetaZeroBatch(t, b)
			if !reflect.DeepEqual(v, before) {
				t.Fatal("损坏视图检查改变了输入状态")
			}
		})
	}
}

func TestMetaReduceAuditSequenceOverflowReturnsInvalidViewAndZeroBatch(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	v.meta.AuditSequence = ^uint64(0)
	cmd := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("overflow"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-x", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9601"}, Binding: CertificateBinding{SAN: "node-x", Fingerprint: [32]byte{8}}, State: NodeJoining}}}
	b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("AuditSequence 溢出必须视图错误: %v", err)
	}
	requireMetaZeroBatch(t, b)
}

func TestMetaReducePolicyAndNodeRevisionOverflowAreAuditedWithoutMutation(t *testing.T) {
	v := metaTestGenesisView(t)
	metaTestNodes(t, v)
	q := metaTestQueue("queue-overflow", "overflow", []queue.PartitionUID{"part-overflow"})
	metaTestReduceApply(t, v, metaTestCreate(v, "create-overflow", q, metaTestPartitions(q, 1100, []NodeUID{"node-a", "node-b", "node-c"})))
	max := ^uint64(0)
	stored, _ := v.Queue(q.UID)
	stored.Revision, stored.Policy.PolicyVersion = max, max
	v.queues[q.UID] = stored
	newPolicy := stored.Policy
	newPolicy.PolicyVersion = 1
	policyCmd := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("policy-overflow"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: q.UID, ExpectedRevision: max, Policy: newPolicy}}
	policyResult := metaTestReduceApply(t, v, policyCmd)
	policyAudit := v.audits[policyResult.AuditSequence]
	current, _ := v.Queue(q.UID)
	if policyResult.Code != CodeConflict || current.Revision != max || current.Policy.PolicyVersion != max || policyAudit.BeforeQueue == nil || policyAudit.AfterQueue == nil || !reflect.DeepEqual(*policyAudit.BeforeQueue, *policyAudit.AfterQueue) {
		t.Fatalf("Queue revision/policy 溢出必须原子拒绝: result=%+v audit=%+v", policyResult, policyAudit)
	}

	node, _ := v.Node("node-a")
	node.Revision = max
	v.nodes[node.UID] = node
	endpointCmd := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("node-revision-overflow"), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: node.UID, ExpectedRevision: max, Endpoints: EndpointSet{Raft: "127.0.0.1:9998"}, Binding: node.Binding}}
	nodeResult := metaTestReduceApply(t, v, endpointCmd)
	nodeAudit := v.audits[nodeResult.AuditSequence]
	currentNode, _ := v.Node(node.UID)
	if nodeResult.Code != CodeConflict || currentNode.Revision != max || nodeAudit.BeforeNode == nil || nodeAudit.AfterNode == nil || *nodeAudit.BeforeNode != *nodeAudit.AfterNode {
		t.Fatalf("Node revision 溢出必须原子拒绝: result=%+v audit=%+v", nodeResult, nodeAudit)
	}
}

func TestMetaReduceMalformedExistingAuditOrActionChainReturnsInvalidView(t *testing.T) {
	for _, damaged := range []string{"missing-name", "missing-queue-used-id", "missing-audit", "receipt-fingerprint"} {
		t.Run(damaged, func(t *testing.T) {
			v := metaTestGenesisView(t)
			metaTestNodes(t, v)
			q := metaTestQueue("queue-chain", "chain", []queue.PartitionUID{"part-chain"})
			cmd := metaTestCreate(v, "create-chain", q, metaTestPartitions(q, 1200, []NodeUID{"node-a", "node-b", "node-c"}))
			metaTestReduceApply(t, v, cmd)
			if damaged == "missing-name" {
				delete(v.names, q.Name)
			}
			if damaged == "missing-queue-used-id" {
				delete(v.used, UsedID{Kind: IDQueue, Value: string(q.UID)})
			}
			if damaged == "missing-audit" {
				delete(v.audits, 4)
			}
			if damaged == "receipt-fingerprint" {
				x := v.actions["create-chain"]
				x.Fingerprint[0] ^= 0xff
				v.actions[x.ActionID] = x
			}
			before := v.clone()
			b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("损坏 %s 必须返回 ErrInvalidView: %v", damaged, err)
			}
			requireMetaZeroBatch(t, b)
			if !reflect.DeepEqual(v, before) {
				t.Fatal("损坏 Action/Audit/索引检测改变了输入视图")
			}
		})
	}
}

func TestMetaReduceEmptyMetaOnlyAcceptsGenesis(t *testing.T) {
	v := newMetaTestView()
	cmd := Command{Kind: CmdRegisterNode, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaTestAdmin("before-genesis"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9999"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}}}
	b, _, err := Reduce(v, cmd, ApplyContext{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Position: queue.Position{Index: 1}})
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("空 Meta 必须拒绝非 Genesis 命令: %v", err)
	}
	requireMetaZeroBatch(t, b)
}

func TestMetaReduceReplayFirstProofMatchesOriginalSemantics(t *testing.T) {
	makeQueues := func(t *testing.T) (*metaTestView, Command, QueueDefinition) {
		t.Helper()
		v := metaTestGenesisView(t)
		metaTestNodes(t, v)
		q1 := metaTestQueue("queue-proof-1", "proof-one", []queue.PartitionUID{"proof-part-1"})
		q2 := metaTestQueue("queue-proof-2", "proof-two", []queue.PartitionUID{"proof-part-2"})
		cmd1 := metaTestCreate(v, "create-proof-1", q1, metaTestPartitions(q1, 1500, []NodeUID{"node-a", "node-b", "node-c"}))
		metaTestReduceApply(t, v, cmd1)
		metaTestReduceApply(t, v, metaTestCreate(v, "create-proof-2", q2, metaTestPartitions(q2, 1600, []NodeUID{"node-a", "node-b", "node-c"})))
		return v, cmd1, q2
	}

	t.Run("queue target mismatch", func(t *testing.T) {
		v, cmd, q2 := makeQueues(t)
		a := v.audits[4]
		a.Result.QueueUID = q2.UID
		a.AfterQueue = queuePtr(q2)
		v.audits[4] = a
		r := v.actions[cmd.Admin.ActionID]
		r.FirstResult = a.Result
		v.actions[r.ActionID] = r
		b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if !errors.Is(err, ErrInvalidView) {
			t.Fatalf("首次结果指向另一个 Queue 必须判链损坏: %v", err)
		}
		requireMetaZeroBatch(t, b)
	})

	t.Run("create first revision must match command payload", func(t *testing.T) {
		v, cmd, _ := makeQueues(t)
		a := v.audits[4]
		if a.AfterQueue == nil || a.Result.Revision != 1 {
			t.Fatalf("Create 首次记录应包含 revision 1 的 AfterQueue: %+v", a)
		}
		after := a.AfterQueue.Clone()
		after.Revision = 9
		a.AfterQueue = &after
		a.Result.Revision = 9
		v.audits[4] = a
		r := v.actions[cmd.Admin.ActionID]
		r.FirstResult.Revision = 9
		v.actions[r.ActionID] = r
		b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if !errors.Is(err, ErrInvalidView) {
			t.Fatalf("自洽但与 Create 初始定义不符的首次 revision 必须判链损坏: %v", err)
		}
		requireMetaZeroBatch(t, b)
	})

	t.Run("node target mismatch", func(t *testing.T) {
		v := metaTestGenesisView(t)
		metaTestNodes(t, v)
		cmd := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("register-node-a"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9101"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}}}
		a := v.audits[1]
		other, _ := v.Node("node-b")
		a.Result.NodeUID = other.UID
		a.AfterNode = nodePtr(other)
		fingerprint, err := AdminFingerprint(cmd)
		if err != nil {
			t.Fatal(err)
		}
		a.Fingerprint = fingerprint
		v.audits[1] = a
		r := v.actions[cmd.Admin.ActionID]
		r.Fingerprint = fingerprint
		r.FirstResult = a.Result
		v.actions[r.ActionID] = r
		b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if !errors.Is(err, ErrInvalidView) {
			t.Fatalf("首次结果指向另一个 Node 必须判链损坏: %v", err)
		}
		requireMetaZeroBatch(t, b)
	})

	for _, field := range []string{"principal", "reason", "kind"} {
		t.Run(field+" mismatch", func(t *testing.T) {
			v, cmd, _ := makeQueues(t)
			a := v.audits[4]
			switch field {
			case "principal":
				a.Context.Principal = "different-principal"
			case "reason":
				a.Context.Reason = "不同语义原因"
			case "kind":
				a.Kind = CmdUpdateQueuePolicy
				q1, _ := v.Queue("queue-proof-1")
				a.BeforeQueue = queuePtr(q1)
				a.AfterQueue = queuePtr(q1)
			}
			v.audits[4] = a
			b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
			if !errors.Is(err, ErrInvalidView) {
				t.Fatalf("首次 Audit 的 %s 与原命令不符必须判链损坏: %v", field, err)
			}
			requireMetaZeroBatch(t, b)
		})
	}

	t.Run("display fields may differ", func(t *testing.T) {
		v, cmd, _ := makeQueues(t)
		a := v.audits[4]
		a.Context.RequestID, a.Context.Source, a.Context.ObservedWallTime = "stored-req", "stored-source", "stored-wall"
		v.audits[4] = a
		cmd.Admin.RequestID, cmd.Admin.Source, cmd.Admin.ObservedWallTime = "replay-req", "replay-source", "replay-wall"
		b, result, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if err != nil {
			t.Fatalf("三个展示字段不应破坏相同语义 action 重放: %v", err)
		}
		if result.Code != CodeAlreadyApplied || result.QueueUID != "queue-proof-1" || b.MetaWrite == nil || b.MetaWrite.AppliedPosition.Index != v.meta.AppliedPosition.Index+1 || len(b.AuditWrites) != 0 || len(b.ActionWrites) != 0 {
			t.Fatalf("展示字段变更后的重放结果错误: result=%+v batch=%+v", result, b)
		}
	})

	t.Run("valid historical policy replay", func(t *testing.T) {
		v, _, _ := makeQueues(t)
		before, ok := v.Queue("queue-proof-1")
		if !ok {
			t.Fatal("测试队列缺失")
		}
		policy1 := before.Policy
		policy1.PolicyVersion++
		policy1.MaxDeliveryAttempts++
		first := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("historical-policy-proof"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: before.UID, ExpectedRevision: before.Revision, Policy: policy1}}
		firstResult := metaTestReduceApply(t, v, first)
		policy2 := policy1
		policy2.PolicyVersion++
		policy2.MaxDeliveryAttempts++
		second := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("next-policy-proof"), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: before.UID, ExpectedRevision: firstResult.Revision, Policy: policy2}}
		metaTestReduceApply(t, v, second)
		b, replay, err := Reduce(v, first, metaTestContext(v, v.meta.AppliedPosition.Index+1))
		if err != nil {
			t.Fatalf("合法旧 policy action 应可重放: %v", err)
		}
		if replay.Code != CodeAlreadyApplied || replay.Revision != firstResult.Revision || replay.AppliedPosition != firstResult.AppliedPosition || replay.AuditSequence != firstResult.AuditSequence || b.MetaWrite == nil || b.MetaWrite.AppliedPosition.Index != v.meta.AppliedPosition.Index+1 {
			t.Fatalf("旧 policy 重放未保留首次结果: first=%+v replay=%+v batch=%+v", firstResult, replay, b)
		}
	})
}

func TestMetaReduceStoredAuditMustFollowGenesis(t *testing.T) {
	v := metaTestGenesisView(t)
	cmd := Command{Kind: CmdRegisterNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin("genesis-audit-position"), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-a", Revision: 1, Endpoints: EndpointSet{Raft: "127.0.0.1:9911"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}}}
	metaTestReduceApply(t, v, cmd)
	a := v.audits[1]
	a.Position = v.meta.GenesisPosition
	a.Result.AppliedPosition = v.meta.GenesisPosition
	v.audits[1] = a
	r := v.actions[cmd.Admin.ActionID]
	r.FirstResult.AppliedPosition = v.meta.GenesisPosition
	v.actions[r.ActionID] = r
	b, _, err := Reduce(v, cmd, metaTestContext(v, v.meta.AppliedPosition.Index+1))
	if !errors.Is(err, ErrInvalidView) {
		t.Fatalf("首次 Audit 不能与 Genesis 同位置: %v", err)
	}
	requireMetaZeroBatch(t, b)
}
