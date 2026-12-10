package meta

import (
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaBTestAdmin() *AdminContext {
	return &AdminContext{ActionID: "action-1", Principal: "管理员", Reason: "初始配置", RequestID: "request-1", Source: "unit-test", ObservedWallTime: "2026-10-12T10:00:00Z"}
}

func metaBTestPolicy() queue.TaskPolicySnapshot {
	return queue.TaskPolicySnapshot{
		PolicyVersion: 1, MaxDeliveryAttempts: 11, LeaseDuration: 30 * time.Second,
		RetryAlgorithm: "exponential_equal_jitter_v1", RetryBaseDelay: time.Second,
		RetryMultiplier: 2, RetryMaxDelay: 5 * time.Minute, TerminalResultRetention: 10 * time.Minute,
		RedriveCooldown: 5 * time.Minute, MaxMessageBytes: 256 * 1024,
	}
}

func metaBTestCreateCommand() Command {
	q := QueueDefinition{
		UID: "queue-a", Name: "orders", Revision: 1, Policy: metaBTestPolicy(), RF: 3,
		LifecycleEpoch: 1, Mode: queue.ModeCreating,
		Partitions: []queue.PartitionUID{"part-a", "part-b"},
	}
	return Command{
		Kind: CmdCreateQueue, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(),
		CreateQueue: &CreateQueueInput{Definition: q, Partitions: []PartitionDefinition{
			{UID: "part-a", QueueUID: q.UID, OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: PartitionCreating,
				Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-c", ReplicaID: 3}}},
			{UID: "part-b", QueueUID: q.UID, OwnerGroupUID: "owner-b", PlacementEpoch: 1, State: PartitionCreating,
				Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 4}, {NodeUID: "node-b", ReplicaID: 5}, {NodeUID: "node-c", ReplicaID: 6}}},
		}},
	}
}

func metaBCopyCreateCommand(c Command) Command {
	out := c
	if c.Admin != nil {
		admin := *c.Admin
		out.Admin = &admin
	}
	if c.CreateQueue != nil {
		input := *c.CreateQueue
		input.Definition.Partitions = append([]queue.PartitionUID(nil), c.CreateQueue.Definition.Partitions...)
		input.Partitions = make([]PartitionDefinition, len(c.CreateQueue.Partitions))
		for i, part := range c.CreateQueue.Partitions {
			input.Partitions[i] = part
			input.Partitions[i].Replicas = append([]ReplicaPlacement(nil), part.Replicas...)
		}
		out.CreateQueue = &input
	}
	if c.UpdateQueuePolicy != nil {
		input := *c.UpdateQueuePolicy
		out.UpdateQueuePolicy = &input
	}
	return out
}

func metaBTestUpdatePolicyCommand() Command {
	policy := metaBTestPolicy()
	policy.PolicyVersion = 2
	return Command{Kind: CmdUpdateQueuePolicy, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(),
		UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: "queue-a", ExpectedRevision: 1, Policy: policy}}
}

func TestMetaCommandValidAdmin(t *testing.T) {
	if err := metaBTestAdmin().Validate(); err != nil {
		t.Fatalf("合法管理员上下文被拒绝: %v", err)
	}
}

func TestMetaCommandAdminLimits(t *testing.T) {
	cases := []struct {
		name string
		edit func(*AdminContext)
	}{
		{"空action", func(a *AdminContext) { a.ActionID = "" }},
		{"空principal", func(a *AdminContext) { a.Principal = "" }},
		{"principal超长", func(a *AdminContext) { a.Principal = strings.Repeat("甲", 86) }},
		{"principal控制符", func(a *AdminContext) { a.Principal = "admin\nroot" }},
		{"reason空", func(a *AdminContext) { a.Reason = "" }},
		{"reason超长", func(a *AdminContext) { a.Reason = strings.Repeat("理", 342) }},
		{"reason首尾空白", func(a *AdminContext) { a.Reason = " 原因" }},
		{"request展示上限", func(a *AdminContext) { a.RequestID = strings.Repeat("r", 129) }},
		{"source展示上限", func(a *AdminContext) { a.Source = strings.Repeat("s", 257) }},
		{"wall展示上限", func(a *AdminContext) { a.ObservedWallTime = strings.Repeat("t", 129) }},
		{"展示字段非法UTF8", func(a *AdminContext) { a.Source = string([]byte{0xff}) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := *metaBTestAdmin()
			tc.edit(&a)
			if err := a.Validate(); err == nil {
				t.Fatal("非法管理员上下文未被拒绝")
			}
		})
	}
}

func TestMetaCommandValidGenesisWithoutAdmin(t *testing.T) {
	c := Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Genesis: &GenesisInput{FormatVersion: 1}}
	if err := c.Validate(); err != nil {
		t.Fatalf("合法 Genesis 被拒绝: %v", err)
	}
}

func TestMetaCommandSinglePayloadAndAdminPairing(t *testing.T) {
	valid := metaBTestCreateCommand()
	if err := valid.Validate(); err != nil {
		t.Fatalf("独立构造的完整 Create 命令被拒绝: %v", err)
	}
	cases := []struct {
		name string
		cmd  Command
	}{
		{"缺载荷", Command{Kind: CmdCreateQueue, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin()}},
		{"双载荷", func() Command {
			c := metaBCopyCreateCommand(valid)
			c.Genesis = &GenesisInput{FormatVersion: 1}
			return c
		}()},
		{"Genesis带管理员", Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(), Genesis: &GenesisInput{FormatVersion: 1}}},
		{"Genesis缺载荷", Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a"}},
		{"未知种类", Command{Kind: "OTHER", ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin()}},
		{"业务命令缺管理员", func() Command { c := metaBCopyCreateCommand(valid); c.Admin = nil; return c }()},
		{"Genesis版本错误", Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Genesis: &GenesisInput{FormatVersion: 2}}},
		{"Create分区数错配", func() Command {
			c := metaBCopyCreateCommand(valid)
			c.CreateQueue.Partitions = c.CreateQueue.Partitions[:1]
			return c
		}()},
		{"Create顺序错乱", func() Command {
			c := metaBCopyCreateCommand(valid)
			c.CreateQueue.Partitions[0], c.CreateQueue.Partitions[1] = c.CreateQueue.Partitions[1], c.CreateQueue.Partitions[0]
			return c
		}()},
		{"Create重复Owner", func() Command {
			c := metaBCopyCreateCommand(valid)
			c.CreateQueue.Partitions[1].OwnerGroupUID = c.CreateQueue.Partitions[0].OwnerGroupUID
			return c
		}()},
		{"Create重复ReplicaID", func() Command {
			c := metaBCopyCreateCommand(valid)
			c.CreateQueue.Partitions[1].Replicas[0].ReplicaID = 1
			return c
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cmd.Validate(); err == nil {
				t.Fatal("结构非法命令未被拒绝")
			}
		})
	}
}

func TestMetaCommandPayloadValidation(t *testing.T) {
	t.Run("Register revision与状态", func(t *testing.T) {
		c := Command{Kind: CmdRegisterNode, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(), RegisterNode: &RegisterNodeInput{Node: NodeRecord{UID: "node-a", Revision: 2, Endpoints: EndpointSet{Raft: "127.0.0.1:9001"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}, State: NodeJoining}}}
		if err := c.Validate(); err == nil {
			t.Fatal("非初始节点登记状态未被拒绝")
		}
	})
	t.Run("Update expected revision", func(t *testing.T) {
		c := Command{Kind: CmdUpdateNodeEndpoints, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(), UpdateNodeEndpoints: &UpdateNodeEndpointsInput{NodeUID: "node-a", Endpoints: EndpointSet{Raft: "127.0.0.1:9001"}, Binding: CertificateBinding{SAN: "node-a", Fingerprint: [32]byte{1}}}}
		if err := c.Validate(); err == nil {
			t.Fatal("零expected revision未被拒绝")
		}
	})
	t.Run("Update policy revision与静态策略", func(t *testing.T) {
		p := metaBTestPolicy()
		p.PolicyVersion = 2
		c := Command{Kind: CmdUpdateQueuePolicy, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaBTestAdmin(), UpdateQueuePolicy: &UpdateQueuePolicyInput{QueueUID: "queue-a", ExpectedRevision: 1, Policy: p}}
		if err := c.Validate(); err != nil {
			t.Fatalf("合法策略更新命令被拒绝: %v", err)
		}
		c.UpdateQueuePolicy.ExpectedRevision = 0
		if err := c.Validate(); err == nil {
			t.Fatal("零expected revision未被拒绝")
		}
	})
}

func TestMetaCommandCloneDeepCopiesPayload(t *testing.T) {
	c := metaBTestCreateCommand()
	cloned := c.Clone()
	if cloned.Admin == nil || cloned.CreateQueue == nil || len(cloned.CreateQueue.Definition.Partitions) == 0 || len(cloned.CreateQueue.Partitions) == 0 || len(cloned.CreateQueue.Partitions[0].Replicas) == 0 {
		t.Fatal("Clone 未保留命令载荷")
	}
	cloned.Admin.Reason = "修改副本"
	cloned.CreateQueue.Definition.Partitions[0] = "changed"
	cloned.CreateQueue.Partitions[0].Replicas[0].NodeUID = "changed"
	if c.Admin.Reason != "初始配置" || c.CreateQueue.Definition.Partitions[0] != "part-a" || c.CreateQueue.Partitions[0].Replicas[0].NodeUID != "node-a" {
		t.Fatal("Clone 修改污染了原命令")
	}
}
