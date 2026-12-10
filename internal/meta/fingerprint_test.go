package meta

import (
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func metaTestFingerprint(t *testing.T, cmd Command) [32]byte {
	t.Helper()
	fp, err := AdminFingerprint(cmd)
	if err != nil {
		t.Fatalf("合法管理命令摘要失败: %v", err)
	}
	return fp
}

func TestMetaFingerprintDisplayFieldsExcluded(t *testing.T) {
	base := metaBTestCreateCommand()
	fp := metaTestFingerprint(t, base)
	for _, edit := range []func(*Command){
		func(c *Command) { c.Admin.RequestID = "different" },
		func(c *Command) { c.Admin.Source = "different source" },
		func(c *Command) { c.Admin.ObservedWallTime = "different time" },
	} {
		changed := metaBCopyCreateCommand(base)
		edit(&changed)
		if got := metaTestFingerprint(t, changed); got != fp {
			t.Fatalf("展示字段变化不应改变摘要")
		}
	}
}

func TestMetaFingerprintIdentityAndBusinessBindings(t *testing.T) {
	base := metaBTestCreateCommand()
	baseFP := metaTestFingerprint(t, base)
	changes := []struct {
		name string
		edit func(*Command)
	}{
		{"action", func(c *Command) { c.Admin.ActionID = "action-2" }},
		{"principal", func(c *Command) { c.Admin.Principal = "另一个管理员" }},
		{"reason", func(c *Command) { c.Admin.Reason = "另一个原因" }},
		{"queue", func(c *Command) {
			c.CreateQueue.Definition.UID = "queue-b"
			for i := range c.CreateQueue.Partitions {
				c.CreateQueue.Partitions[i].QueueUID = "queue-b"
			}
		}},
		{"cluster", func(c *Command) { c.ClusterUID = "cluster-b" }},
		{"meta group", func(c *Command) { c.MetaGroupUID = "meta-b" }},
	}
	for _, tc := range changes {
		t.Run(tc.name, func(t *testing.T) {
			c := metaBCopyCreateCommand(base)
			tc.edit(&c)
			if got := metaTestFingerprint(t, c); got == baseFP {
				t.Fatal("身份或业务语义变化未改变摘要")
			}
		})
	}
}

func TestMetaFingerprintIncludesEveryPolicyField(t *testing.T) {
	base := metaBTestUpdatePolicyCommand()
	baseFP := metaTestFingerprint(t, base)
	changes := []struct {
		name string
		edit func(*queue.TaskPolicySnapshot)
	}{
		{"PolicyVersion", func(p *queue.TaskPolicySnapshot) { p.PolicyVersion++ }},
		{"MaxDeliveryAttempts", func(p *queue.TaskPolicySnapshot) { p.MaxDeliveryAttempts++ }},
		{"LeaseDuration", func(p *queue.TaskPolicySnapshot) { p.LeaseDuration++ }},
		{"RetryBaseDelay", func(p *queue.TaskPolicySnapshot) { p.RetryBaseDelay++ }},
		{"RetryMultiplier", func(p *queue.TaskPolicySnapshot) { p.RetryMultiplier++ }},
		{"RetryMaxDelay", func(p *queue.TaskPolicySnapshot) { p.RetryMaxDelay++ }},
		{"TerminalResultRetention", func(p *queue.TaskPolicySnapshot) { p.TerminalResultRetention++ }},
		{"RedriveCooldown", func(p *queue.TaskPolicySnapshot) { p.RedriveCooldown++ }},
		{"MaxMessageBytes", func(p *queue.TaskPolicySnapshot) { p.MaxMessageBytes++ }},
	}
	for _, tc := range changes {
		t.Run(tc.name, func(t *testing.T) {
			c := metaBCopyCreateCommand(base)
			tc.edit(&c.UpdateQueuePolicy.Policy)
			if got := metaTestFingerprint(t, c); got == baseFP {
				t.Fatal("策略字段变化未改变摘要")
			}
		})
	}
	badAlgorithm := metaBTestUpdatePolicyCommand()
	badAlgorithm.UpdateQueuePolicy.Policy.RetryAlgorithm = "untrusted"
	if _, err := AdminFingerprint(badAlgorithm); err == nil {
		t.Fatal("未知重试策略不得生成摘要")
	}
}

func TestMetaFingerprintIncludesPlacementFields(t *testing.T) {
	base := metaBTestCreateCommand()
	baseFP := metaTestFingerprint(t, base)
	changes := []struct {
		name string
		edit func(*Command)
	}{
		{"definition name", func(c *Command) { c.CreateQueue.Definition.Name = "payments" }},
		{"RF", func(c *Command) {
			c.CreateQueue.Definition.RF = 1
			c.CreateQueue.Definition.DevelopmentSingleNode = true
			for i := range c.CreateQueue.Partitions {
				c.CreateQueue.Partitions[i].Replicas = c.CreateQueue.Partitions[i].Replicas[:1]
			}
		}},
		{"partition uid", func(c *Command) {
			c.CreateQueue.Partitions[0].UID = "part-0"
			c.CreateQueue.Definition.Partitions[0] = "part-0"
		}},
		{"partition queue uid", func(c *Command) {
			c.CreateQueue.Definition.UID = "queue-x"
			for i := range c.CreateQueue.Partitions {
				c.CreateQueue.Partitions[i].QueueUID = "queue-x"
			}
		}},
		{"owner group", func(c *Command) { c.CreateQueue.Partitions[0].OwnerGroupUID = "owner-x" }},
		{"replica node", func(c *Command) { c.CreateQueue.Partitions[0].Replicas[0].NodeUID = "node-x" }},
		{"replica id", func(c *Command) { c.CreateQueue.Partitions[0].Replicas[2].ReplicaID += 4 }},
	}
	for _, tc := range changes {
		t.Run(tc.name, func(t *testing.T) {
			c := metaBCopyCreateCommand(base)
			tc.edit(&c)
			if got := metaTestFingerprint(t, c); got == baseFP {
				t.Fatal("业务字段变化未改变摘要")
			}
		})
	}
	for _, tc := range []struct {
		name string
		edit func(*Command)
	}{
		{"revision", func(c *Command) { c.CreateQueue.Definition.Revision = 2 }},
		{"development marker", func(c *Command) { c.CreateQueue.Definition.DevelopmentSingleNode = true }},
		{"lifecycle", func(c *Command) { c.CreateQueue.Definition.LifecycleEpoch = 2 }},
		{"mode", func(c *Command) { c.CreateQueue.Definition.Mode = queue.ModeActive }},
		{"placement epoch", func(c *Command) { c.CreateQueue.Partitions[0].PlacementEpoch = 2 }},
		{"partition state", func(c *Command) { c.CreateQueue.Partitions[0].State = PartitionActive }},
	} {
		t.Run("拒绝固定初值/状态 "+tc.name, func(t *testing.T) {
			c := metaBCopyCreateCommand(base)
			tc.edit(&c)
			if _, err := AdminFingerprint(c); err == nil {
				t.Fatal("违反初始计划约束的命令不应生成摘要")
			}
		})
	}
}

func TestMetaFingerprintRejectsInvalidAndGenesis(t *testing.T) {
	genesis := Command{Kind: CmdGenesis, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Genesis: &GenesisInput{FormatVersion: 1}}
	if _, err := AdminFingerprint(genesis); err == nil {
		t.Fatal("Genesis 不应生成管理员语义摘要")
	}
	invalid := metaBTestCreateCommand()
	invalid.CreateQueue.Definition.Policy.LeaseDuration = 2 * time.Second
	if _, err := AdminFingerprint(invalid); err == nil {
		t.Fatal("非法策略命令不应生成摘要")
	}
	unordered := metaBTestCreateCommand()
	unordered.CreateQueue.Definition.Partitions[0], unordered.CreateQueue.Definition.Partitions[1] = unordered.CreateQueue.Definition.Partitions[1], unordered.CreateQueue.Definition.Partitions[0]
	if _, err := AdminFingerprint(unordered); err == nil {
		t.Fatal("无序分区命令不应生成摘要")
	}
}
