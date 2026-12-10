package meta

import (
	"strings"
	"testing"
)

func TestEnrollmentCommandFingerprintBindsRequestSemantics(t *testing.T) {
	command := Command{
		Kind:         CmdEnrollDataNode,
		ClusterUID:   "cluster-a",
		MetaGroupUID: "meta-a",
		Admin: &AdminContext{
			ActionID: "enroll-1", Principal: "operator-a", Reason: "capacity",
			RequestID: "display-1", Source: "test", ObservedWallTime: "2026-10-29T00:00:00Z",
		},
		EnrollDataNode: &EnrollDataNodeInput{
			NodeUID: "node-d",
			Endpoints: EndpointSet{
				Client: "127.0.0.1:9101", Admin: "127.0.0.1:9102", Raft: "127.0.0.1:9103",
			},
			Binding:     CertificateBinding{SAN: "node-d.example", Fingerprint: [32]byte{1}},
			FaultDomain: "zone-a",
		},
	}

	fingerprint, err := AdminFingerprint(command)
	if err != nil {
		t.Fatalf("登记命令应能校验并计算指纹: %v", err)
	}

	metadataOnly := command.Clone()
	metadataOnly.Admin.RequestID = "display-2"
	metadataOnly.Admin.Source = "another-display-source"
	metadataOnly.Admin.ObservedWallTime = "2026-10-29T01:00:00Z"
	metadataFingerprint, err := AdminFingerprint(metadataOnly)
	if err != nil {
		t.Fatalf("展示字段变化不应使登记命令无效: %v", err)
	}
	if metadataFingerprint != fingerprint {
		t.Fatal("RequestID、Source、ObservedWallTime 不得参与登记指纹")
	}

	semanticChanges := []struct {
		name   string
		change func(*Command)
	}{
		{"action ID", func(c *Command) { c.Admin.ActionID = "enroll-other" }},
		{"cluster UID", func(c *Command) { c.ClusterUID = "cluster-other" }},
		{"MetaGroup UID", func(c *Command) { c.MetaGroupUID = "meta-other" }},
		{"principal", func(c *Command) { c.Admin.Principal = "operator-b" }},
		{"reason", func(c *Command) { c.Admin.Reason = "different reason" }},
		{"node UID", func(c *Command) { c.EnrollDataNode.NodeUID = "node-e" }},
		{"client endpoint", func(c *Command) { c.EnrollDataNode.Endpoints.Client = "127.0.0.1:9201" }},
		{"admin endpoint", func(c *Command) { c.EnrollDataNode.Endpoints.Admin = "127.0.0.1:9202" }},
		{"raft endpoint", func(c *Command) { c.EnrollDataNode.Endpoints.Raft = "127.0.0.1:9203" }},
		{"binding SAN", func(c *Command) { c.EnrollDataNode.Binding.SAN = "other.example" }},
		{"binding fingerprint", func(c *Command) { c.EnrollDataNode.Binding.Fingerprint[0] = 2 }},
		{"fault domain", func(c *Command) { c.EnrollDataNode.FaultDomain = "zone-b" }},
	}
	for _, tc := range semanticChanges {
		t.Run(tc.name, func(t *testing.T) {
			changed := command.Clone()
			tc.change(&changed)
			got, err := AdminFingerprint(changed)
			if err != nil {
				t.Fatalf("语义变更后的登记命令仍应有效: %v", err)
			}
			if got == fingerprint {
				t.Fatal("登记语义变化必须改变请求指纹")
			}
		})
	}
}

func TestEnrollDataNodeAllowsRaftOnlyAndRequiresValidRaft(t *testing.T) {
	command := Command{
		Kind:         CmdEnrollDataNode,
		ClusterUID:   "cluster-a",
		MetaGroupUID: "meta-a",
		Admin:        &AdminContext{ActionID: "enroll-2", Principal: "operator-a", Reason: "capacity"},
		EnrollDataNode: &EnrollDataNodeInput{
			NodeUID:   "node-d",
			Endpoints: EndpointSet{Raft: "127.0.0.1:9103"},
			Binding:   CertificateBinding{SAN: "node-d.example", Fingerprint: [32]byte{1}},
		},
	}
	if err := command.Validate(); err != nil {
		t.Fatalf("仅提供必需 Raft endpoint 的登记应通过: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*EnrollDataNodeInput)
	}{
		{name: "Client 为空", change: func(input *EnrollDataNodeInput) { input.Endpoints.Admin = "127.0.0.1:9102" }},
		{name: "Admin 为空", change: func(input *EnrollDataNodeInput) { input.Endpoints.Client = "127.0.0.1:9101" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			valid := command.Clone()
			test.change(valid.EnrollDataNode)
			if err := valid.Validate(); err != nil {
				t.Fatalf("Client/Admin 分别为空时应允许登记: %v", err)
			}
		})
	}
	for _, test := range []struct {
		name   string
		change func(*EnrollDataNodeInput)
	}{
		{name: "Client 非空非法", change: func(input *EnrollDataNodeInput) { input.Endpoints.Client = "bad" }},
		{name: "Admin 非空非法", change: func(input *EnrollDataNodeInput) { input.Endpoints.Admin = "bad" }},
		{name: "Raft 为空", change: func(input *EnrollDataNodeInput) { input.Endpoints.Raft = "" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			invalid := command.Clone()
			test.change(invalid.EnrollDataNode)
			if err := invalid.Validate(); err == nil {
				t.Fatal("无效登记 endpoint 应拒绝")
			}
		})
	}
}

func TestEnrollDataNodeValidationErrorOrderIsStable(t *testing.T) {
	input := EnrollDataNodeInput{NodeUID: "node-d", Endpoints: EndpointSet{Client: "bad", Admin: "bad", Raft: "bad"}, Binding: CertificateBinding{SAN: "node-d", Fingerprint: [32]byte{1}}}
	var first string
	for i := 0; i < 10; i++ {
		err := input.Validate()
		if err == nil {
			t.Fatal("非法 endpoint 必须拒绝")
		}
		if i == 0 {
			first = err.Error()
		} else if err.Error() != first {
			t.Fatalf("验证错误顺序不稳定: %q != %q", err, first)
		}
	}
	if !strings.Contains(first, "Client") {
		t.Fatalf("首个错误应固定来自 Client endpoint: %s", first)
	}
}

func TestEnrollDataNodeCommandCloneAndValidation(t *testing.T) {
	input := &EnrollDataNodeInput{
		NodeUID:     "node-e",
		Endpoints:   EndpointSet{Client: "127.0.0.1:9201", Admin: "127.0.0.1:9202", Raft: "127.0.0.1:9203"},
		Binding:     CertificateBinding{SAN: "node-e.example", Fingerprint: [32]byte{3}},
		FaultDomain: "zone-b",
	}
	command := Command{Kind: CmdEnrollDataNode, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: &AdminContext{ActionID: "enroll-3", Principal: "operator-a", Reason: "capacity"}, EnrollDataNode: input}
	if err := command.Validate(); err != nil {
		t.Fatalf("有效登记命令应通过静态校验: %v", err)
	}
	clone := command.Clone()
	if clone.EnrollDataNode == nil || clone.EnrollDataNode == input || *clone.EnrollDataNode != *input {
		t.Fatal("Clone 必须独立复制登记输入")
	}
	clone.EnrollDataNode.NodeUID = "node-other"
	if command.EnrollDataNode.NodeUID != "node-e" {
		t.Fatal("修改克隆不得改变原始登记载荷")
	}
	clone.Kind = CmdEnableControlCatalog
	if err := clone.Validate(); err == nil {
		t.Fatal("登记载荷不得与其他 command kind 混用")
	}
}

func TestEnrollmentApplyReplayAndUIDExclusion(t *testing.T) {
	v, attrs := catalogTestView(t)
	if got := metaTestReduceApply(t, v, catalogTestCommand(v, "catalog-for-enrollment", attrs)); got.Code != CodeApplied {
		t.Fatalf("启用目录失败: %s", got.Code)
	}
	command := enrollmentTestCommand(v, "enroll-node-z", "node-z")
	first := metaTestReduceApply(t, v, command)
	if first.Code != CodeApplied || first.NodeUID != "node-z" || first.Revision != 1 {
		t.Fatalf("首次登记结果不匹配: %+v", first)
	}
	node, ok := v.Node("node-z")
	if !ok || node.State != NodeJoining || node.Revision != 1 || !v.IDUsed(UsedID{Kind: IDNode, Value: "node-z"}) {
		t.Fatal("成功登记没有原子创建 JOINING Node 和永久 Node UID")
	}
	intent, ok := v.EnrollmentIntent(command.Admin.ActionID)
	if !ok || intent.NodeUID != "node-z" || intent.CommitPosition != first.AppliedPosition {
		t.Fatal("成功登记缺少匹配 intent")
	}
	execution, ok := v.EnrollmentExecution(command.Admin.ActionID)
	if !ok || execution.Phase != EnrollmentPhaseEnrolled || execution.Revision != 1 || execution.Completed {
		t.Fatal("成功登记缺少 ENROLLED 初始 execution")
	}
	state, ok := v.CatalogState()
	if !ok || state.Revision != 2 || state.NodeCount != 4 || state.LastActionID != command.Admin.ActionID {
		t.Fatalf("登记未推进当前目录版本: %+v", state)
	}
	replayed := metaTestReduceApply(t, v, command.Clone())
	if replayed.Code != CodeAlreadyApplied || replayed.AppliedPosition != first.AppliedPosition {
		t.Fatalf("同 ActionID 重放未返回首次结果投影: %+v", replayed)
	}
	other := enrollmentTestCommand(v, "enroll-node-y", "node-z")
	conflict := metaTestReduceApply(t, v, other)
	if conflict.Code != CodeConflict || conflict.AuditSequence == 0 {
		t.Fatalf("同一 NodeUID 不得再次登记: %+v", conflict)
	}
	if len(v.enrollmentIntents) != 1 || len(v.enrollmentExecutions) != 1 || len(v.enrollmentNodeIndexes) != 1 {
		t.Fatal("拒绝重复 UID 留下了登记执行或活动索引")
	}
}

func enrollmentTestCommand(v *metaTestView, action ActionID, uid NodeUID) Command {
	return Command{Kind: CmdEnrollDataNode, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: metaTestAdmin(string(action)), EnrollDataNode: &EnrollDataNodeInput{
		NodeUID:   uid,
		Endpoints: EndpointSet{Client: "127.0.0.1:9501", Admin: "127.0.0.1:9502", Raft: "127.0.0.1:9503"},
		Binding:   CertificateBinding{SAN: string(uid), Fingerprint: [32]byte{9}}, FaultDomain: "rack-z",
	}}
}
