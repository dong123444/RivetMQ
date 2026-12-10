package queue

import (
	"strings"
	"testing"
)

func capabilityInputForTest() ServiceCapabilityInput {
	return ServiceCapabilityInput{
		Fence: serviceFenceInputForTest(), GrantActionID: "grant-1", GrantPosition: Position{Index: 1001},
		Target: ServiceTarget{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{3}},
	}
}

func TestServiceCapabilityHeadAndFloor(t *testing.T) {
	in := capabilityInputForTest()
	head, code, err := ReduceServiceCapability(nil, in, Position{Index: 3})
	if err != nil || code != ServiceFenceApplied {
		t.Fatalf("首次安装: %s %v", code, err)
	}
	cases := []struct {
		name   string
		change func(*ServiceCapabilityInput)
		want   ServiceFenceCode
	}{
		{"幂等保首次位置", func(*ServiceCapabilityInput) {}, ServiceFenceAlreadyApplied},
		{"同版本改内容", func(v *ServiceCapabilityInput) { v.Target.PlacementDigest[0]++ }, ServiceFenceConflict},
		{"未知权威域", func(v *ServiceCapabilityInput) { v.Fence.Token.MetaGroupUID = "other"; v.Target.MetaGroupUID = "other" }, ServiceFenceConflict},
		{"未来代未推进claim", func(v *ServiceCapabilityInput) { v.Fence.Token.Epoch++ }, ServiceFenceConflict},
		{"同代扩大授权版本", func(v *ServiceCapabilityInput) {
			v.GrantPosition.Index++
			v.GrantActionID = "grant-2"
			v.Target.PlacementEpoch++
		}, ServiceFenceApplied},
		{"新代", func(v *ServiceCapabilityInput) {
			v.Fence.Token.Epoch++
			v.Fence.Token.BootID[0]++
			v.Fence.ClaimPosition.Index++
			v.Fence.ClaimActionID = "claim-2"
			v.GrantPosition.Index += 2
		}, ServiceFenceApplied},
		{"同代改变claim", func(v *ServiceCapabilityInput) { v.Fence.ClaimActionID = "forged"; v.GrantPosition.Index++ }, ServiceFenceConflict},
		{"更换数据组", func(v *ServiceCapabilityInput) { v.Target.OwnerGroupUID = "other"; v.GrantPosition.Index++ }, ServiceFenceConflict},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			next := in
			c.change(&next)
			got, code, err := ReduceServiceCapability(&head, next, Position{Index: 4})
			if err != nil || code != c.want {
				t.Fatalf("转移: %s %v", code, err)
			}
			if code != ServiceFenceApplied && got != head {
				t.Fatal("拒绝或幂等改变原head")
			}
		})
	}
	newer := in
	newer.GrantPosition.Index++
	newer.GrantActionID = "grant-2"
	updated, _, _ := ReduceServiceCapability(&head, newer, Position{Index: 4})
	if got, code, err := ReduceServiceCapability(&updated, in, Position{Index: 5}); err != nil || code != ServiceFenceStale || got != updated {
		t.Fatal("旧授权回灌", code, err)
	}
}

func TestServiceExecutionRequiresExactCapabilityAndFence(t *testing.T) {
	in := capabilityInputForTest()
	cap, _, _ := ReduceServiceCapability(nil, in, Position{Index: 3})
	fence, _, _ := ReduceServiceFence(nil, in.Fence, Position{Index: 2})
	exec := ServiceExecution{Token: in.Fence.Token, ClaimActionID: in.Fence.ClaimActionID, ClaimPosition: in.Fence.ClaimPosition, GrantActionID: in.GrantActionID, GrantPosition: in.GrantPosition, Target: in.Target}
	if !ValidateServiceExecution(&fence, &cap, exec) {
		t.Fatal("合法授权被拒绝")
	}
	if ValidateServiceExecution(nil, &cap, exec) || ValidateServiceExecution(&fence, nil, exec) {
		t.Fatal("缺少权威事实被接受")
	}
	lateFence := fence
	lateFence.InstalledPosition = Position{Index: 4}
	if ValidateServiceExecution(&lateFence, &cap, exec) {
		t.Fatal("安装于身份围栏之前的授权被接受")
	}
	for _, change := range []func(*ServiceExecution){
		func(v *ServiceExecution) { v.Token.Epoch++ },
		func(v *ServiceExecution) { v.GrantPosition.Index++ },
		func(v *ServiceExecution) { v.Target.PlacementDigest[0]++ },
		func(v *ServiceExecution) { v.ClaimActionID = "forged" },
	} {
		bad := exec
		change(&bad)
		if ValidateServiceExecution(&fence, &cap, bad) {
			t.Fatal("伪造或未来资格被接受")
		}
	}
	newClaim := in.Fence
	newClaim.Token.Epoch++
	newClaim.ClaimPosition.Index++
	newClaim.ClaimActionID = "claim-2"
	newFence, _, _ := ReduceServiceFence(&fence, newClaim, Position{Index: 4})
	if ValidateServiceExecution(&newFence, &cap, exec) {
		t.Fatal("高代marker没有撤回旧授权")
	}
}

func TestDataExecutionSourceCannotDisguiseBusinessAsSystem(t *testing.T) {
	for _, kind := range []CommandKind{CmdPublish, CmdClaim, CmdACK, CmdRenew, CmdRetryableNACK, CmdPublishBatch, CmdACKBatch, CmdRedrive, CmdForceRedrive, CmdDiscard} {
		if (DataExecutionSource{SystemOperation: kind}).Validate(kind) == nil {
			t.Fatalf("业务伪装内部动作: %s", kind)
		}
	}
	if (DataExecutionSource{SystemOperation: CmdExpire}).Validate(CmdExpire) != nil {
		t.Fatal("合法内部定时器被拒绝")
	}
	if (DataExecutionSource{SystemOperation: CmdExpire}).Validate(CmdRetryReady) == nil {
		t.Fatal("内部动作来源与命令不匹配")
	}
}

func TestServiceCapabilityRejectsInvalidSourcesAndRegression(t *testing.T) {
	in := capabilityInputForTest()
	head, _, _ := ReduceServiceCapability(nil, in, Position{Index: 3})
	for name, change := range map[string]func(*ServiceCapabilityInput){
		"空目标":        func(v *ServiceCapabilityInput) { v.Target.PartitionUID = "" },
		"过长目标":       func(v *ServiceCapabilityInput) { v.Target.QueueUID = QueueUID(strings.Repeat("x", 129)) },
		"空摘要":        func(v *ServiceCapabilityInput) { v.Target.PlacementDigest = [32]byte{} },
		"无placement": func(v *ServiceCapabilityInput) { v.Target.PlacementEpoch = 0 },
		"无lifecycle": func(v *ServiceCapabilityInput) { v.Target.LifecycleEpoch = 0 },
		"无授权动作":      func(v *ServiceCapabilityInput) { v.GrantActionID = "" },
		"授权不晚于claim": func(v *ServiceCapabilityInput) { v.GrantPosition = v.Fence.ClaimPosition },
		"非Meta条目位置":  func(v *ServiceCapabilityInput) { v.GrantPosition.Ordinal = 1 },
		"目标跨权威域":     func(v *ServiceCapabilityInput) { v.Target.MetaGroupUID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := in
			change(&bad)
			got, code, err := ReduceServiceCapability(&head, bad, Position{Index: 4})
			if err != nil || code != ServiceFenceInvalidCommand || got != head {
				t.Fatalf("非法来源应正常拒绝且不改变head: %s %v", code, err)
			}
		})
	}
	newer := in
	newer.GrantPosition.Index++
	newer.Target.PlacementEpoch = 2
	newer.Target.LifecycleEpoch = 2
	current, _, _ := ReduceServiceCapability(&head, newer, Position{Index: 4})
	rollback := newer
	rollback.GrantPosition.Index++
	rollback.Target.PlacementEpoch = 1
	if got, code, err := ReduceServiceCapability(&current, rollback, Position{Index: 5}); err != nil || code != ServiceFenceStale || got != current {
		t.Fatal("高授权位置掩盖placement回退", code, err)
	}
	if _, _, err := ReduceServiceCapability(&head, in, Position{Index: 3}); err == nil {
		t.Fatal("Data位置未前进仍成功")
	}
	corrupt := head
	corrupt.InstalledPosition.Index = 0
	if _, _, err := ReduceServiceCapability(&corrupt, in, Position{Index: 4}); err == nil {
		t.Fatal("损坏的既有head被正常覆盖")
	}
}
