package queue

import (
	"strings"
	"testing"
)

func serviceFenceInputForTest() ServiceFenceInput {
	return ServiceFenceInput{Token: ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "node", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}}, ClaimActionID: "claim-1", ClaimPosition: Position{Index: 1000}}
}

func TestServiceFenceTransitions(t *testing.T) {
	input := serviceFenceInputForTest()
	first, code, err := ReduceServiceFence(nil, input, Position{Index: 3})
	if err != nil || code != ServiceFenceApplied || first.InstalledPosition.Index != 3 {
		t.Fatalf("首次安装失败: %+v %s %v", first, code, err)
	}
	if !ServiceTokenMatches(&first, input.Token) || ServiceTokenMatches(nil, input.Token) {
		t.Fatal("当前token匹配错误")
	}
	tests := []struct {
		name   string
		mutate func(*ServiceFenceInput)
		want   ServiceFenceCode
	}{
		{"幂等", func(*ServiceFenceInput) {}, ServiceFenceAlreadyApplied},
		{"同代不同Boot", func(v *ServiceFenceInput) { v.Token.BootID[0]++ }, ServiceFenceConflict},
		{"同代不同key", func(v *ServiceFenceInput) { v.Token.PublicKey[0]++ }, ServiceFenceConflict},
		{"同代不同claim", func(v *ServiceFenceInput) { v.ClaimActionID = "other" }, ServiceFenceConflict},
		{"更换权威域", func(v *ServiceFenceInput) { v.Token.MetaGroupUID = "other"; v.Token.Epoch = 3; v.ClaimPosition.Index++ }, ServiceFenceConflict},
		{"跨代claim不前进", func(v *ServiceFenceInput) { v.Token.Epoch = 5 }, ServiceFenceConflict},
		{"跨代", func(v *ServiceFenceInput) { v.Token.Epoch = 5; v.ClaimActionID = "claim-5"; v.ClaimPosition.Index++ }, ServiceFenceApplied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := input
			tt.mutate(&next)
			got, code, err := ReduceServiceFence(&first, next, Position{Index: 4})
			if err != nil || code != tt.want {
				t.Fatalf("错误转移: %+v %s %v", got, code, err)
			}
			if code != ServiceFenceApplied && got != first {
				t.Fatal("拒绝/幂等改变旧head")
			}
			if code == ServiceFenceApplied && got.InstalledPosition.Index != 4 {
				t.Fatal("新安装位置未保存")
			}
		})
	}
	newer := input
	newer.Token.Epoch = 5
	newer.ClaimPosition.Index++
	head, _, _ := ReduceServiceFence(&first, newer, Position{Index: 4})
	got, code, err := ReduceServiceFence(&head, input, Position{Index: 5})
	if err != nil || code != ServiceFenceStale || got != head {
		t.Fatal("旧代应拒绝且不变", code, err)
	}
	if ServiceTokenMatches(&head, input.Token) {
		t.Fatal("旧token匹配了新head")
	}
	future := head.Token
	future.Epoch++
	if ServiceTokenMatches(&head, future) {
		t.Fatal("未来token不能自行抬高head")
	}
}

func TestServiceFenceValidationAndPositionDomains(t *testing.T) {
	input := serviceFenceInputForTest()
	head, _, err := ReduceServiceFence(nil, input, Position{Index: 2})
	if err != nil {
		t.Fatal(err)
	}
	// Meta位置可以大于Data位置，二者不能直接比较。
	if head.Validate() != nil {
		t.Fatal("不同日志域位置被混比")
	}
	for name, mutate := range map[string]func(*ServiceFenceInput){
		"空cluster": func(v *ServiceFenceInput) { v.Token.ClusterUID = "" }, "非法UTF8": func(v *ServiceFenceInput) { v.Token.NodeUID = "\xff" }, "空白": func(v *ServiceFenceInput) { v.Token.MetaGroupUID = " meta" }, "超长": func(v *ServiceFenceInput) { v.ClaimActionID = strings.Repeat("x", 129) }, "零代": func(v *ServiceFenceInput) { v.Token.Epoch = 0 }, "零Boot": func(v *ServiceFenceInput) { v.Token.BootID = [16]byte{} }, "零key": func(v *ServiceFenceInput) { v.Token.PublicKey = [32]byte{} }, "零claim": func(v *ServiceFenceInput) { v.ClaimPosition = Position{} }, "claim子项": func(v *ServiceFenceInput) { v.ClaimPosition.Ordinal = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := input
			mutate(&bad)
			if bad.Validate() == nil {
				t.Fatal("非法输入未拒绝")
			}
			got, code, err := ReduceServiceFence(&head, bad, Position{Index: 3})
			if err != nil || code != ServiceFenceInvalidCommand || got != head {
				t.Fatalf("输入错误应为正常拒绝: %+v %s %v", got, code, err)
			}
		})
	}
	for _, pos := range []Position{{}, {Index: 2}, {Index: 1}, {Index: 3, Ordinal: 1}} {
		if _, _, err := ReduceServiceFence(&head, input, pos); err == nil {
			t.Fatalf("非法Data应用位置被接受: %+v", pos)
		}
	}
	bad := head
	bad.Token.Epoch = 0
	if _, _, err := ReduceServiceFence(&bad, input, Position{Index: 3}); err == nil {
		t.Fatal("非法前态应报真实错误")
	}
}
