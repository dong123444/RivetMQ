package meta

import (
	"crypto/ed25519"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceRetirementRequiresMarkerAtFreshQuorumAndExactTarget(t *testing.T) {
	grant := sealedGrantForTest(t, serviceGrantFixture())
	root, _ := NewServiceDataLedger(grant.Claim)
	granted, _, _ := AdvanceServiceDataLedger(root, grant.Claim, grant)
	next := serviceSuccessorForTest(grant.Claim)
	_, record, _, _ := FreezeServiceDataLedger(granted, next)
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	reporter := next
	copy(reporter.PublicKey[:], key.Public().(ed25519.PublicKey))
	control := ServiceRetirementControl{Coordinator: reporter, Subject: record.Subject, Marker: next,
		RetirementDigest: record.Digest, OriginalTarget: record.Targets[0], Target: record.Targets[0],
		Owner: reporter.Instance.NodeUID, ReplicaID: 4, BootstrapDigest: [32]byte{5}, Nonce: [16]byte{6}}
	message, err := ServiceRetirementControlSigningBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.Signature = ed25519.Sign(key, message)
	input := ServiceRetirementEvidence{Control: control, Reporter: reporter, RunID: [16]byte{7}, RequestID: [16]byte{8},
		Term: 2, LeaderSession: 3, RuntimeEpoch: 4, ReadIndex: 10, AppliedIndex: 11, CommitIndex: 12,
		ConfigurationDigest: [32]byte{9}, FencePosition: queue.Position{Index: 9}}
	message, err = ServiceRetirementEvidenceSigningBytes(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Signature = ed25519.Sign(key, message)
	if err := input.Verify(); err != nil || !input.Matches(record, 0) || input.Matches(record, 1) {
		t.Fatal("合法签名及精确冻结目标未归档", err)
	}
	for name, mutate := range map[string]func(*ServiceRetirementEvidence){
		"读水位早于 marker":   func(e *ServiceRetirementEvidence) { e.ReadIndex = 8 },
		"同代 marker":      func(e *ServiceRetirementEvidence) { e.Control.Marker = e.Control.Subject },
		"替换 owner group": func(e *ServiceRetirementEvidence) { e.Control.Target.OwnerGroupUID = "foreign" },
		"重放其他请求":         func(e *ServiceRetirementEvidence) { e.Control.Nonce[1]++ },
		"篡改原生 run":       func(e *ServiceRetirementEvidence) { e.RunID[1]++ },
	} {
		t.Run(name, func(t *testing.T) {
			changed := input.Clone()
			mutate(&changed)
			if changed.Verify() == nil {
				t.Fatal("接受与原始 Data 读不匹配的证据")
			}
		})
	}
}

func serviceSuccessorForTest(old ServiceClaim) ServiceClaim {
	next := old
	next.Instance.ServiceEpoch++
	next.Instance.BootID[0]++
	next.ActionID, next.Position.Index = "takeover", 20
	return next
}

func TestServiceGrantTakeoverOrdering(t *testing.T) {
	g := sealedGrantForTest(t, serviceGrantFixture())
	root, err := NewServiceDataLedger(g.Claim)
	if err != nil {
		t.Fatal(err)
	}
	granted, code, err := AdvanceServiceDataLedger(root, g.Claim, g)
	if err != nil || code != CodeApplied {
		t.Fatal(code, err)
	}
	next := serviceSuccessorForTest(g.Claim)
	frozen, retirement, code, err := FreezeServiceDataLedger(granted, next)
	if err != nil || code != CodeApplied || frozen.Validate() != nil || retirement.Validate() != nil || !reflect.DeepEqual(retirement.Targets, g.Targets) {
		t.Fatal("grant在接管前必须完整进入冻结闭包", code, err)
	}
	late := g.Clone()
	late.ActionID = "late-grant"
	late.Position.Index = 21
	late = sealedGrantForTest(t, late)
	unchanged, code, err := AdvanceServiceDataLedger(frozen, g.Claim, late)
	if err != nil || code != CodeStaleFence || !reflect.DeepEqual(unchanged, frozen) {
		t.Fatal("冻结后仍扩张旧账本", code, err)
	}
	_, record, code, err := FreezeServiceDataLedger(frozen, next)
	if err != nil || code != CodeAlreadyApplied || !reflect.DeepEqual(record, retirement) {
		t.Fatal("同一冻结重放发生漂移", code, err)
	}
	// 相反顺序中，接管先冻结原始空根；迟到grant不能倒灌到空闭包。
	emptyFrozen, emptyRecord, code, err := FreezeServiceDataLedger(root, next)
	if err != nil || code != CodeApplied || len(emptyRecord.Targets) != 0 || emptyRecord.Validate() != nil {
		t.Fatal(code, err)
	}
	_, code, err = AdvanceServiceDataLedger(emptyFrozen, g.Claim, g)
	if err != nil || code != CodeStaleFence {
		t.Fatal("空根冻结后仍接受迟到授权", code, err)
	}
}

func TestServiceRetirementCannotLoseFrozenTargetOrForgeEmptyRoot(t *testing.T) {
	g := sealedGrantForTest(t, serviceGrantFixture())
	root, _ := NewServiceDataLedger(g.Claim)
	granted, _, _ := AdvanceServiceDataLedger(root, g.Claim, g)
	_, record, _, err := FreezeServiceDataLedger(granted, serviceSuccessorForTest(g.Claim))
	if err != nil {
		t.Fatal(err)
	}
	changed := record.Clone()
	changed.Targets = nil
	if changed.Validate() == nil {
		t.Fatal("删除账本目标伪装NO_DATA")
	}
	changed = record.Clone()
	changed.Targets[0].OwnerGroupUID = "other"
	if changed.Validate() == nil || record.Targets[0].OwnerGroupUID != "o" {
		t.Fatal("闭包改写或Clone共享内存")
	}
	if _, _, _, err := FreezeServiceDataLedger(ServiceDataLedger{}, serviceSuccessorForTest(g.Claim)); err == nil {
		t.Fatal("不存在的账本被当作原始空根")
	}
	for _, field := range []string{"epoch", "position", "scope", "node"} {
		t.Run(field, func(t *testing.T) {
			next := serviceSuccessorForTest(g.Claim)
			switch field {
			case "epoch":
				next.Instance.ServiceEpoch++
			case "position":
				next.Position = g.Position
			case "scope":
				next.MetaGroupUID = "foreign"
			case "node":
				next.Instance.NodeUID = "other"
			}
			_, _, code, err := FreezeServiceDataLedger(granted, next)
			if err != nil || code != CodeInvalidState {
				t.Fatal(code, err)
			}
		})
	}
}

func TestServiceGrantLedgerUnionBudgetBeforeExpansion(t *testing.T) {
	g := serviceGrantFixture()
	g.Targets = make([]queue.ServiceTarget, maxServiceGrantTargets)
	for i := range g.Targets {
		target := serviceGrantFixture().Targets[0]
		target.PlacementEpoch = uint64(i + 1)
		g.Targets[i] = target
	}
	g = sealedGrantForTest(t, g)
	root, _ := NewServiceDataLedger(g.Claim)
	full, code, err := AdvanceServiceDataLedger(root, g.Claim, g)
	if err != nil || code != CodeApplied || len(full.Targets) != maxServiceGrantTargets {
		t.Fatal(code, err)
	}
	next := serviceGrantFixture()
	next.Position.Index++
	next.ActionID = "grant-2"
	next.Targets[0].PlacementEpoch = 1025
	next = sealedGrantForTest(t, next)
	rejected, code, err := AdvanceServiceDataLedger(full, g.Claim, next)
	if err != nil || code != CodeInvalidState || !reflect.DeepEqual(rejected, full) {
		t.Fatal("扩张超额发生截断或部分变更", code, err)
	}
	if _, record, code, err := FreezeServiceDataLedger(full, serviceSuccessorForTest(g.Claim)); err != nil || code != CodeApplied || len(record.Targets) != 1024 {
		t.Fatal("满额不能阻断已有目标冻结", code, err)
	}
}
