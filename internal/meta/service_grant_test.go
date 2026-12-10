package meta

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServicePlacementDigestMatchesMembershipContract(t *testing.T) {
	for _, state := range []PartitionState{PartitionCreating, PartitionActive} {
		for _, replicas := range [][]ReplicaPlacement{{{NodeUID: "A", ReplicaID: 11}}, {{NodeUID: "A", ReplicaID: 11}, {NodeUID: "B", ReplicaID: 12}, {NodeUID: "C", ReplicaID: 13}}} {
			part := PartitionDefinition{UID: "p", QueueUID: "q", OwnerGroupUID: "g", PlacementEpoch: 7, State: state, Replicas: replicas}
			old, err := ServiceTargetPlacementDigest(part)
			if err != nil {
				t.Fatal(err)
			}
			if state == PartitionActive && len(replicas) == 3 && fmt.Sprintf("%x", old) != "6cce25f45813cb0fa72b6c6c68dbe2aeaa6f77c930d64afc1c2d71d712924675" {
				t.Fatal("共享placement摘要改变冻结二进制向量")
			}
			members := make([]queue.ReplicaMember, len(replicas))
			for i, r := range replicas {
				members[i] = queue.ReplicaMember{NodeUID: string(r.NodeUID), ReplicaID: r.ReplicaID}
			}
			shared, err := queue.ReplicaPlacementDigest(part.QueueUID, part.UID, part.OwnerGroupUID, part.PlacementEpoch, string(state), members)
			if err != nil || shared != old {
				t.Fatal("共享placement摘要改变既有二进制规范", err)
			}
		}
	}
}

func serviceGrantFixture() ServiceDataGrant {
	return ServiceDataGrant{Claim: ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: ServiceInstanceID{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{2}, ActionID: "claim", Position: queue.Position{Index: 10}}, ActionID: "grant", Position: queue.Position{Index: 11}, SecurityEpoch: 1, SecurityDigest: [32]byte{3}, Targets: []queue.ServiceTarget{{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{4}}}}
}

func sealedGrantForTest(t *testing.T, g ServiceDataGrant) ServiceDataGrant {
	t.Helper()
	var err error
	g.Digest, err = ServiceDataGrantDigest(g)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Validate(); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestServiceGrantDigestFrozenAndAllFieldsBound(t *testing.T) {
	g := sealedGrantForTest(t, serviceGrantFixture())
	if got := fmt.Sprintf("%X", g.Digest); got != "8CE4FA4ADD61AC4F12999CF3C6D06F22DBA0544CC445F04E6693A3FD4F1ADFD0" {
		t.Fatal("独立固定摘要漂移", got)
	}
	mutators := map[string]func(*ServiceDataGrant){
		"claim action":     func(g *ServiceDataGrant) { g.Claim.ActionID = "other" },
		"claim key":        func(g *ServiceDataGrant) { g.Claim.PublicKey[0]++ },
		"grant action":     func(g *ServiceDataGrant) { g.ActionID = "other" },
		"grant position":   func(g *ServiceDataGrant) { g.Position.Index++ },
		"security epoch":   func(g *ServiceDataGrant) { g.SecurityEpoch++ },
		"security digest":  func(g *ServiceDataGrant) { g.SecurityDigest[0]++ },
		"owner":            func(g *ServiceDataGrant) { g.Targets[0].OwnerGroupUID = "other" },
		"lifecycle":        func(g *ServiceDataGrant) { g.Targets[0].LifecycleEpoch++ },
		"placement epoch":  func(g *ServiceDataGrant) { g.Targets[0].PlacementEpoch++ },
		"placement digest": func(g *ServiceDataGrant) { g.Targets[0].PlacementDigest[0]++ },
	}
	for name, mutate := range mutators {
		t.Run(name, func(t *testing.T) {
			changed := g.Clone()
			mutate(&changed)
			if changed.Validate() == nil {
				t.Fatal("内容改变仍保留旧摘要")
			}
			if changed.Digest != g.Digest || g.Targets[0] != serviceGrantFixture().Targets[0] {
				t.Fatal("Clone共享可变目标")
			}
		})
	}
}

func TestServiceGrantCanonicalScopeAndPosition(t *testing.T) {
	for _, kind := range []string{"empty", "foreign", "duplicate", "unordered", "position", "action", "too many"} {
		t.Run(kind, func(t *testing.T) {
			g := serviceGrantFixture()
			switch kind {
			case "empty":
				g.Targets = nil
			case "foreign":
				g.Targets[0].MetaGroupUID = "foreign"
			case "duplicate":
				g.Targets = append(g.Targets, g.Targets[0])
			case "unordered":
				second := g.Targets[0]
				second.PartitionUID = "a"
				g.Targets = append(g.Targets, second)
			case "position":
				g.Position = g.Claim.Position
			case "action":
				g.ActionID = g.Claim.ActionID
			case "too many":
				g.Targets = make([]queue.ServiceTarget, 1025)
			}
			if _, err := ServiceDataGrantDigest(g); err == nil {
				t.Fatal("非法授权进入摘要/深复制")
			}
		})
	}
}

func TestServiceGrantOriginalRequestSignatureBindsEveryInput(t *testing.T) {
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	g := serviceGrantFixture()
	copy(g.Claim.PublicKey[:], private.Public().(ed25519.PublicKey))
	admin := AdminContext{ActionID: "grant", Principal: "node", Reason: "data service", RequestID: "request", Source: "runtime", ObservedWallTime: "2026-11-10"}
	input := GrantServiceDataInput{Claim: g.Claim, SecurityEpoch: g.SecurityEpoch, SecurityDigest: g.SecurityDigest, Targets: g.Targets, Nonce: [16]byte{1}}
	message, err := ServiceDataGrantSigningBytes(admin, input)
	if err != nil {
		t.Fatal(err)
	}
	input.Signature = ed25519.Sign(private, message)
	if err := VerifyServiceDataGrantRequest(admin, input); err != nil {
		t.Fatal("原始正例无效", err)
	}
	for _, field := range []string{"action", "principal", "reason", "request", "source", "wall", "nonce", "security epoch", "security digest", "target", "claim"} {
		t.Run(field, func(t *testing.T) {
			a, in := admin, input.Clone()
			switch field {
			case "action":
				a.ActionID = "other"
			case "principal":
				a.Principal = "other"
			case "reason":
				a.Reason = "other"
			case "request":
				a.RequestID = "other"
			case "source":
				a.Source = "other"
			case "wall":
				a.ObservedWallTime = "other"
			case "nonce":
				in.Nonce[0]++
			case "security epoch":
				in.SecurityEpoch++
			case "security digest":
				in.SecurityDigest[0]++
			case "target":
				in.Targets[0].PlacementEpoch++
			case "claim":
				in.Claim.ActionID = "other"
			}
			if err := validateServiceDataGrantRequestShape(a, in, true); err != nil {
				t.Fatal("篡改负例必须保持合法结构以验证签名", err)
			}
			if VerifyServiceDataGrantRequest(a, in) == nil {
				t.Fatal("原签名未绑定字段")
			}
		})
	}
	record, err := ServiceDataGrantFromRequest(admin, input, queue.Position{Index: 11})
	if err != nil || record.Validate() != nil {
		t.Fatal("验签请求组装无效", err)
	}
	record.Targets[0].PlacementEpoch++
	if input.Targets[0].PlacementEpoch != 1 {
		t.Fatal("授权记录与请求共享目标内存")
	}
	if _, err := ServiceDataGrantFromRequest(admin, input, input.Claim.Position); err == nil {
		t.Fatal("Meta提交位置不晚于claim")
	}
	tooMany := input.Clone()
	tooMany.Targets = make([]queue.ServiceTarget, 1025)
	if _, err := ServiceDataGrantSigningBytes(admin, tooMany); err == nil {
		t.Fatal("未在签名前预检目标数量")
	}
}

func TestServiceGrantLostReplyStillInRetirementClosure(t *testing.T) {
	g := sealedGrantForTest(t, serviceGrantFixture())
	ledger, err := NewServiceDataLedger(g.Claim)
	if err != nil {
		t.Fatal(err)
	}
	first, code, err := AdvanceServiceDataLedger(ledger, g.Claim, g)
	if err != nil || code != CodeApplied {
		t.Fatal(code, err)
	}
	// 丢弃第一轮返回给调用者的响应不撤销状态；后续授权缩小/换placement仍保留旧目标。
	second := g.Clone()
	second.ActionID, second.Position.Index = "grant-2", 12
	second.Targets[0].PlacementEpoch++
	second.Targets[0].PlacementDigest[0]++
	second = sealedGrantForTest(t, second)
	next, code, err := AdvanceServiceDataLedger(first, g.Claim, second)
	if err != nil || code != CodeApplied || len(next.Targets) != 2 {
		t.Fatal(next, code, err)
	}
	if !reflect.DeepEqual(first.Targets, g.Targets) {
		t.Fatal("新授权回写旧账本")
	}
	dup, code, err := AdvanceServiceDataLedger(next, g.Claim, second)
	if err != nil || code != CodeAlreadyApplied || !reflect.DeepEqual(dup, next) {
		t.Fatal(code, err)
	}
	stale, code, err := AdvanceServiceDataLedger(next, g.Claim, g)
	if err != nil || code != CodeStaleFence || !reflect.DeepEqual(stale, next) {
		t.Fatal(code, err)
	}
	otherHead := g.Claim
	otherHead.Instance.ServiceEpoch++
	otherHead.Position.Index = 13
	_, code, err = AdvanceServiceDataLedger(next, otherHead, second)
	if err != nil || code != CodeStaleFence {
		t.Fatal("旧claim在新head下继续授权", code, err)
	}
}

func grantCommandFixture(t *testing.T) (*securityReplayView, Command, ed25519.PrivateKey) {
	t.Helper()
	v := sessionDomainFixture(t)
	sessionDomainReduce(t, v, sessionDomainCommand(t, v, "grant-claim", 7, 0, 0), true)
	seedReplayRoot(t, v)
	head := v.sessions["node-c"]
	claim := claimFromSession(v.meta.MetaGroupUID, head)
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 7
	private := ed25519.NewKeyFromSeed(seed)
	register := RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{1}}
	register.ProofSignature = ed25519.Sign(private, ServiceRegistrationSigningBytes(v.meta.ClusterUID, register))
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("grant-register"), RegisterService: &register}
	b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	q := QueueDefinition{UID: "grant-q", Name: "grant-queue", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeActive, Partitions: []queue.PartitionUID{"grant-p"}}
	part := PartitionDefinition{UID: "grant-p", QueueUID: q.UID, OwnerGroupUID: "grant-owner", PlacementEpoch: 1, State: PartitionActive, Replicas: []ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 101}, {NodeUID: "node-b", ReplicaID: 102}, {NodeUID: "node-c", ReplicaID: 103}}}
	if q.Validate() != nil || part.Validate() != nil {
		t.Fatal("授权定义夹具无效")
	}
	v.queues[q.UID] = q
	v.parts[part.UID] = part
	digest, err := ServiceTargetPlacementDigest(part)
	if err != nil {
		t.Fatal(err)
	}
	request := GrantServiceDataInput{Claim: claim, SecurityEpoch: v.security.Epoch, SecurityDigest: v.security.Digest, Nonce: [16]byte{1}, Targets: []queue.ServiceTarget{{ClusterUID: string(v.meta.ClusterUID), MetaGroupUID: string(v.meta.MetaGroupUID), QueueUID: q.UID, PartitionUID: part.UID, OwnerGroupUID: part.OwnerGroupUID, LifecycleEpoch: q.LifecycleEpoch, PlacementEpoch: part.PlacementEpoch, PlacementDigest: digest}}}
	cmd = Command{Kind: CmdGrantServiceData, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("grant-command"), GrantServiceData: &request}
	signGrantCommandForTest(t, &cmd, private)
	return v, cmd, private
}

func signGrantCommandForTest(t *testing.T, cmd *Command, private ed25519.PrivateKey) {
	t.Helper()
	message, err := ServiceDataGrantSigningBytes(*cmd.Admin, *cmd.GrantServiceData)
	if err != nil {
		t.Fatal(err)
	}
	cmd.GrantServiceData.Signature = ed25519.Sign(private, message)
}

func TestServiceGrantCommandRejectsControllerOnlyAtApply(t *testing.T) {
	v, cmd, private := grantCommandFixture(t)
	b, result, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeApplied {
		t.Fatal(result, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	attrs := v.catalogAttributes[cmd.GrantServiceData.Claim.Instance.NodeUID]
	attrs.Roles = NodeRoleController
	v.catalogAttributes[attrs.NodeUID] = attrs
	if _, replay, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1)); err != nil || replay.Code != CodeAlreadyApplied || replay.AppliedPosition != result.AppliedPosition {
		t.Fatal("角色变化不能改写原授权结果", replay, err)
	}
	next := cmd.Clone()
	next.Admin.ActionID = "controller-only-new-grant"
	signGrantCommandForTest(t, &next, private)
	b, denied, err := Reduce(v, next, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || denied.Code != CodeInvalidState || b.ServiceLifecycle != nil || len(b.ActionWrites) != 1 || len(b.AuditWrites) != 1 {
		t.Fatal("Controller-only在真实apply仍可创建新DATA授权", denied, err)
	}
}

func TestServiceGrantCommandAtomicLedgerAuditAndReplay(t *testing.T) {
	v, cmd, _ := grantCommandFixture(t)
	b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if b.ServiceLifecycle == nil || b.ServiceLifecycle.Grant == nil || len(b.ServiceLifecycle.Ledgers) != 1 || b.AuditWrites[0].GrantRequest == nil || len(b.ActionWrites) != 1 {
		t.Fatal("授权/账本/原请求/动作未形成原子写集")
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	oldPosition := b.ServiceLifecycle.Grant.Position
	oldLedger := v.ledgers[cmd.GrantServiceData.Claim.Instance].Clone()
	b, r, err = Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeAlreadyApplied || r.AppliedPosition != oldPosition || b.ServiceLifecycle != nil || len(b.AuditWrites) != 0 {
		t.Fatal("原Action查询不得生成第二次授权", r, err)
	}
	if !reflect.DeepEqual(v.ledgers[cmd.GrantServiceData.Claim.Instance], oldLedger) {
		t.Fatal("查询重放修改账本")
	}
	bad := b.Clone()
	bad.ServiceLifecycle = &ServiceLifecycleMutation{Ledgers: []ServiceDataLedger{oldLedger}}
	if bad.Validate() == nil {
		t.Fatal("无授权审计夹带账本写")
	}
}

func TestServiceGrantCommandRejectsStaleSourceAndTarget(t *testing.T) {
	for _, field := range []string{"signature", "security", "placement", "head", "missing-ledger", "broken-ledger"} {
		t.Run(field, func(t *testing.T) {
			v, cmd, private := grantCommandFixture(t)
			want := CodeStaleFence
			invalid := false
			switch field {
			case "signature":
				cmd.GrantServiceData.Signature[0]++
				want = CodeInvalidState
			case "security":
				cmd.GrantServiceData.SecurityEpoch++
				signGrantCommandForTest(t, &cmd, private)
			case "placement":
				cmd.GrantServiceData.Targets[0].PlacementEpoch++
				signGrantCommandForTest(t, &cmd, private)
			case "head":
				head := v.sessions["node-c"]
				head.ClaimActionID = "other"
				v.sessions["node-c"] = head
			case "missing-ledger":
				delete(v.ledgers, cmd.GrantServiceData.Claim.Instance)
				invalid = true
			case "broken-ledger":
				l := v.ledgers[cmd.GrantServiceData.Claim.Instance]
				l.Digest[0]++
				v.ledgers[cmd.GrantServiceData.Claim.Instance] = l
				invalid = true
			}
			b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
			if invalid {
				if !errors.Is(err, ErrInvalidView) {
					t.Fatal("损坏/缺失账本不得伪装正常空根", r, err)
				}
				return
			}
			if err != nil || r.Code != want || b.ServiceLifecycle != nil || len(b.ActionWrites) != 1 || b.AuditWrites[0].GrantRequest == nil {
				t.Fatal("新授权拒绝缺原始审计或仍写账本", r, err)
			}
		})
	}
}

func TestServiceGrantCommandFreezeBeforeLateAndHistoricalReplay(t *testing.T) {
	v, cmd, private := grantCommandFixture(t)
	b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	// 定义变化后第二次授权仍保留第一次曾授权的placement。
	part := v.parts["grant-p"]
	part.PlacementEpoch++
	v.parts[part.UID] = part
	next := cmd.Clone()
	next.Admin.ActionID = "grant-next"
	next.GrantServiceData.Targets[0].PlacementEpoch = part.PlacementEpoch
	next.GrantServiceData.Targets[0].PlacementDigest, _ = ServiceTargetPlacementDigest(part)
	signGrantCommandForTest(t, &next, private)
	b, r, err = Reduce(v, next, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	takeover := sessionDomainCommand(t, v, "grant-successor", 8, 1, 7)
	b, r, err = Reduce(v, takeover, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if b.ServiceLifecycle == nil || len(b.ServiceLifecycle.Ledgers) != 2 || b.ServiceLifecycle.Retirement == nil || len(b.ServiceLifecycle.Retirement.Targets) != 2 || b.ServiceLifecycle.Ledgers[0].FrozenBy.Instance.ServiceEpoch != 2 || b.ServiceLifecycle.Ledgers[1].Latest != (ServiceGrantHead{}) {
		t.Fatal("接管未原子冻结完整旧闭包和新空根")
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	late := cmd.Clone()
	late.Admin.ActionID = "grant-late"
	signGrantCommandForTest(t, &late, private)
	b, r, err = Reduce(v, late, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeStaleFence || b.ServiceLifecycle != nil {
		t.Fatal(r, err)
	}
	b, r, err = Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeAlreadyApplied || b.ServiceLifecycle != nil {
		t.Fatal("历史原动作应先于当前claim检查", r, err)
	}
}

func signedServiceTargetFixture(t *testing.T) (ServiceTargetControl, ServiceTargetObservation) {
	t.Helper()
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	grant := sealedGrantForTest(t, serviceGrantFixture())
	coordinator := grant.Claim
	coordinator.Instance.NodeUID, coordinator.ActionID = "coordinator", "coord-claim"
	copy(coordinator.PublicKey[:], private.Public().(ed25519.PublicKey))
	control := ServiceTargetControl{Kind: ServiceTargetObserve, Coordinator: coordinator, Grant: grant, Target: grant.Targets[0], Owner: "owner", OwnerReplicaID: 2, BootstrapDigest: [32]byte{9}, Nonce: [16]byte{8}}
	message, err := ServiceTargetControlSigningBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.Signature = ed25519.Sign(private, message)
	reporter := coordinator
	reporter.Instance.NodeUID, reporter.ActionID, reporter.Position.Index = "owner", "owner-claim", 100
	fence := queue.ServiceFenceRecord{Token: queue.ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "n", Epoch: 1, BootID: grant.Claim.Instance.BootID, PublicKey: grant.Claim.PublicKey}, ClaimActionID: string(grant.Claim.ActionID), ClaimPosition: grant.Claim.Position, InstalledPosition: queue.Position{Index: 2}}
	capability := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: fence.Token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: control.Target}, InstalledPosition: queue.Position{Index: 3}}
	configuration, err := ServiceTargetConfigurationDigest([]uint64{2})
	if err != nil {
		t.Fatal(err)
	}
	o := ServiceTargetObservation{Subject: grant.Claim, GrantActionID: grant.ActionID, GrantPosition: grant.Position, GrantDigest: grant.Digest, Target: control.Target, Reporter: reporter, Nonce: control.Nonce, ReplicaID: 2, RunID: [16]byte{1}, RequestID: [16]byte{2}, Term: 3, LeaderSession: 4, RuntimeEpoch: 5, ReadIndex: 3, AppliedIndex: 4, CommitIndex: 5, ConfigurationDigest: configuration, Fence: fence, Capability: capability}
	copy(o.RequestDigest[:], message)
	message, err = ServiceTargetObservationSigningBytes(o)
	if err != nil {
		t.Fatal(err)
	}
	o.Signature = ed25519.Sign(private, message)
	return control, o
}

// targetSignedLeafPaths自动覆盖固定领域结构的每个字段，防止新增字段漏签却仍通过旧枚举。
func targetSignedLeafPaths(v reflect.Value, path []int) [][]int {
	var paths [][]int
	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			next := append(append([]int(nil), path...), i)
			paths = append(paths, targetSignedLeafPaths(v.Field(i), next)...)
		}
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Struct {
			if v.Len() != 0 {
				paths = append(paths, targetSignedLeafPaths(v.Index(0), append(append([]int(nil), path...), -1))...)
			}
		} else {
			paths = append(paths, path)
		}
	default:
		paths = append(paths, path)
	}
	return paths
}

func changeTargetSignedLeaf(v reflect.Value, path []int) {
	for _, index := range path {
		if index == -1 {
			v = v.Index(0)
		} else {
			v = v.Field(index)
		}
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(v.String() + "x")
	case reflect.Uint64, reflect.Uint32, reflect.Uint8:
		v.SetUint(v.Uint() + 1)
	case reflect.Array, reflect.Slice:
		v.Index(0).SetUint(v.Index(0).Uint() + 1)
	default:
		panic("未覆盖的签名字段类型")
	}
}

func TestServiceTargetSignaturesBindEveryField(t *testing.T) {
	control, observation := signedServiceTargetFixture(t)
	if VerifyServiceTargetControl(control) != nil || VerifyServiceTargetObservation(observation) != nil {
		t.Fatal("完整签名正例无效")
	}
	for _, path := range targetSignedLeafPaths(reflect.ValueOf(control), nil) {
		t.Run(fmt.Sprint("control", path), func(t *testing.T) {
			changed := control.Clone()
			changeTargetSignedLeaf(reflect.ValueOf(&changed).Elem(), path)
			if VerifyServiceTargetControl(changed) == nil {
				t.Fatal("控制请求字段改变仍通过原签名")
			}
		})
	}
	for _, path := range targetSignedLeafPaths(reflect.ValueOf(observation), nil) {
		t.Run(fmt.Sprint("observation", path), func(t *testing.T) {
			changed := observation.Clone()
			changeTargetSignedLeaf(reflect.ValueOf(&changed).Elem(), path)
			if VerifyServiceTargetObservation(changed) == nil {
				t.Fatal("观察字段改变仍通过原签名")
			}
		})
	}
	// 两类消息使用相同测试私钥，仍必须由域分离拒绝相互替代。
	observation.Signature = append([]byte(nil), control.Signature...)
	if VerifyServiceTargetObservation(observation) == nil {
		t.Fatal("控制签名被当成观察签名")
	}
	control.Grant.Targets = make([]queue.ServiceTarget, 1025)
	if _, err := ServiceTargetControlSigningBytes(control); err == nil {
		t.Fatal("超预算目标进入签名")
	}
}

func TestServiceTargetConfigurationCanonicalAndBounded(t *testing.T) {
	for _, voters := range [][]uint64{nil, {0}, {2, 1}, {1, 1}, make([]uint64, 1025)} {
		if _, err := ServiceTargetConfigurationDigest(voters); err == nil {
			t.Fatal("非法配置被观察摘要接受", len(voters))
		}
	}
	first, err := ServiceTargetConfigurationDigest([]uint64{1, 2, 3})
	second, other := ServiceTargetConfigurationDigest([]uint64{1, 2, 4})
	if err != nil || other != nil || first == second {
		t.Fatal("配置变化未改变摘要", err, other)
	}
}

func TestServiceTargetObservationBarrierMustCoverInstalledHead(t *testing.T) {
	_, o := signedServiceTargetFixture(t)
	o.Signature = nil
	o.ReadIndex = o.Capability.InstalledPosition.Index - 1
	if _, err := ServiceTargetObservationSigningBytes(o); err == nil {
		t.Fatal("quorum读取早于持久授权仍允许签发观察")
	}
}
