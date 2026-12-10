package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"github.com/dong123444/RivetMQ/internal/queue"
	"reflect"
	"testing"
)

// 固定记录请求只包含有界来源和单target事实，完整grant从不可变历史恢复。
func TestServiceTargetRecordAcceptsCompleteSignedSource(t *testing.T) {
	control, observed := signedServiceTargetFixture(t)
	input := struct {
		Coordinator      ServiceClaim
		ControlSignature []byte
		Observation      ServiceTargetObservation
	}{control.Coordinator, control.Signature, observed}
	raw, err := json.Marshal(map[string]any{
		"Kind": "RECORD_SERVICE_TARGET", "ClusterUID": "cluster", "MetaGroupUID": "meta",
		"Admin":               AdminContext{ActionID: "record-target", Principal: "node", Reason: "持久化真实目标观察"},
		"RecordServiceTarget": input,
	})
	if err != nil {
		t.Fatal(err)
	}
	var command Command
	if err := json.Unmarshal(raw, &command); err != nil {
		t.Fatal(err)
	}
	if err := command.Validate(); err != nil {
		t.Fatal("完整签名的固定目标观察记录缺入口", err)
	}
}

func targetCommandFixture(t *testing.T) (*securityReplayView, Command) {
	t.Helper()
	v, grantCmd, private := grantCommandFixture(t)
	v.meta.BootstrapDigest = [32]byte{9}
	v.voterNodes = []NodeUID{"node-c"}
	b, r, err := Reduce(v, grantCmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	grant := *b.ServiceLifecycle.Grant
	attrs := v.catalogAttributes[grant.Claim.Instance.NodeUID]
	attrs.Roles = NodeRoleController | NodeRoleData
	v.catalogAttributes[attrs.NodeUID] = attrs
	c := ServiceTargetControl{Kind: ServiceTargetObserve, Coordinator: grant.Claim, Grant: grant, Target: grant.Targets[0], Owner: grant.Claim.Instance.NodeUID, OwnerReplicaID: 103, BootstrapDigest: v.meta.BootstrapDigest, Nonce: [16]byte{4}}
	// 真实Genesis夹具已绑定引导摘要，签名不得在记录时替换。
	message, err := ServiceTargetControlSigningBytes(c)
	if err != nil {
		t.Fatal(err)
	}
	c.Signature = ed25519.Sign(private, message)
	token := queue.ServiceToken{ClusterUID: string(grant.Claim.ClusterUID), MetaGroupUID: string(grant.Claim.MetaGroupUID), NodeUID: string(grant.Claim.Instance.NodeUID), Epoch: grant.Claim.Instance.ServiceEpoch, BootID: grant.Claim.Instance.BootID, PublicKey: grant.Claim.PublicKey}
	fence := queue.ServiceFenceRecord{Token: token, ClaimActionID: string(grant.Claim.ActionID), ClaimPosition: grant.Claim.Position, InstalledPosition: queue.Position{Index: 2}}
	cap := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: c.Target}, InstalledPosition: queue.Position{Index: 3}}
	config, _ := ServiceTargetConfigurationDigest([]uint64{101, 102, 103})
	o := ServiceTargetObservation{Subject: grant.Claim, GrantActionID: grant.ActionID, GrantPosition: grant.Position, GrantDigest: grant.Digest, Target: c.Target, Reporter: grant.Claim, Nonce: c.Nonce, ReplicaID: 103, RunID: [16]byte{5}, RequestID: [16]byte{6}, Term: 1, LeaderSession: 2, RuntimeEpoch: 3, ReadIndex: 3, AppliedIndex: 4, CommitIndex: 5, ConfigurationDigest: config, Fence: fence, Capability: cap}
	copy(o.RequestDigest[:], message)
	message, err = ServiceTargetObservationSigningBytes(o)
	if err != nil {
		t.Fatal(err)
	}
	o.Signature = ed25519.Sign(private, message)
	in := RecordServiceTargetInput{Coordinator: c.Coordinator, ControlSignature: c.Signature, Observation: o}
	return v, Command{Kind: CmdRecordServiceTarget, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("record-target"), RecordServiceTarget: &in}
}

func TestServiceTargetRecordAtomicEligibilityAndHistoricalReplay(t *testing.T) {
	v, cmd := targetCommandFixture(t)
	in := cmd.RecordServiceTarget
	grant := v.grants[in.Observation.GrantActionID]
	before := v.ledgers[in.Observation.Subject.Instance].Clone()
	if ServiceDataTargetsObserved(before, grant) {
		t.Fatal("未观察已有DATA资格")
	}
	b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if !ServiceDataTargetsObserved(b.ServiceLifecycle.Ledgers[0], grant) || b.ServiceLifecycle.Ledgers[0].ObservedPositions[0] != r.AppliedPosition {
		t.Fatal("完整目标未形成证据")
	}
	if !reflect.DeepEqual(before, v.ledgers[before.Claim.Instance]) {
		t.Fatal("归约器修改输入")
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	attrs := v.catalogAttributes[in.Coordinator.Instance.NodeUID]
	attrs.Roles = NodeRoleController
	v.catalogAttributes[attrs.NodeUID] = attrs
	replay, rr, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || rr.Code != CodeAlreadyApplied || rr.AppliedPosition != r.AppliedPosition || replay.ServiceLifecycle != nil || len(replay.AuditWrites) != 0 {
		t.Fatal("旧结果未优先精确重放", rr, err)
	}
	next := cmd.Clone()
	next.Admin.ActionID = "new-record-after-role-change"
	b, rr, err = Reduce(v, next, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || rr.Code != CodeInvalidState || b.ServiceLifecycle != nil {
		t.Fatal("当前角色变化仍接收新观察", rr, err)
	}
}

func TestServiceTargetRecordRejectsAlteredSources(t *testing.T) {
	for _, field := range []string{"control-signature", "observation-signature", "bootstrap", "claim", "placement", "security", "missing-grant"} {
		t.Run(field, func(t *testing.T) {
			v, cmd := targetCommandFixture(t)
			want := CodeStaleFence
			switch field {
			case "control-signature":
				cmd.RecordServiceTarget.ControlSignature[0]++
				want = CodeInvalidState
			case "observation-signature":
				cmd.RecordServiceTarget.Observation.Signature[0]++
				want = CodeInvalidState
			case "bootstrap":
				v.meta.BootstrapDigest[0]++
				want = CodeInvalidState
			case "claim":
				head := v.sessions[cmd.RecordServiceTarget.Coordinator.Instance.NodeUID]
				head.ClaimActionID = "new-claim"
				v.sessions[head.Instance.NodeUID] = head
			case "placement":
				p := v.parts[cmd.RecordServiceTarget.Observation.Target.PartitionUID]
				p.PlacementEpoch++
				v.parts[p.UID] = p
			case "security":
				v.security.Epoch++
			case "missing-grant":
				delete(v.grants, cmd.RecordServiceTarget.Observation.GrantActionID)
				want = CodeNotFound
			}
			b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
			if err != nil || r.Code != want || b.ServiceLifecycle != nil || len(b.ActionWrites) != 1 || len(b.AuditWrites) != 1 {
				t.Fatal(field, r, err)
			}
		})
	}
}

func TestServiceTargetRecordWitnessResetAndDuplicate(t *testing.T) {
	v, cmd := targetCommandFixture(t)
	o := cmd.RecordServiceTarget.Observation
	l := v.ledgers[o.Subject.Instance]
	grant := v.grants[o.GrantActionID]
	next, code, err := ObserveServiceDataLedger(l, *cmd.RecordServiceTarget, queue.Position{Index: v.meta.AppliedPosition.Index + 1})
	if err != nil || code != CodeApplied {
		t.Fatal(code, err)
	}
	duplicate, code, err := ObserveServiceDataLedger(next, *cmd.RecordServiceTarget, queue.Position{Index: v.meta.AppliedPosition.Index + 2})
	if err != nil || code != CodeAlreadyApplied || !reflect.DeepEqual(next, duplicate) {
		t.Fatal(code, err)
	}
	grant.ActionID = "next-grant"
	grant.Position.Index = v.meta.AppliedPosition.Index + 3
	grant = sealedGrantForTest(t, grant)
	reset, code, err := AdvanceServiceDataLedger(next, l.Claim, grant)
	if err != nil || code != CodeApplied || len(reset.Targets) != len(next.Targets) || ServiceDataTargetsObserved(reset, grant) {
		t.Fatal("新grant继承旧证据", code, err)
	}
}

func TestDataInstallRequiresAllWitnessesAndMetaReadFloor(t *testing.T) {
	v, target := targetCommandFixture(t)
	claim := target.RecordServiceTarget.Observation.Subject
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 7
	private := ed25519.NewKeyFromSeed(seed)
	install := func(action ActionID, read uint64) Command {
		receipt := ServiceInstallReceipt{Claim: claim, Use: AuthorityData, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: v.security.Epoch, SecurityDigest: v.security.Digest, ReadIndex: read, AppliedIndex: read, CommitIndex: read, Nonce: [16]byte{91}}
		receipt.Signature = ed25519.Sign(private, ServiceInstallSigningBytes(receipt))
		return Command{Kind: CmdRecordServiceInstall, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin(string(action)), RecordServiceInstall: &RecordServiceInstallInput{Receipt: receipt}}
	}
	originalRead := v.meta.AppliedPosition.Index
	b, r, err := Reduce(v, install("before-witness", originalRead), metaTestContext(v.metaTestView, originalRead+1))
	if err != nil || r.Code != CodeStaleFence || len(b.ServiceWrites) != 0 {
		t.Fatal("grant存在却尚无证据仍能确认DATA", r, err)
	}
	b, r, err = Reduce(v, target, metaTestContext(v.metaTestView, originalRead+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err := v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	b, r, err = Reduce(v, install("old-proof", originalRead), metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeStaleFence || len(b.ServiceWrites) != 0 {
		t.Fatal("读取未覆盖目标证据仍能确认DATA", r, err)
	}
	b, r, err = Reduce(v, install("fresh-proof", v.meta.AppliedPosition.Index), metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied || len(b.ServiceWrites) != 1 || b.ServiceWrites[0].DataInstall == nil || b.ServiceWrites[0].ManagementInstall != nil {
		t.Fatal("完整证据未独立确认DATA安装", r, err)
	}
}

func TestServiceTargetProbeHasSeparateSignedKind(t *testing.T) {
	control, _ := signedServiceTargetFixture(t)
	control.Kind = "PROBE_TARGET"
	control.Signature = nil
	if _, err := ServiceTargetControlSigningBytes(control); err != nil {
		t.Fatal("缺少独立只读目标探测种类", err)
	}
}

func TestServiceTargetProbeSignatureBindsEveryField(t *testing.T) {
	control, observed := signedServiceTargetFixture(t)
	probe := ServiceTargetProbe{Reporter: observed.Reporter, RequestDigest: observed.RequestDigest, ReplicaID: 2, RunID: [16]byte{1}, RuntimeEpoch: 3, Term: 4, Leader: true, ConfigurationDigest: observed.ConfigurationDigest}
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	message, err := ServiceTargetProbeSigningBytes(probe)
	if err != nil {
		t.Fatal(err)
	}
	probe.Signature = ed25519.Sign(private, message)
	if VerifyServiceTargetProbe(probe) != nil {
		t.Fatal("完整探测签名无效")
	}
	for _, path := range targetSignedLeafPaths(reflect.ValueOf(probe), nil) {
		changed := probe.Clone()
		leaf := reflect.ValueOf(&changed).Elem()
		for _, index := range path {
			leaf = leaf.Field(index)
		}
		if leaf.Kind() == reflect.Bool {
			leaf.SetBool(!leaf.Bool())
		} else {
			changeTargetSignedLeaf(reflect.ValueOf(&changed).Elem(), path)
		}
		if VerifyServiceTargetProbe(changed) == nil {
			t.Fatal("探测字段改变仍通过原签名", path)
		}
	}
	probe.Signature = control.Signature
	if VerifyServiceTargetProbe(probe) == nil {
		t.Fatal("控制请求签名冒充报告签名")
	}
}
