package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceControlReconstructionRetainsIndependentExecutionOrigin(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	metaTestActivateServiceNode(v.metaTestView, "node-a")
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{41}}, ProofNonce: [16]byte{42}}
	signRegistration(key, v, &in)
	c := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("control-origin-roundtrip"), RegisterService: &in, ExecutionOrigin: &ExecutionOrigin{Class: ExecutionServiceControl, SystemOperation: string(CmdRegisterService)}}
	batch, r, err := Reduce(v, c, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	audit := batch.AuditWrites[0]
	rebuilt, err := audit.ServiceControlCommand(c.ClusterUID, c.MetaGroupUID)
	if err != nil || !reflect.DeepEqual(rebuilt.ExecutionOrigin, c.ExecutionOrigin) {
		t.Fatal("原服务控制命令丢失执行来源", err)
	}
	rebuilt.ExecutionOrigin.SystemOperation = "changed"
	if audit.ExecutionOrigin.SystemOperation != string(CmdRegisterService) || c.ExecutionOrigin.SystemOperation != string(CmdRegisterService) {
		t.Fatal("重建命令回写原审计或调用者来源")
	}
}

func TestServiceClaimOriginStopUsesOriginalGrantRootAfterTakeover(t *testing.T) {
	for _, field := range []string{"original", "claim-action", "claim-position", "missing-root"} {
		t.Run(field, func(t *testing.T) {
			v, grant, key := grantCommandFixture(t)
			completeOriginTopology(t, v)
			claim := grant.GrantServiceData.Claim
			sessionDomainReduce(t, v, sessionDomainCommand(t, v, "origin-successor", 8, 1, 7), true)
			r := ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: v.meta.AppliedPosition.Index, Nonce: [16]byte{29}}
			switch field {
			case "claim-action":
				r.Claim.ActionID = "never-issued"
			case "claim-position":
				r.Claim.Position.Index--
			case "missing-root":
				delete(v.ledgers, claim.Instance)
			}
			r.Signature = ed25519.Sign(key, ServiceStopSigningBytes(r))
			cmd := Command{Kind: CmdRecordServiceStop, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: replayTestAdmin("origin-stop"), RecordServiceStop: &RecordServiceStopInput{Receipt: r}}
			b, result, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
			if field == "missing-root" {
				if !errors.Is(err, ErrInvalidView) {
					t.Fatal("缺失历史根不能当作合法来源", result, err)
				}
				return
			}
			want := CodeStaleFence
			if field == "original" {
				want = CodeApplied
			}
			if err != nil || result.Code != want {
				t.Fatal("停服来源判断错误", field, result, err)
			}
			if field != "original" && (len(b.ServiceWrites) != 0 || len(b.AuditWrites) != 1) {
				t.Fatal("伪claim拒绝应留审计且不写停服")
			}
		})
	}
}

func TestServiceClaimOriginPolicyObservationRejectsRetiredButReplaysOriginal(t *testing.T) {
	v, grant, key := grantCommandFixture(t)
	completeOriginTopology(t, v)
	claim := grant.GrantServiceData.Claim
	obs := PolicyObservation{Claim: claim, Use: AuthorityData, ClusterUID: claim.ClusterUID, QueueUID: "grant-q", PartitionUID: "grant-p", OwnerGroupUID: "grant-owner", NodeUID: claim.Instance.NodeUID, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey, ReplicaID: 103, RunID: [16]byte{31}, Term: 1, LeaderSession: 1, MetaReadIndex: v.meta.AppliedPosition.Index, DefinitionRevision: 1, PolicyDigest: [32]byte{32}}
	obs.Signature = ed25519.Sign(key, PolicyObservationSigningBytes(obs))
	v.rollouts["origin-rollout"] = PolicyRolloutRecord{ActionID: "origin-rollout", Revision: 1, QueueUID: obs.QueueUID, DefinitionRevision: 1, PolicyDigest: obs.PolicyDigest, CommitPosition: queue.Position{Index: v.meta.AppliedPosition.Index}, Targets: []PolicyTarget{{PartitionUID: obs.PartitionUID, OwnerGroupUID: obs.OwnerGroupUID}}}
	cmd := Command{Kind: CmdRecordPolicyObservation, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: replayTestAdmin("origin-observe"), RecordPolicyObservation: &RecordPolicyObservationInput{ActionID: "origin-rollout", Observation: obs}}
	b, r, err := Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeApplied {
		t.Fatal(r, err)
	}
	if err = v.applySecurity(b); err != nil {
		t.Fatal(err)
	}
	sessionDomainReduce(t, v, sessionDomainCommand(t, v, "origin-policy-successor", 8, 1, 7), true)
	late := cmd.Clone()
	late.Admin.ActionID = "origin-observe-late"
	b, r, err = Reduce(v, late, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeStaleFence || len(b.PolicyRolloutWrites) != 0 {
		t.Fatal("退休实例新观察未围栏", r, err)
	}
	_, r, err = Reduce(v, cmd, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || r.Code != CodeAlreadyApplied {
		t.Fatal("退休不能改写原Action事实", r, err)
	}
}

func TestServiceControlAppliedAuditMustVerifyOriginalRegistrationProof(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	metaTestActivateServiceNode(v.metaTestView, "node-a")
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	input := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{11}}, ProofNonce: [16]byte{12}}
	signRegistration(key, v, &input)
	command := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("control-signed-audit"), RegisterService: &input}
	batch, result, err := Reduce(v, command, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeApplied {
		t.Fatal(result, err)
	}
	forged := command.Clone()
	forged.RegisterService.ProofSignature[0] ^= 1
	audit := batch.AuditWrites[0].Clone()
	audit.ServiceRequest = ServiceControlRequestFromCommand(forged)
	audit.Fingerprint, err = AdminFingerprint(forged)
	if err != nil {
		t.Fatal(err)
	}
	if audit.Validate() == nil {
		t.Fatal("完整请求与指纹自洽仍不能伪造成功的坏持钥签名")
	}
	wrongPosition := batch.AuditWrites[0].Clone()
	wrongPosition.AfterService.RegisteredPosition.Index--
	if wrongPosition.Validate() == nil {
		t.Fatal("成功登记的原请求不能绑定到其他登记位置")
	}
}

func TestServiceControlObservationAuditBindsExactSignedObservation(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var public [32]byte
	copy(public[:], key.Public().(ed25519.PublicKey))
	id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{13}}
	claim := metaTestServiceClaim("cluster", "meta", id, public, "original-claim", 2)
	observation := PolicyObservation{Claim: claim, Use: AuthorityData, ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", NodeUID: id.NodeUID, BootID: id.BootID, PublicKey: public, ReplicaID: 1, RunID: [16]byte{14}, Term: 1, LeaderSession: 1, MetaReadIndex: 7, DefinitionRevision: 2, PolicyDigest: [32]byte{15}}
	observation.Signature = ed25519.Sign(key, PolicyObservationSigningBytes(observation))
	command := Command{Kind: CmdRecordPolicyObservation, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: replayTestAdmin("control-observe-original"), RecordPolicyObservation: &RecordPolicyObservationInput{ActionID: "rollout-original", Observation: observation}}
	fingerprint, err := AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	audit := AuditRecord{Sequence: 1, Position: queue.Position{Index: 10}, Context: *command.Admin, Kind: command.Kind, Fingerprint: fingerprint, ServiceRequest: ServiceControlRequestFromCommand(command), AfterPolicyRollout: &PolicyRolloutRecord{ActionID: "rollout-original", Revision: 2, QueueUID: "q", DefinitionRevision: 2, PolicyDigest: observation.PolicyDigest, CommitPosition: queue.Position{Index: 6}, Targets: []PolicyTarget{{PartitionUID: "p", OwnerGroupUID: "o", Observation: &observation}}}, Result: Result{Code: CodeApplied, ActionID: command.Admin.ActionID, AuditSequence: 1, AppliedPosition: queue.Position{Index: 10}, QueueUID: "q", Revision: 2}}
	if err := audit.Validate(); err != nil {
		t.Fatal("原始合法签名观察审计应通过", err)
	}
	forged := command.Clone()
	forged.RecordPolicyObservation.Observation.RunID[0]++
	forged.RecordPolicyObservation.Observation.Signature = ed25519.Sign(key, PolicyObservationSigningBytes(forged.RecordPolicyObservation.Observation))
	changed := audit.Clone()
	changed.ServiceRequest = ServiceControlRequestFromCommand(forged)
	changed.Fingerprint, err = AdminFingerprint(forged)
	if err != nil {
		t.Fatal(err)
	}
	if changed.Validate() == nil {
		t.Fatal("另一份有效签名观察不能借原rollout完成证据")
	}
	copyAudit := audit.Clone()
	copyAudit.ServiceRequest.PolicyObservation.Observation.Signature[0] ^= 1
	if reflect.DeepEqual(copyAudit.ServiceRequest, audit.ServiceRequest) || audit.ServiceRequest.PolicyObservation.Observation.Signature[0] != observation.Signature[0] {
		t.Fatal("策略原请求签名发生别名")
	}
	for name, request := range map[string]*ServiceControlRequest{
		"mixed":      {ClusterUID: "cluster", MetaGroupUID: "meta", Registration: &RegisterServiceInput{}, PolicyObservation: command.RecordPolicyObservation},
		"wrong-kind": {ClusterUID: "cluster", MetaGroupUID: "meta", Registration: &RegisterServiceInput{}},
	} {
		t.Run(name, func(t *testing.T) {
			bad := audit.Clone()
			bad.ServiceRequest = request
			if _, err := bad.ServiceControlCommand("cluster", "meta"); err == nil {
				t.Fatal("重建API接受混合或错kind请求")
			}
		})
	}
}

func TestRegisterServiceAuditPreservesRequestAndFingerprint(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	metaTestActivateServiceNode(v.metaTestView, "node-a")
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{2}}
	signRegistration(priv, v, &in)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("origin-register"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	if err != nil || r.Code != CodeApplied {
		t.Fatalf("注册服务应成功: result=%+v err=%v", r, err)
	}
	if len(b.AuditWrites) != 1 || b.AuditWrites[0].ServiceRequest == nil || b.AuditWrites[0].ServiceRequest.Registration == nil {
		t.Fatal("成功注册审计必须保存完整原请求")
	}
	request := b.AuditWrites[0].ServiceRequest.Registration
	if request.ProofNonce != in.ProofNonce || string(request.ProofSignature) != string(in.ProofSignature) {
		t.Fatal("注册审计未保留原 nonce 和签名")
	}
	rebuilt, err := b.AuditWrites[0].ServiceControlCommand(cmd.ClusterUID, cmd.MetaGroupUID)
	if err != nil {
		t.Fatalf("应可重建服务控制命令: %v", err)
	}
	want, err := AdminFingerprint(cmd)
	if err != nil {
		t.Fatal(err)
	}
	got, err := AdminFingerprint(rebuilt)
	if err != nil || got != want {
		t.Fatalf("重建命令指纹不匹配: got=%x want=%x err=%v", got, want, err)
	}
}

func TestRejectedBadServiceSignatureAuditPreservesRequest(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	pub, _, _ := ed25519.GenerateKey(nil)
	var key [32]byte
	copy(key[:], pub)
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{3}}, PublicKey: key, ProofNonce: [16]byte{4}, ProofSignature: make([]byte, ed25519.SignatureSize)}
	in.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, in.Instance, key, "origin-bad-signature", v.meta.AppliedPosition.Index)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("origin-invalid-signature"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, r, err)
	if len(b.AuditWrites) != 1 || b.AuditWrites[0].ServiceRequest == nil || b.AuditWrites[0].ServiceRequest.Registration == nil {
		t.Fatal("坏签名拒绝审计仍必须保存完整原请求")
	}
}

func TestServiceControlAuditRejectsRequestTamperingAndCloneAliases(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{7}}, ProofNonce: [16]byte{8}}
	signRegistration(priv, v, &in)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("origin-tamper"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, _, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatal(err)
	}
	base := b.AuditWrites[0]
	for name, mutate := range map[string]func(*AuditRecord){
		"nonce":       func(a *AuditRecord) { a.ServiceRequest.Registration.ProofNonce[0]++ },
		"signature":   func(a *AuditRecord) { a.ServiceRequest.Registration.ProofSignature[0]++ },
		"claim":       func(a *AuditRecord) { a.ServiceRequest.Registration.Claim.ActionID = "changed-claim" },
		"target":      func(a *AuditRecord) { a.ServiceRequest.Registration.Instance.NodeUID = "node-other" },
		"fingerprint": func(a *AuditRecord) { a.Fingerprint[0]++ },
	} {
		t.Run(name, func(t *testing.T) {
			changed := base.Clone()
			mutate(&changed)
			if validateAuditResult(changed) == nil {
				t.Fatal("篡改后的服务原请求应被拒绝")
			}
		})
	}
	copyAudit := base.Clone()
	copyAudit.ServiceRequest.Registration.ProofSignature[0]++
	if base.ServiceRequest.Registration.ProofSignature[0] == copyAudit.ServiceRequest.Registration.ProofSignature[0] {
		t.Fatal("Audit.Clone 必须复制签名字节")
	}
}

func TestNonServiceControlAuditRejectsServiceRequest(t *testing.T) {
	a := AuditRecord{Kind: CmdCreateQueue, ServiceRequest: &ServiceControlRequest{Registration: &RegisterServiceInput{}}}
	if validateServiceControlAudit(a) == nil {
		t.Fatal("非服务控制审计不得携带服务原请求")
	}
}

func TestForeignClaimRejectedServiceAuditPreservesCommandScope(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{9}}, ProofNonce: [16]byte{10}}
	signRegistration(priv, v, &in)
	in.Claim.MetaGroupUID = "foreign-meta"
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("origin-foreign-claim"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	b, r, err := Reduce(v, cmd, ctx)
	assertAuditedBusinessReject(t, b, r, err)
	if len(b.AuditWrites) != 1 || b.AuditWrites[0].ServiceRequest == nil {
		t.Fatal("外部 Claim 的业务拒绝应保留原请求")
	}
	if b.AuditWrites[0].ServiceRequest.MetaGroupUID != v.meta.MetaGroupUID {
		t.Fatal("原命令 scope 必须来自命令 envelope")
	}
	if err := validateAuditResult(b.AuditWrites[0]); err != nil {
		t.Fatalf("外部 Claim 拒绝审计应可验证: %v", err)
	}
}

func completeOriginTopology(t *testing.T, v *securityReplayView) {
	t.Helper()
	for _, q := range v.queues {
		v.names[q.Name] = q.UID
		v.used[UsedID{Kind: IDQueue, Value: string(q.UID)}] = struct{}{}
	}
	for _, p := range v.parts {
		v.used[UsedID{Kind: IDPartition, Value: string(p.UID)}] = struct{}{}
		v.used[UsedID{Kind: IDOwnerGroup, Value: string(p.OwnerGroupUID)}] = struct{}{}
		for _, r := range p.Replicas {
			v.used[UsedID{Kind: IDReplica, Value: strconv.FormatUint(r.ReplicaID, 10)}] = struct{}{}
		}
	}
	if err := v.rebuildReverseIndexes(); err != nil {
		t.Fatal(err)
	}
}

func TestRetiredPublicOriginRejectedAtMetaApply(t *testing.T) {
	view, grant, _ := grantCommandFixture(t)
	completeOriginTopology(t, view)
	old := grant.GrantServiceData.Claim
	sessionDomainReduce(t, view, sessionDomainCommand(t, view, "public-origin-successor", 8, 1, 7), true)
	command := Command{Kind: CmdCreateCredential, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: replayTestAdmin("late-public-credential"), CreateCredential: &CreateCredentialInput{Credential: CredentialRecord{ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SecretHash: [32]byte{3}, Principal: "late", Roles: []RoleID{"root"}, Status: CredentialActive, Revision: 1, SecurityEpoch: view.security.Epoch + 1}}}
	raw, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]json.RawMessage
	if err = json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	source, err := json.Marshal(struct {
		Class           uint8
		Claim           *ServiceClaim
		SystemOperation string
	}{1, &old, ""})
	if err != nil {
		t.Fatal(err)
	}
	object["ExecutionOrigin"] = source
	raw, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &command); err != nil {
		t.Fatal(err)
	}
	batch, result, err := Reduce(view, command, metaTestContext(view.metaTestView, view.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeStaleFence || len(batch.CredentialWrites) != 0 || len(batch.AuditWrites) != 1 || batch.MetaWrite == nil {
		t.Fatal("已退休公开来源仍执行新凭据动作或未正常审计", result, err)
	}
}

func TestExecutionOriginDoesNotChangeBusinessFingerprintOrAliasClone(t *testing.T) {
	v, grant, _ := grantCommandFixture(t)
	completeOriginTopology(t, v)
	command := Command{Kind: CmdCreateCredential, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("origin-fingerprint"), CreateCredential: &CreateCredentialInput{Credential: CredentialRecord{ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SecretHash: [32]byte{3}, Principal: "new", Roles: []RoleID{"root"}, Status: CredentialActive, Revision: 1, SecurityEpoch: v.security.Epoch + 1}}}
	a, err := AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	claim := grant.GrantServiceData.Claim
	command.ExecutionOrigin = &ExecutionOrigin{Class: ExecutionPublic, Claim: &claim}
	b, err := AdminFingerprint(command)
	if err != nil || a != b {
		t.Fatal("执行来源改变业务意图", err)
	}
	copy := command.Clone()
	copy.ExecutionOrigin.Claim.ActionID = "different"
	if command.ExecutionOrigin.Claim.ActionID != claim.ActionID {
		t.Fatal("来源clone共享Claim")
	}
	if ValidateExecutionOrigin(v, command) != CodeApplied {
		t.Fatal("当前已登记来源不可用")
	}
	batch, result, err := Reduce(v, command, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || result.Code != CodeApplied {
		t.Fatal(result, err)
	}
	if len(batch.AuditWrites) != 1 || !reflect.DeepEqual(batch.AuditWrites[0].ExecutionOrigin, command.ExecutionOrigin) {
		t.Fatal("首次审计未保留执行来源")
	}
	if err = v.applySecurity(batch); err != nil {
		t.Fatal(err)
	}
	sessionDomainReduce(t, v, sessionDomainCommand(t, v, "origin-replay-successor", 8, 1, 7), true)
	replay, again, err := Reduce(v, command, metaTestContext(v.metaTestView, v.meta.AppliedPosition.Index+1))
	if err != nil || again.Code != CodeAlreadyApplied || again.AppliedPosition != result.AppliedPosition || len(replay.AuditWrites) != 0 {
		t.Fatal("原Action重放被过时来源阻断或覆盖首次来源", again, err)
	}
}
