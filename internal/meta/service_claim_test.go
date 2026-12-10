package meta

import (
	"bytes"
	"crypto/ed25519"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceRegistrationProofRejectsEpochSubstitution(t *testing.T) {
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	in := RegisterServiceInput{
		Instance:  ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}},
		PublicKey: public, ProofNonce: [16]byte{2},
	}
	in.Claim = ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: in.Instance, PublicKey: public, ActionID: "claim-a", Position: queue.Position{Index: 4}}
	in.ProofSignature = ed25519.Sign(private, ServiceRegistrationSigningBytes("cluster-a", in))
	if err := VerifyServiceRegistrationProof("cluster-a", in); err != nil {
		t.Fatal(err)
	}
	original := in
	in.Instance.ServiceEpoch = 2
	in.Claim.Instance.ServiceEpoch = 2
	if err := VerifyServiceRegistrationProof("cluster-a", in); err == nil {
		t.Fatal("原登记签名被替换到另一个服务代次")
	}
	for name, mutate := range map[string]func(*ServiceClaim){
		"meta scope":     func(c *ServiceClaim) { c.MetaGroupUID = "meta-b" },
		"claim action":   func(c *ServiceClaim) { c.ActionID = "claim-b" },
		"claim position": func(c *ServiceClaim) { c.Position.Index++ },
	} {
		t.Run(name, func(t *testing.T) {
			changed := original
			mutate(&changed.Claim)
			if changed.Instance != changed.Claim.Instance || changed.Claim.Validate() != nil {
				t.Fatal("签名篡改夹具本身不合法")
			}
			if err := VerifyServiceRegistrationProof("cluster-a", changed); err == nil {
				t.Fatal("修改claim后旧登记签名仍有效")
			}
		})
	}
}

func TestServiceReceiptAndPolicySignaturesBindClaimAndUse(t *testing.T) {
	private := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	public := private.Public().(ed25519.PublicKey)
	var key [32]byte
	copy(key[:], public)
	claim := ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: key, ActionID: "claim-a", Position: queue.Position{Index: 4}}
	install := ServiceInstallReceipt{Claim: claim, Use: AuthorityManagement, ClusterUID: "cluster-a", Instance: claim.Instance, PublicKey: key, SecurityEpoch: 1, SecurityDigest: [32]byte{3}, ReadIndex: 5, AppliedIndex: 5, CommitIndex: 5, Nonce: [16]byte{6}}
	install.Signature = ed25519.Sign(private, ServiceInstallSigningBytes(install))
	if err := VerifyServiceInstallReceipt(install); err != nil {
		t.Fatalf("合法 install 应验证通过: %v", err)
	}
	for name, mutate := range map[string]func(*ServiceInstallReceipt){
		"meta scope":     func(r *ServiceInstallReceipt) { r.Claim.MetaGroupUID = "meta-b" },
		"claim action":   func(r *ServiceInstallReceipt) { r.Claim.ActionID = "claim-b" },
		"claim position": func(r *ServiceInstallReceipt) { r.Claim.Position.Index++ },
		"use":            func(r *ServiceInstallReceipt) { r.Use = AuthorityData },
	} {
		t.Run(name, func(t *testing.T) {
			changed := install
			changed.Claim = install.Claim
			mutate(&changed)
			if err := changed.Validate(); err != nil {
				t.Fatalf("应检验签名绑定而非结构错误: %v", err)
			}
			if err := VerifyServiceInstallReceipt(changed); err == nil {
				t.Fatal("篡改claim/use后旧install签名仍有效")
			}
		})
	}
	stop := ServiceStopReceipt{Claim: claim, ClusterUID: "cluster-a", Instance: claim.Instance, PublicKey: key, ReadIndex: 5, Nonce: [16]byte{8}}
	stop.Signature = ed25519.Sign(private, ServiceStopSigningBytes(stop))
	if err := VerifyServiceStopReceipt(stop); err != nil {
		t.Fatalf("合法whole-instance Stop应验证通过: %v", err)
	}
	for name, mutate := range map[string]func(*ServiceClaim){
		"meta scope":     func(c *ServiceClaim) { c.MetaGroupUID = "meta-b" },
		"claim action":   func(c *ServiceClaim) { c.ActionID = "claim-b" },
		"claim position": func(c *ServiceClaim) { c.Position.Index++ },
	} {
		t.Run("stop/"+name, func(t *testing.T) {
			changed := stop
			mutate(&changed.Claim)
			if err := changed.Validate(); err != nil {
				t.Fatal(err)
			}
			if err := VerifyServiceStopReceipt(changed); err == nil {
				t.Fatal("旧Stop跨claim验证成功")
			}
		})
	}
	o := PolicyObservation{Claim: claim, Use: AuthorityData, ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", NodeUID: "node-a", BootID: claim.Instance.BootID, PublicKey: key, ReplicaID: 3, RunID: [16]byte{2}, Term: 4, LeaderSession: 5, MetaReadIndex: 20, DefinitionRevision: 9, PolicyDigest: [32]byte{7}}
	o.Signature = ed25519.Sign(private, PolicyObservationSigningBytes(o))
	if err := VerifyPolicyObservation(o); err != nil {
		t.Fatalf("合法DATA policy observation应验证通过: %v", err)
	}
	changed := o
	changed.Claim.MetaGroupUID = "meta-b"
	if err := changed.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := VerifyPolicyObservation(changed); err == nil {
		t.Fatal("旧策略观察跨MetaGroup验证成功")
	}
	o.Use = AuthorityManagement
	if err := VerifyPolicyObservation(o); err == nil {
		t.Fatal("MANAGEMENT用途policy观察应拒绝")
	}
}

func TestServiceInstanceRejectsUnclaimedIdentity(t *testing.T) {
	id := ServiceInstanceID{
		NodeUID: "node-a",
		BootID:  [16]byte{1},
	}
	if err := id.Validate(); err == nil {
		t.Fatal("没有正服务代次的实例身份应被拒绝")
	}
}

func TestServiceRegistrationRequiresAuthoritativeClaimAtApply(t *testing.T) {
	for _, mutation := range []string{"合法", "其他Meta组", "未知claim动作", "伪造claim位置"} {
		t.Run(mutation, func(t *testing.T) {
			v := newSecurityReplayView(t)
			metaTestNodes(t, v.metaTestView)
			metaTestActivateServiceNode(v.metaTestView, "node-a")
			private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
			var key [32]byte
			copy(key[:], private.Public().(ed25519.PublicKey))
			id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
			claim := ServiceClaim{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Instance: id, PublicKey: key, ActionID: "original-claim", Position: v.meta.AppliedPosition}
			metaTestInstallServiceClaim(v.metaTestView, claim)
			switch mutation {
			case "其他Meta组":
				claim.MetaGroupUID = "foreign-group"
			case "未知claim动作":
				claim.ActionID = "invented-claim"
			case "伪造claim位置":
				claim.Position.Index++
			}
			in := RegisterServiceInput{Claim: claim, Instance: id, PublicKey: key, ProofNonce: [16]byte{2}}
			in.ProofSignature = ed25519.Sign(private, ServiceRegistrationSigningBytes(claim.ClusterUID, in))
			if err := VerifyServiceRegistrationProof(claim.ClusterUID, in); err != nil {
				t.Fatal(err)
			}
			cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("registration-claim-check"), RegisterService: &in}
			ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
			batch, result, err := Reduce(v, cmd, ctx)
			if err != nil {
				t.Fatal(err)
			}
			if mutation == "合法" {
				if result.Code != CodeApplied || len(batch.ServiceWrites) != 1 {
					t.Fatalf("合法当前claim未登记: %+v", result)
				}
			} else if result.Code == CodeApplied || len(batch.ServiceWrites) != 0 || len(batch.AuditWrites) != 1 || batch.MetaWrite == nil || batch.MetaWrite.AppliedPosition != ctx.Position {
				t.Fatalf("签名有效的非权威claim未正常拒绝: result=%+v serviceWrites=%d", result, len(batch.ServiceWrites))
			}
		})
	}
}

func TestServiceInstallRequiresAuthoritativeClaimAtApply(t *testing.T) {
	for _, mutation := range []string{"合法", "其他Meta组", "退休实例"} {
		t.Run(mutation, func(t *testing.T) {
			v := newSecurityReplayView(t)
			seedReplayRoot(t, v)
			private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
			var key [32]byte
			copy(key[:], private.Public().(ed25519.PublicKey))
			id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
			claim := ServiceClaim{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Instance: id, PublicKey: key, ActionID: "original-claim", Position: queue.Position{Index: 1}}
			head := ServiceSessionRecord{ClusterUID: claim.ClusterUID, NodeUID: id.NodeUID, Epoch: 1, Instance: id, PublicKey: key, Phase: ServiceSessionClaimed, ClaimActionID: claim.ActionID, ClaimPosition: claim.Position}
			if mutation == "退休实例" {
				head.Epoch = 2
				head.Instance.ServiceEpoch = 2
				head.ClaimActionID = "new-claim"
				head.ClaimPosition = v.meta.AppliedPosition
				head.RetiredInstance = id
				head.RetiredEpoch = 1
			}
			v.sessions[id.NodeUID] = head
			ledger, ledgerErr := NewServiceDataLedger(claim)
			if ledgerErr != nil {
				t.Fatal(ledgerErr)
			}
			v.ledgers[id] = ledger
			v.instances[id] = ServiceInstanceRecord{ClusterUID: claim.ClusterUID, ID: id, PublicKey: key, RegisteredPosition: v.meta.AppliedPosition}
			if mutation == "其他Meta组" {
				claim.MetaGroupUID = "foreign-group"
			}
			index := v.meta.AppliedPosition.Index
			receipt := ServiceInstallReceipt{Claim: claim, Use: AuthorityManagement, ClusterUID: claim.ClusterUID, Instance: id, PublicKey: key, SecurityEpoch: v.security.Epoch, SecurityDigest: v.security.Digest, ReadIndex: index, AppliedIndex: index, CommitIndex: index, Nonce: [16]byte{2}}
			receipt.Signature = ed25519.Sign(private, ServiceInstallSigningBytes(receipt))
			if err := VerifyServiceInstallReceipt(receipt); err != nil {
				t.Fatal(err)
			}
			cmd := Command{Kind: CmdRecordServiceInstall, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("install-claim-check"), RecordServiceInstall: &RecordServiceInstallInput{Receipt: receipt}}
			batch, result, err := Reduce(v, cmd, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: index + 1}})
			if err != nil {
				t.Fatal(err)
			}
			if mutation == "合法" {
				if result.Code != CodeApplied || len(batch.ServiceWrites) != 1 {
					t.Fatalf("合法当前claim安装失败: %+v", result)
				}
			} else if result.Code == CodeApplied || len(batch.ServiceWrites) != 0 || len(batch.AuditWrites) != 1 {
				t.Fatalf("非权威claim获得安装资格: %+v", result)
			}
		})
	}
}

func TestServiceStopRejectsForeignMetaGroupAtApply(t *testing.T) {
	v := newSecurityReplayView(t)
	seedReplayRoot(t, v)
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var key [32]byte
	copy(key[:], private.Public().(ed25519.PublicKey))
	id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	claim := ServiceClaim{ClusterUID: v.meta.ClusterUID, MetaGroupUID: "foreign-group", Instance: id, PublicKey: key, ActionID: "original-claim", Position: queue.Position{Index: 1}}
	v.instances[id] = ServiceInstanceRecord{ClusterUID: claim.ClusterUID, ID: id, PublicKey: key, RegisteredPosition: v.meta.AppliedPosition}
	receipt := ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: id, PublicKey: key, ReadIndex: v.meta.AppliedPosition.Index, Nonce: [16]byte{2}}
	receipt.Signature = ed25519.Sign(private, ServiceStopSigningBytes(receipt))
	if err := VerifyServiceStopReceipt(receipt); err != nil {
		t.Fatal(err)
	}
	cmd := Command{Kind: CmdRecordServiceStop, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("stop-claim-check"), RecordServiceStop: &RecordServiceStopInput{Receipt: receipt}}
	batch, result, err := Reduce(v, cmd, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Code == CodeApplied || len(batch.ServiceWrites) != 0 || len(batch.AuditWrites) != 1 {
		t.Fatalf("其他Meta组签发的Stop影响当前组: %+v", result)
	}
}

func validServiceClaim() ServiceClaim {
	return ServiceClaim{
		ClusterUID: "cluster-a", MetaGroupUID: "meta-a",
		Instance:  ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}},
		PublicKey: [32]byte{2}, ActionID: "action-a", Position: queue.Position{Index: 3},
	}
}

func TestServiceClaimDigestBindsEveryIdentityField(t *testing.T) {
	base := validServiceClaim()
	want, err := ServiceClaimDigest(base)
	if err != nil {
		t.Fatal(err)
	}
	mutations := map[string]func(*ServiceClaim){
		"cluster scope":  func(c *ServiceClaim) { c.ClusterUID = "cluster-b" },
		"meta scope":     func(c *ServiceClaim) { c.MetaGroupUID = "meta-b" },
		"node":           func(c *ServiceClaim) { c.Instance.NodeUID = "node-b" },
		"epoch":          func(c *ServiceClaim) { c.Instance.ServiceEpoch++ },
		"boot":           func(c *ServiceClaim) { c.Instance.BootID[0]++ },
		"key":            func(c *ServiceClaim) { c.PublicKey[0]++ },
		"action":         func(c *ServiceClaim) { c.ActionID = "action-b" },
		"position index": func(c *ServiceClaim) { c.Position.Index++ },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := base
			mutate(&changed)
			got, err := ServiceClaimDigest(changed)
			if err != nil {
				t.Fatal(err)
			}
			if got == want {
				t.Fatal("篡改字段未改变摘要")
			}
		})
	}
}

func TestServiceSessionValidatesCurrentAndRetiredEpochBindings(t *testing.T) {
	valid := ServiceSessionRecord{
		ClusterUID: "cluster-a", NodeUID: "node-a", Epoch: 2,
		Instance:  ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 2, BootID: [16]byte{1}},
		PublicKey: [32]byte{2}, Phase: ServiceSessionClaimed,
		ClaimActionID: "action-a", ClaimPosition: queue.Position{Index: 3},
		RetiredInstance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, RetiredEpoch: 1,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("同Boot跨服务代次应合法: %v", err)
	}
	cases := map[string]func(*ServiceSessionRecord){
		"current epoch mismatch": func(r *ServiceSessionRecord) { r.Instance.ServiceEpoch = 1 },
		"current epoch zero":     func(r *ServiceSessionRecord) { r.Instance.ServiceEpoch = 0 },
		"retired epoch mismatch": func(r *ServiceSessionRecord) { r.RetiredInstance.ServiceEpoch = 2 },
		"retired epoch zero":     func(r *ServiceSessionRecord) { r.RetiredInstance.ServiceEpoch = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			changed := valid
			mutate(&changed)
			if err := changed.Validate(); err == nil {
				t.Fatal("epoch 与对应身份不一致却被接受")
			}
		})
	}
}

func TestServiceClaimRejectsInvalidFields(t *testing.T) {
	base := validServiceClaim()
	mutations := map[string]func(*ServiceClaim){
		"empty cluster":    func(c *ServiceClaim) { c.ClusterUID = "" },
		"empty meta scope": func(c *ServiceClaim) { c.MetaGroupUID = "" },
		"zero epoch":       func(c *ServiceClaim) { c.Instance.ServiceEpoch = 0 },
		"zero boot":        func(c *ServiceClaim) { c.Instance.BootID = [16]byte{} },
		"zero key":         func(c *ServiceClaim) { c.PublicKey = [32]byte{} },
		"empty action":     func(c *ServiceClaim) { c.ActionID = "" },
		"zero position":    func(c *ServiceClaim) { c.Position = queue.Position{} },
		"nonzero ordinal":  func(c *ServiceClaim) { c.Position.Ordinal = 1 },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := base
			mutate(&changed)
			if err := changed.Validate(); err == nil {
				t.Fatal("非法 claim 被接受")
			}
			if _, err := ServiceClaimDigest(changed); err == nil {
				t.Fatal("非法 claim 产生摘要")
			}
		})
	}
}
