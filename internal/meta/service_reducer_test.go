package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"github.com/dong123444/RivetMQ/internal/queue"
	"testing"
)

func TestDataServiceSessionFirstClaim(t *testing.T) {
	v := sessionDomainFixture(t)
	node := v.nodes["node-c"]
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	receipt := InitReceipt{NodeUID: node.UID, Revision: node.Revision, BootID: [16]byte{7}, Endpoints: node.Endpoints, Binding: node.Binding, Nonce: [16]byte{9}, Capacity: 1}
	if err := receipt.Validate(); err != nil {
		t.Fatal(err)
	}
	admin := replayTestAdmin("session-first")
	in := BeginServiceTakeoverInput{NodeUID: node.UID, Start: ServiceStartProof{Identity: ServiceBootIdentity{NodeUID: node.UID, BootID: receipt.BootID}, PublicKey: public, Nonce: [16]byte{8}}, Receipt: receipt}
	in.Start.Signature = ed25519.Sign(private, ServiceStartSigningBytes(v.meta.ClusterUID, v.meta.MetaGroupUID, *admin, in))
	raw, err := json.Marshal(Command{Kind: CmdBeginServiceTakeover, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: admin, BeginServiceTakeover: &in})
	if err != nil {
		t.Fatal(err)
	}
	var command Command
	if err := json.Unmarshal(raw, &command); err != nil {
		t.Fatal(err)
	}
	batch, result, err := Reduce(v, command, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}})
	if err != nil || result.Code != CodeApplied || result.NodeUID != node.UID || result.Revision != 1 || len(batch.ActionWrites) != 1 {
		t.Fatalf("有效ACTIVE数据节点的首次会话claim应持久生成代次1: result=%+v err=%v", result, err)
	}
}

func TestServiceRegistrationRejectsInvalidPossessionProof(t *testing.T) {
	v := newSecurityReplayView(t)
	metaTestNodes(t, v.metaTestView)
	metaTestActivateServiceNode(v.metaTestView, "node-a")
	pub, _, _ := ed25519.GenerateKey(nil)
	var key [32]byte
	copy(key[:], pub)
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: key, ProofNonce: [16]byte{2}, ProofSignature: make([]byte, 64)}
	in.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, in.Instance, key, "register-claim", v.meta.AppliedPosition.Index)
	metaTestInstallServiceClaim(v.metaTestView, in.Claim)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bad-proof"), RegisterService: &in}
	ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
	metaBefore := v.meta
	instancesBefore := len(v.instances)
	badBatch, badResult, badErr := Reduce(v, cmd, ctx)
	if badErr != nil || badResult.Code != CodeInvalidState || len(badBatch.AuditWrites) != 1 || len(badBatch.ActionWrites) != 1 || badBatch.AuditWrites[0].Outcome == nil || len(badBatch.ServiceWrites) != 0 {
		t.Fatalf("坏 possession signature 必须是无状态副作用的 CodeInvalidState typed audit: result=%+v batch=%+v err=%v", badResult, badBatch, badErr)
	}
	if v.meta != metaBefore || len(v.instances) != instancesBefore {
		t.Fatal("Reduce 拒绝坏 possession signature 后测试视图必须保持不变")
	}
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	pub = priv.Public().(ed25519.PublicKey)
	copy(key[:], pub)
	in.PublicKey = key
	in.Claim.PublicKey = key
	metaTestInstallServiceClaim(v.metaTestView, in.Claim)
	in.ProofSignature = ed25519.Sign(priv, ServiceRegistrationSigningBytes(v.meta.ClusterUID, in))
	cmd = Command{Kind: CmdRegisterService, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("valid-proof"), RegisterService: &in}
	b, res, err := Reduce(v, cmd, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Code != CodeApplied || len(b.ServiceWrites) != 1 {
		t.Fatalf("valid proof should register: result=%+v", res)
	}
}

func TestInvalidInstallAndStopSignaturesAreAuditedBusinessRejects(t *testing.T) {
	for _, kind := range []CommandKind{CmdRecordServiceInstall, CmdRecordServiceStop} {
		t.Run(string(kind), func(t *testing.T) {
			v := newSecurityReplayView(t)
			seedReplayRoot(t, v)
			priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
			var pub [32]byte
			copy(pub[:], priv.Public().(ed25519.PublicKey))
			id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{4}}
			v.instances[id] = ServiceInstanceRecord{ClusterUID: v.meta.ClusterUID, ID: id, PublicKey: pub, RegisteredPosition: queue.Position{Index: 1}}
			var cmd Command
			if kind == CmdRecordServiceInstall {
				claim := metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, id, pub, "claim-a", 1)
				r := ServiceInstallReceipt{Claim: claim, Use: AuthorityManagement, ClusterUID: v.meta.ClusterUID, Instance: id, PublicKey: pub, SecurityEpoch: v.security.Epoch, SecurityDigest: v.security.Digest, ReadIndex: 2, AppliedIndex: 2, CommitIndex: 2, Nonce: [16]byte{1}, Signature: make([]byte, 64)}
				cmd = Command{Kind: kind, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bad-install-signature"), RecordServiceInstall: &RecordServiceInstallInput{Receipt: r}}
			} else {
				claim := metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, id, pub, "claim-a", 1)
				r := ServiceStopReceipt{Claim: claim, ClusterUID: v.meta.ClusterUID, Instance: id, PublicKey: pub, ReadIndex: 2, Nonce: [16]byte{2}, Signature: make([]byte, 64)}
				cmd = Command{Kind: kind, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: replayTestAdmin("bad-stop-signature"), RecordServiceStop: &RecordServiceStopInput{Receipt: r}}
			}
			ctx := ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}}
			b, result, err := Reduce(v, cmd, ctx)
			assertAuditedBusinessReject(t, b, result, err)
		})
	}
}

func sessionDomainFixture(t *testing.T) *securityReplayView {
	t.Helper()
	base, attrs := catalogTestView(t)
	metaTestReduceApply(t, base, catalogTestCommand(base, "session-catalog", attrs))
	v := newSecurityReplayView(t)
	v.metaTestView = base
	return v
}

func sessionDomainCommand(t *testing.T, v *securityReplayView, id ActionID, boot byte, epoch uint64, old byte) Command {
	t.Helper()
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = boot
	private := ed25519.NewKeyFromSeed(seed)
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	node := v.nodes["node-c"]
	in := BeginServiceTakeoverInput{NodeUID: node.UID, ExpectedEpoch: epoch, Start: ServiceStartProof{Identity: ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{boot}}, PublicKey: public, Nonce: [16]byte{boot}}, Receipt: InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{boot}, Nonce: [16]byte{boot}, Capacity: 1}}
	if epoch != 0 {
		in.ExpectedBootID = [16]byte{old}
	}
	admin := replayTestAdmin(string(id))
	in.Start.Signature = ed25519.Sign(private, ServiceStartSigningBytes(v.meta.ClusterUID, v.meta.MetaGroupUID, *admin, in))
	return Command{Kind: CmdBeginServiceTakeover, ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Admin: admin, BeginServiceTakeover: &in}
}
func sessionDomainReduce(t *testing.T, v *securityReplayView, c Command, apply bool) (MutationBatch, Result) {
	t.Helper()
	b, r, e := Reduce(v, c, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}})
	if e != nil {
		t.Fatal(e)
	}
	if e := b.Validate(); e != nil {
		t.Fatal(e)
	}
	if apply {
		if e := v.metaTestView.apply(b); e != nil {
			t.Fatal(e)
		}
	}
	return b, r
}
func TestDataServiceSessionCASCompetitionAndHistoricalReplay(t *testing.T) {
	v := sessionDomainFixture(t)
	first := sessionDomainCommand(t, v, "claim-1", 7, 0, 0)
	_, r := sessionDomainReduce(t, v, first, true)
	if r.Code != CodeApplied || r.Revision != 1 {
		t.Fatalf("首次claim: %+v", r)
	}
	second := sessionDomainCommand(t, v, "claim-2", 8, 1, 7)
	b, r := sessionDomainReduce(t, v, second, true)
	if r.Code != CodeApplied || r.Revision != 2 || b.ServiceSessionWrites[0].RetiredInstance.BootID != ([16]byte{7}) {
		t.Fatalf("接管与退役: %+v", r)
	}
	contender := sessionDomainCommand(t, v, "claim-loser", 9, 1, 7)
	b, r = sessionDomainReduce(t, v, contender, true)
	if r.Code != CodeConflict || len(b.ServiceSessionWrites) != 0 {
		t.Fatalf("固定旧预期必须冲突: %+v", r)
	}
	b, r = sessionDomainReduce(t, v, first, true)
	if r.Code != CodeAlreadyApplied || r.Revision != 1 || len(b.ServiceSessionWrites) != 0 || v.sessions["node-c"].Epoch != 2 {
		t.Fatalf("迟到原动作不能抢回: %+v", r)
	}
	// 后续节点变化不能使原成功历史变成新的状态操作。
	node := v.nodes["node-c"]
	node.State = NodeRemoved
	node.Revision++
	v.nodes[node.UID] = node
	_, r = sessionDomainReduce(t, v, second, false)
	if r.Code != CodeAlreadyApplied {
		t.Fatalf("历史确认不依赖当前节点仍ACTIVE: %+v", r)
	}
}

func TestServiceTakeoverAcceptsEveryKnownActiveRole(t *testing.T) {
	for _, test := range []struct {
		name string
		role NodeRole
	}{{"data", NodeRoleData}, {"controller", NodeRoleController}, {"controller-data", NodeRoleController | NodeRoleData}} {
		t.Run(test.name, func(t *testing.T) {
			v := sessionDomainFixture(t)
			attrs := v.catalogAttributes["node-c"]
			attrs.Roles = test.role
			v.catalogAttributes["node-c"] = attrs
			batch, result := sessionDomainReduce(t, v, sessionDomainCommand(t, v, "role-claim", 17, 0, 0), false)
			if result.Code != CodeApplied || len(batch.ServiceSessionWrites) != 1 || batch.ServiceSessionWrites[0].Phase != ServiceSessionClaimed || batch.ServiceSessionWrites[0].Epoch != 1 {
				t.Fatalf("已知非零 ACTIVE 角色应能创建唯一 CLAIMED head: role=%d result=%+v writes=%+v", test.role, result, batch.ServiceSessionWrites)
			}
		})
	}
}
func TestDataServiceSessionSameActionChangedFingerprint(t *testing.T) {
	v := sessionDomainFixture(t)
	first := sessionDomainCommand(t, v, "same-action", 7, 0, 0)
	_, r := sessionDomainReduce(t, v, first, true)
	changed := sessionDomainCommand(t, v, "same-action", 8, 0, 0)
	b, r := sessionDomainReduce(t, v, changed, true)
	if r.Code != CodeConflict || len(b.ActionWrites) != 0 || len(b.ServiceSessionWrites) != 0 || b.AuditWrites[0].ServiceSessionRequest == nil || v.actions["same-action"].FirstResult.Code != CodeApplied || v.sessions["node-c"].Epoch != 1 {
		t.Fatalf("冲突应只审计并保留首次结果: %+v", r)
	}
}

func TestDataServiceSessionConflictRejectsBorrowedAudit(t *testing.T) {
	v := sessionDomainFixture(t)
	b := sessionDomainCommand(t, v, "valid-action-b", 7, 0, 0)
	batch, _ := sessionDomainReduce(t, v, b, false)
	v.meta = *batch.MetaWrite
	v.audits[batch.AuditWrites[0].Sequence] = batch.AuditWrites[0]
	borrowed := batch.ActionWrites[0]
	borrowed.ActionID = "corrupt-action-a"
	v.actions[borrowed.ActionID] = borrowed
	attempt := sessionDomainCommand(t, v, borrowed.ActionID, 8, 0, 0)
	_, _, err := Reduce(v, attempt, ApplyContext{ClusterUID: v.meta.ClusterUID, MetaGroupUID: v.meta.MetaGroupUID, Position: queue.Position{Index: v.meta.AppliedPosition.Index + 1}})
	if err == nil {
		t.Fatal("损坏Action不能借用另一个合法Action的审计生成普通冲突结果")
	}
}
func TestDataServiceSessionRejectsStaleReceiptControllerAndOverflow(t *testing.T) {
	for _, name := range []string{"stale-receipt", "controller", "overflow", "same-boot"} {
		t.Run(name, func(t *testing.T) {
			v := sessionDomainFixture(t)
			first := sessionDomainCommand(t, v, "first", 7, 0, 0)
			sessionDomainReduce(t, v, first, true)
			cmd := sessionDomainCommand(t, v, "reject", 8, 1, 7)
			want := CodeInvalidState
			switch name {
			case "stale-receipt":
				cmd.BeginServiceTakeover.Receipt.Revision++
				want = CodeStaleFence
			case "controller":
				a := v.catalogAttributes["node-c"]
				a.Roles = NodeRoleController | NodeRoleData
				v.catalogAttributes["node-c"] = a
			case "overflow":
				r := v.sessions["node-c"]
				r.Epoch = ^uint64(0)
				r.Instance.ServiceEpoch = r.Epoch
				r.RetiredEpoch = r.Epoch - 1
				r.RetiredInstance = ServiceInstanceID{NodeUID: r.NodeUID, ServiceEpoch: r.RetiredEpoch, BootID: [16]byte{1}}
				v.sessions[r.NodeUID] = r
				cmd.BeginServiceTakeover.ExpectedEpoch = r.Epoch
			case "same-boot":
				cmd = sessionDomainCommand(t, v, "reject", 7, 1, 7)
			}
			seed := make([]byte, ed25519.SeedSize)
			seed[0] = cmd.BeginServiceTakeover.Start.Identity.BootID[0]
			cmd.BeginServiceTakeover.Start.Signature = ed25519.Sign(ed25519.NewKeyFromSeed(seed), ServiceStartSigningBytes(cmd.ClusterUID, cmd.MetaGroupUID, *cmd.Admin, *cmd.BeginServiceTakeover))
			b, r := sessionDomainReduce(t, v, cmd, false)
			if name == "controller" || name == "same-boot" {
				if r.Code != CodeApplied || len(b.ServiceSessionWrites) != 1 || b.ServiceSessionWrites[0].Epoch != 2 {
					t.Fatalf("ACTIVE controller+data 角色也应能按固定 expected 创建唯一新 CLAIMED head: result=%+v writes=%+v", r, b.ServiceSessionWrites)
				}
				return
			}
			if r.Code != want || len(b.ServiceSessionWrites) != 0 {
				t.Fatalf("拒绝结果: %+v", r)
			}
		})
	}
}
func TestDataServiceSessionShapeFingerprintCloneAndMutationIsolation(t *testing.T) {
	v := sessionDomainFixture(t)
	cmd := sessionDomainCommand(t, v, "claim", 7, 0, 0)
	clone := cmd.Clone()
	clone.BeginServiceTakeover.Start.Signature[0] ^= 1
	if cmd.BeginServiceTakeover.Start.Signature[0] == clone.BeginServiceTakeover.Start.Signature[0] || clone.Validate() == nil {
		t.Fatal("clone必须独立且坏签名拒绝")
	}
	fp, e := AdminFingerprint(cmd)
	if e != nil {
		t.Fatal(e)
	}
	other := cmd.Clone()
	other.Admin.Reason = "不同语义"
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = other.BeginServiceTakeover.Start.Identity.BootID[0]
	other.BeginServiceTakeover.Start.Signature = ed25519.Sign(ed25519.NewKeyFromSeed(seed), ServiceStartSigningBytes(other.ClusterUID, other.MetaGroupUID, *other.Admin, *other.BeginServiceTakeover))

	fp2, e := AdminFingerprint(other)
	if e != nil || fp == fp2 {
		t.Fatal("接管原语义必须参与指纹")
	}
	b, _ := sessionDomainReduce(t, v, cmd, false)
	copyBatch := b.Clone()
	copyBatch.AuditWrites[0].ServiceSessionRequest.Start.Signature[0] ^= 1
	if b.AuditWrites[0].ServiceSessionRequest.Start.Signature[0] == copyBatch.AuditWrites[0].ServiceSessionRequest.Start.Signature[0] {
		t.Fatal("审计请求clone别名")
	}
	polluted := b.Clone()
	polluted.UsedIDWrites = []UsedID{{Kind: IDNode, Value: "extra"}}
	if polluted.Validate() == nil {
		t.Fatal("新会话写不得混入其他写族")
	}
	polluted = b.Clone()
	polluted.AuditWrites[0].Kind = CmdRegisterService
	if polluted.Validate() == nil {
		t.Fatal("旧命令不得携带新会话写")
	}
}

func TestDataServiceSessionCommandRejectsMixedAndInvalidBindings(t *testing.T) {
	v := sessionDomainFixture(t)
	original := sessionDomainCommand(t, v, "shape", 7, 0, 0)
	for _, name := range []string{"missing-payload", "mixed", "old-boot-with-zero-epoch", "missing-old-boot", "receipt-boot", "receipt-node", "scope", "key"} {
		t.Run(name, func(t *testing.T) {
			c := original.Clone()
			in := c.BeginServiceTakeover
			switch name {
			case "missing-payload":
				c.BeginServiceTakeover = nil
			case "mixed":
				r := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: in.NodeUID, ServiceEpoch: 1, BootID: in.Start.Identity.BootID}, PublicKey: in.Start.PublicKey, ProofNonce: [16]byte{8}, ProofSignature: make([]byte, ed25519.SignatureSize)}
				r.Claim = metaTestServiceClaim(v.meta.ClusterUID, v.meta.MetaGroupUID, r.Instance, r.PublicKey, "claim-a", v.meta.AppliedPosition.Index)
				c.RegisterService = &r
			case "old-boot-with-zero-epoch":
				in.ExpectedBootID = [16]byte{1}
			case "missing-old-boot":
				in.ExpectedEpoch = 1
			case "receipt-boot":
				in.Receipt.BootID = [16]byte{8}
			case "receipt-node":
				in.Receipt.NodeUID = "other"
			case "scope":
				c.ClusterUID = "other-cluster"
			case "key":
				in.Start.PublicKey[0] ^= 1
			}
			if c.Validate() == nil {
				t.Fatal("非法接管输入或混合载荷被接受")
			}
		})
	}
}
func TestDataServiceSessionRecordRejectsBrokenRetirement(t *testing.T) {
	v := sessionDomainFixture(t)
	b, _ := sessionDomainReduce(t, v, sessionDomainCommand(t, v, "record", 7, 0, 0), false)
	original := b.ServiceSessionWrites[0]
	for _, name := range []string{"zero-epoch", "ready", "missing-retirement", "retirement-on-first", "same-boot", "foreign-retirement"} {
		t.Run(name, func(t *testing.T) {
			r := original
			switch name {
			case "zero-epoch":
				r.Epoch = 0
			case "ready":
				r.Phase = "READY"
			case "missing-retirement":
				r.Epoch = 2
			case "retirement-on-first":
				r.RetiredEpoch = 1
				r.RetiredInstance = r.Instance
			case "same-boot":
				r.Epoch = 2
				r.RetiredEpoch = 1
				r.RetiredInstance = r.Instance
			case "foreign-retirement":
				r.Epoch = 2
				r.RetiredEpoch = 1
				r.RetiredInstance = ServiceInstanceID{NodeUID: "other", ServiceEpoch: 1, BootID: [16]byte{8}}
			}
			if r.Validate() == nil {
				t.Fatal("坏会话退役链被接受")
			}
		})
	}
}
