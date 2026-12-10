package metalog

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func claimFrameForTest() Frame {
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var key [32]byte
	copy(key[:], private.Public().(ed25519.PublicKey))
	id := meta.ServiceInstanceID{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}}
	in := meta.RegisterServiceInput{Claim: meta.ServiceClaim{ClusterUID: "c", MetaGroupUID: "m", Instance: id, PublicKey: key, ActionID: "claim", Position: queue.Position{Index: 1}}, Instance: id, PublicKey: key, ProofNonce: [16]byte{2}}
	in.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes("c", in))
	return Frame{Scope: Scope{ClusterUID: "c", MetaGroupUID: "m"}, Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1}, Command: meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "c", MetaGroupUID: "m", Admin: &meta.AdminContext{ActionID: "register", Principal: "node", Reason: "服务格式测试"}, RegisterService: &in}}
}

// 在v9完整接线前也必须拒写，不能把新增域字段悄悄写到旧v3中。
func TestServiceClaimNeverEncodesAsLegacyV3(t *testing.T) {
	data, err := Encode(claimFrameForTest())
	if err != nil {
		if !strings.Contains(err.Error(), "v9") {
			t.Fatal(err)
		}
		return
	}
	if version := binary.BigEndian.Uint16(data[8:10]); version != 9 {
		t.Fatalf("完整claim写入旧持久格式: version=%d", version)
	}
}

func TestServiceClaimRejectsLegacyV3Envelope(t *testing.T) {
	f := claimFrameForTest()
	payload, err := json.Marshal(wireFrameV3{Scope: f.Scope, Origin: f.Origin, Command: freezeV3(f.Command)})
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, frameHeaderSize+len(payload))
	copy(data, frameMagic[:])
	binary.BigEndian.PutUint16(data[8:10], 3)
	binary.BigEndian.PutUint32(data[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(data[14:46], digest[:])
	copy(data[46:], payload)
	if _, err := Decode(data); err == nil {
		t.Fatal("完整claim在旧v3服务帧中被接受")
	}
}

func TestServiceGrantNeverSilentlyDropsIntoLegacyFrame(t *testing.T) {
	f := claimFrameForTest()
	claim := f.Command.RegisterService.Claim
	in := meta.GrantServiceDataInput{Claim: claim, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, Nonce: [16]byte{1}, Targets: []queue.ServiceTarget{{ClusterUID: "c", MetaGroupUID: "m", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}}}
	admin := &meta.AdminContext{ActionID: "grant", Principal: "node", Reason: "授权格式保护"}
	message, err := meta.ServiceDataGrantSigningBytes(*admin, in)
	if err != nil {
		t.Fatal(err)
	}
	in.Signature = ed25519.Sign(ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize)), message)
	f.Command = meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: "c", MetaGroupUID: "m", Admin: admin, GrantServiceData: &in}
	if err := f.Command.Validate(); err != nil {
		t.Fatal("格式负例前的完整签名正例无效", err)
	}
	data, err := Encode(f)
	if err != nil {
		if !strings.Contains(err.Error(), "v9") {
			t.Fatal(err)
		}
		return
	}
	if binary.BigEndian.Uint16(data[8:10]) != 9 {
		t.Fatal("新授权请求被旧DTO丢弃或写入旧版本")
	}
	decoded, err := Decode(data)
	if err != nil || decoded.Command.GrantServiceData == nil {
		t.Fatal("授权帧丢失完整原请求", err)
	}
}

// T3 的首批已类型化服务命令必须全部落到固定 v9 DTO。
func TestTypedServiceCommandsEncodeAndDecodeAsV9(t *testing.T) {
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	base := claimFrameForTest()
	claim := base.Command.RegisterService.Claim
	var cases = []struct {
		name  string
		frame Frame
	}{
		{name: "register", frame: base},
	}
	admin := func(action string) *meta.AdminContext {
		return &meta.AdminContext{ActionID: meta.ActionID(action), Principal: "node", Reason: "v9固定格式测试"}
	}
	install := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: 1, SecurityDigest: [32]byte{3}, ReadIndex: 2, AppliedIndex: 2, CommitIndex: 2, Nonce: [16]byte{4}}
	install.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(install))
	stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: 2, Nonce: [16]byte{5}}
	stop.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(stop))
	observation := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: claim.ClusterUID, QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", NodeUID: claim.Instance.NodeUID, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey, ReplicaID: 1, RunID: [16]byte{1}, Term: 1, LeaderSession: 1, MetaReadIndex: 2, DefinitionRevision: 1, PolicyDigest: [32]byte{6}}
	observation.Signature = ed25519.Sign(private, meta.PolicyObservationSigningBytes(observation))
	common := func(command meta.Command) Frame {
		return Frame{Scope: base.Scope, Origin: base.Origin, Command: command}
	}
	cases = append(cases,
		struct {
			name  string
			frame Frame
		}{"install", common(meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: admin("install"), RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: install}})},
		struct {
			name  string
			frame Frame
		}{"stop", common(meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: admin("stop"), RecordServiceStop: &meta.RecordServiceStopInput{Receipt: stop}})},
		struct {
			name  string
			frame Frame
		}{"observation", common(meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: admin("observation"), RecordPolicyObservation: &meta.RecordPolicyObservationInput{ActionID: "rollout", Observation: observation}})},
	)
	grant := base
	grantAdmin := admin("grant")
	grantInput := meta.GrantServiceDataInput{Claim: claim, SecurityEpoch: 1, SecurityDigest: [32]byte{7}, Nonce: [16]byte{8}, Targets: []queue.ServiceTarget{{ClusterUID: "c", MetaGroupUID: "m", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{9}}}}
	grantMessage, err := meta.ServiceDataGrantSigningBytes(*grantAdmin, grantInput)
	if err != nil {
		t.Fatal(err)
	}
	grantInput.Signature = ed25519.Sign(private, grantMessage)
	grant.Command = meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: grantAdmin, GrantServiceData: &grantInput}
	cases = append(cases, struct {
		name  string
		frame Frame
	}{"grant", grant})

	originalGrant, err := meta.ServiceDataGrantFromRequest(*grantAdmin, grantInput, queue.Position{Index: 3})
	if err != nil {
		t.Fatal(err)
	}
	control := meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: claim, Grant: originalGrant, Target: originalGrant.Targets[0], Owner: claim.Instance.NodeUID, OwnerReplicaID: 17, BootstrapDigest: [32]byte{19}, Nonce: [16]byte{20}}
	message, err := meta.ServiceTargetControlSigningBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.Signature = ed25519.Sign(private, message)
	token := queue.ServiceToken{ClusterUID: "c", MetaGroupUID: "m", NodeUID: string(claim.Instance.NodeUID), Epoch: claim.Instance.ServiceEpoch, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey}
	fence := queue.ServiceFenceRecord{Token: token, ClaimActionID: string(claim.ActionID), ClaimPosition: claim.Position, InstalledPosition: queue.Position{Index: 7}}
	capability := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: token, ClaimActionID: fence.ClaimActionID, ClaimPosition: claim.Position}, GrantActionID: string(originalGrant.ActionID), GrantPosition: originalGrant.Position, Target: control.Target}, InstalledPosition: queue.Position{Index: 8}}
	config, _ := meta.ServiceTargetConfigurationDigest([]uint64{17})
	observed := meta.ServiceTargetObservation{Subject: claim, GrantActionID: originalGrant.ActionID, GrantPosition: originalGrant.Position, GrantDigest: originalGrant.Digest, Target: control.Target, Reporter: claim, Nonce: control.Nonce, ReplicaID: 17, RunID: [16]byte{21}, RequestID: [16]byte{22}, Term: 23, LeaderSession: 24, RuntimeEpoch: 25, ReadIndex: 9, AppliedIndex: 10, CommitIndex: 11, ConfigurationDigest: config, Fence: fence, Capability: capability}
	copy(observed.RequestDigest[:], message)
	message, err = meta.ServiceTargetObservationSigningBytes(observed)
	if err != nil {
		t.Fatal(err)
	}
	observed.Signature = ed25519.Sign(private, message)
	targetFrame := common(meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: "c", MetaGroupUID: "m", Admin: admin("record-target"), RecordServiceTarget: &meta.RecordServiceTargetInput{Coordinator: claim, ControlSignature: control.Signature, Observation: observed}})
	cases = append(cases, struct {
		name  string
		frame Frame
	}{"target-record", targetFrame})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Encode(tc.frame)
			if err != nil {
				t.Fatalf("合法服务命令必须可编码为 v9: %v", err)
			}
			if version := binary.BigEndian.Uint16(data[8:10]); version != 9 {
				t.Fatalf("服务命令版本=%d，期望9", version)
			}
			decoded, err := Decode(data)
			if err != nil || !reflect.DeepEqual(decoded, tc.frame) {
				t.Fatalf("v9命令往返失败: kind=%s err=%v", decoded.Command.Kind, err)
			}
		})
	}
}

func TestV9PreflightBoundsGrantTargetsAndJSONDepth(t *testing.T) {
	if err := preflightV9Targets([]byte(`{"Targets":[` + strings.Repeat("null,", 1023) + "null]}")); err != nil {
		t.Fatal("1024目标的合法JSON预检失败", err)
	}
	if err := preflightV9Targets([]byte(strings.Repeat("[", 32) + "0" + strings.Repeat("]", 32))); err != nil {
		t.Fatal("32层合法边界误拒", err)
	}
	targets := `{"Targets":[` + strings.Repeat("null,", 1024) + "null]}"
	if err := preflightV9Targets([]byte(targets)); err == nil {
		t.Fatal("预检接受超过1024个Grant目标")
	}
	deep := strings.Repeat("[", 33) + "0" + strings.Repeat("]", 33)
	if err := preflightV9Targets([]byte(deep)); err == nil {
		t.Fatal("预检接受超过32层的JSON嵌套")
	}
}

func TestV9EncodeRejectsClaimOutsideFrameScope(t *testing.T) {
	f := claimFrameForTest()
	f.Command.RegisterService.Claim.MetaGroupUID = "other-meta"
	if _, err := Encode(f); err == nil {
		t.Fatal("Encode接受跨Meta作用域的claim")
	}
}

// 独立Python按字段构造JSON并以Ed25519签名；不从Encode输出生成期望值。
const independentServiceV9Payload = `{"Scope":{"ClusterUID":"c","MetaGroupUID":"m"},"Origin":{"ReplicaID":1,"RunID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"Sequence":1},"InitialPeers":null,"Command":{"Kind":"REGISTER_SERVICE","ClusterUID":"c","MetaGroupUID":"m","Admin":{"ActionID":"register","Principal":"node","Reason":"服务格式测试","RequestID":"","Source":"","ObservedWallTime":""},"RegisterService":{"Claim":{"ClusterUID":"c","MetaGroupUID":"m","Instance":{"NodeUID":"n","ServiceEpoch":1,"BootID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]},"PublicKey":[59,106,39,188,206,182,164,45,98,163,168,208,42,111,13,115,101,50,21,119,29,226,67,166,58,192,72,161,139,89,218,41],"ActionID":"claim","Position":{"Index":1,"Ordinal":0}},"Instance":{"NodeUID":"n","ServiceEpoch":1,"BootID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]},"PublicKey":[59,106,39,188,206,182,164,45,98,163,168,208,42,111,13,115,101,50,21,119,29,226,67,166,58,192,72,161,139,89,218,41],"ProofNonce":[2,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"ProofSignature":"5+BFkXtbrBIE9+eWkg51KqXTCO/Sy4xJjQ7KBdar4LHQ92nTIwPDYCDRnQDdaEGdMVVc91UoDYjUSY+Khx1oBA=="}}}`

// 独立手写公开命令固定向量；期望payload和帧摘要不由Encode输出生成。
const independentPublicV9Payload = `{"Scope":{"ClusterUID":"c","MetaGroupUID":"m"},"Origin":{"ReplicaID":1,"RunID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"Sequence":1},"InitialPeers":null,"Command":{"Kind":"REVOKE_CREDENTIAL","ClusterUID":"c","MetaGroupUID":"m","Admin":{"ActionID":"revoke-origin","Principal":"service","Reason":"来源格式往返","RequestID":"","Source":"","ObservedWallTime":""},"ExecutionOrigin":{"Class":1,"Claim":{"ClusterUID":"c","MetaGroupUID":"m","Instance":{"NodeUID":"node-a","ServiceEpoch":1,"BootID":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]},"PublicKey":[2,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"ActionID":"claim-a","Position":{"Index":1,"Ordinal":0}},"SystemOperation":""},"Public":{"RevokeCredential":{"KeyID":"0123456789abcdef0123456789abcdef","ExpectedRevision":1}}}}`

func TestServiceV9IndependentFrozenVectorAndStrictDecode(t *testing.T) {
	frame := claimFrameForTest()
	data, err := Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data[frameHeaderSize:], []byte(independentServiceV9Payload)) {
		t.Fatal("v9固定payload与独立向量不一致")
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != "2efeea1416dde8a363b576344581c3b8d46c7ec57a8a65a3aae161ab9552bc28" {
		t.Fatal("v9完整帧SHA不一致")
	}
	envelope := func(payload string, version uint16) []byte {
		b := make([]byte, frameHeaderSize+len([]byte(payload)))
		copy(b, frameMagic[:])
		binary.BigEndian.PutUint16(b[8:10], version)
		binary.BigEndian.PutUint32(b[10:14], uint32(len([]byte(payload))))
		h := sha256.Sum256([]byte(payload))
		copy(b[14:46], h[:])
		copy(b[46:], []byte(payload))
		return b
	}
	decoded, err := Decode(envelope(independentServiceV9Payload, 9))
	if err != nil || !reflect.DeepEqual(decoded, frame) {
		t.Fatal("独立固定帧未能正确解码", err)
	}
	for name, payload := range map[string]string{
		"duplicate":    strings.Replace(independentServiceV9Payload, `"Kind":"REGISTER_SERVICE"`, `"Kind":"REGISTER_SERVICE","Kind":"REGISTER_SERVICE"`, 1),
		"unknown":      strings.Replace(independentServiceV9Payload, `"RegisterService":`, `"Unknown":{},"RegisterService":`, 1),
		"mixed":        strings.Replace(independentServiceV9Payload, `"RegisterService":`, `"RecordServiceStop":{},"RegisterService":`, 1),
		"zero-epoch":   strings.Replace(independentServiceV9Payload, `"ServiceEpoch":1`, `"ServiceEpoch":0`, 1),
		"bad-position": strings.Replace(independentServiceV9Payload, `"Ordinal":0`, `"Ordinal":1`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(envelope(payload, 9)); err == nil {
				t.Fatal("v9接受了不合法固定帧")
			}
		})
	}
	if _, err := Decode(envelope(independentServiceV9Payload, 8)); err == nil {
		t.Fatal("v9完整claim被伪装为v8")
	}
	// 普通字段值恰好为Targets不应触发数组计数规则。
	frame.Command.Admin.Reason = "Targets"
	data, err = Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Decode(data); err != nil {
		t.Fatal("预检把普通文本当作目标字段", err)
	}
}

func TestPublicExecutionOriginSurvivesV9RoundTrip(t *testing.T) {
	instance := meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	claim := &meta.ServiceClaim{
		ClusterUID: "c", MetaGroupUID: "m", Instance: instance, PublicKey: [32]byte{2},
		ActionID: "claim-a", Position: queue.Position{Index: 1},
	}
	frame := Frame{
		Scope:  Scope{ClusterUID: "c", MetaGroupUID: "m"},
		Origin: Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: meta.Command{
			Kind: meta.CmdRevokeCredential, ClusterUID: "c", MetaGroupUID: "m",
			Admin:            &meta.AdminContext{ActionID: "revoke-origin", Principal: "service", Reason: "来源格式往返"},
			RevokeCredential: &meta.RevokeCredentialInput{KeyID: "0123456789abcdef0123456789abcdef", ExpectedRevision: 1},
			ExecutionOrigin:  &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: claim},
		},
	}
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("带公开执行来源的命令编码失败: %v", err)
	}
	if !bytes.Equal(encoded[frameHeaderSize:], []byte(independentPublicV9Payload)) {
		t.Fatal("公开v9 payload与独立手写向量不一致")
	}
	frameHash := sha256.Sum256(encoded)
	if hex.EncodeToString(frameHash[:]) != "80b1d5af44232b0c8a21498682c8240f94be97d0f9b795801944f1d72292921d" {
		t.Fatal("公开v9完整帧SHA与独立固定值不一致")
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("带公开执行来源的命令解码失败: %v", err)
	}
	if !reflect.DeepEqual(decoded.Command, frame.Command) {
		t.Fatalf("v9往返丢失或改写ExecutionOrigin: got=%+v want=%+v", decoded.Command.ExecutionOrigin, frame.Command.ExecutionOrigin)
	}
	independent, err := Decode(fixedV9Envelope(independentPublicV9Payload))
	if err != nil || !reflect.DeepEqual(independent, frame) {
		t.Fatalf("独立公开v9固定帧不能还原完整命令: err=%v", err)
	}
	for name, payload := range map[string]string{
		"unknown-public-field": strings.Replace(independentPublicV9Payload, `"RevokeCredential":`, `"Unknown":{},"RevokeCredential":`, 1),
		"mixed-public-union":   strings.Replace(independentPublicV9Payload, `"Public":{"RevokeCredential":`, `"Public":{"CreateCredential":{},"RevokeCredential":`, 1),
		"claim-scope-mismatch": strings.Replace(independentPublicV9Payload, `"ExecutionOrigin":{"Class":1,"Claim":{"ClusterUID":"c","MetaGroupUID":"m"`, `"ExecutionOrigin":{"Class":1,"Claim":{"ClusterUID":"c","MetaGroupUID":"elsewhere"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(fixedV9Envelope(payload)); err == nil {
				t.Fatal("v9接受了公开DTO的未知字段、混合payload或跨scope Claim")
			}
		})
	}
}

func fixedV9Envelope(payload string) []byte {
	body := []byte(payload)
	frame := make([]byte, frameHeaderSize+len(body))
	copy(frame[:8], frameMagic[:])
	binary.BigEndian.PutUint16(frame[8:10], frameVersionV9)
	binary.BigEndian.PutUint32(frame[10:14], uint32(len(body)))
	digest := sha256.Sum256(body)
	copy(frame[14:frameHeaderSize], digest[:])
	copy(frame[frameHeaderSize:], body)
	return frame
}

func publicExecutionFramesV9() []struct {
	name  string
	frame Frame
} {
	admin := func(action string) *meta.AdminContext {
		return &meta.AdminContext{ActionID: meta.ActionID(action), Principal: "operator", Reason: "公开来源固定DTO覆盖", RequestID: "request-v9", Source: "codec-test", ObservedWallTime: "2026-11-15T12:34:56Z"}
	}
	policy := queue.DefaultTaskPolicy(1)
	policy.LeaseDuration = 37 * time.Second
	policy.RetryBaseDelay = 3 * time.Second
	policy.RetryMaxDelay = 9 * time.Minute
	policy.TerminalResultRetention = 27 * time.Minute
	policy.RedriveCooldown = 8 * time.Minute
	policy.MaxMessageBytes = 777777
	definition := meta.QueueDefinition{
		UID: "queue-a", Name: "完整策略队列", Revision: 1, Policy: policy, RF: 3, LifecycleEpoch: 1,
		Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"part-a", "part-b"},
	}
	partitions := []meta.PartitionDefinition{
		{UID: "part-a", QueueUID: "queue-a", OwnerGroupUID: "owner-a", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 11}, {NodeUID: "node-b", ReplicaID: 12}, {NodeUID: "node-c", ReplicaID: 13}}},
		{UID: "part-b", QueueUID: "queue-a", OwnerGroupUID: "owner-b", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "node-a", ReplicaID: 21}, {NodeUID: "node-b", ReplicaID: 22}, {NodeUID: "node-c", ReplicaID: 23}}},
	}
	credential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: [32]byte{1, 2, 3}, Principal: "service-user", Roles: []meta.RoleID{"auditor", "publisher"}, Status: meta.CredentialActive, Revision: 5, SecurityEpoch: 8}
	role := meta.RoleRecord{ID: "publisher", Revision: 6, Grants: []meta.Grant{
		{Permission: meta.PermissionQueueInspect, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "cluster-v9", QueueUID: "queue-a"}},
		{Permission: meta.PermissionQueuePublish, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: "cluster-v9", QueueUID: "queue-a"}},
	}}
	common := func(command meta.Command) Frame {
		claim := &meta.ServiceClaim{
			ClusterUID: "cluster-v9", MetaGroupUID: "meta-v9",
			Instance:  meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 3, BootID: [16]byte{1, 2, 3}},
			PublicKey: [32]byte{4, 5, 6}, ActionID: "claim-v9", Position: queue.Position{Index: 17},
		}
		command.ClusterUID, command.MetaGroupUID = claim.ClusterUID, claim.MetaGroupUID
		command.ExecutionOrigin = &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: claim}
		return Frame{Scope: Scope{ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID}, Origin: Origin{ReplicaID: 3, RunID: [16]byte{7, 8, 9}, Sequence: 14}, Command: command}
	}
	policyV2 := policy
	policyV2.PolicyVersion = 2
	policyV3 := policy
	policyV3.PolicyVersion = 3
	return []struct {
		name  string
		frame Frame
	}{
		{"create-queue", common(meta.Command{Kind: meta.CmdCreateQueue, Admin: admin("create-queue"), CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: partitions}})},
		{"update-policy", common(meta.Command{Kind: meta.CmdUpdateQueuePolicy, Admin: admin("update-policy"), UpdateQueuePolicy: &meta.UpdateQueuePolicyInput{QueueUID: "queue-a", ExpectedRevision: 4, Policy: policyV2}})},
		{"update-policy-rollout", common(meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, Admin: admin("update-policy-rollout"), UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: "queue-a", ExpectedRevision: 5, Policy: policyV3}})},
		{"create-credential", common(meta.Command{Kind: meta.CmdCreateCredential, Admin: admin("create-credential"), CreateCredential: &meta.CreateCredentialInput{Credential: credential}})},
		{"revoke-credential", common(meta.Command{Kind: meta.CmdRevokeCredential, Admin: admin("revoke-credential"), RevokeCredential: &meta.RevokeCredentialInput{KeyID: credential.ID, ExpectedRevision: 5}})},
		{"replace-credential-roles", common(meta.Command{Kind: meta.CmdReplaceCredentialRoles, Admin: admin("replace-credential-roles"), ReplaceCredentialRoles: &meta.ReplaceCredentialRolesInput{KeyID: credential.ID, ExpectedRevision: 5, Roles: []meta.RoleID{"auditor", "publisher"}}})},
		{"upsert-role", common(meta.Command{Kind: meta.CmdUpsertRole, Admin: admin("upsert-role"), UpsertRole: &meta.UpsertRoleInput{Role: role, ExpectedRevision: 5}})},
		{"begin-replica-replacement", common(meta.Command{Kind: meta.CmdBeginReplicaReplacement, Admin: admin("begin-replica-replacement"), BeginReplicaReplacement: &meta.BeginReplicaReplacementInput{QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", ExpectedQueueRevision: 4, ExpectedLifecycleEpoch: 9, ExpectedPlacementEpoch: 12, OldNodeUID: "node-a", OldReplicaID: 11, TargetNodeUID: "node-d", ExpectedTargetNodeRevision: 3, TargetReplicaID: 44, AttemptID: meta.AttemptID{1, 2, 3}}})},
		{"enroll-data-node", common(meta.Command{Kind: meta.CmdEnrollDataNode, Admin: admin("enroll-data-node"), EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: "node-d", Endpoints: meta.EndpointSet{Client: "127.0.0.1:7010", Admin: "127.0.0.1:7011", Raft: "127.0.0.1:7012"}, Binding: meta.CertificateBinding{SAN: "spiffe://rivetmq/node-d", Fingerprint: [32]byte{7, 8, 9}}, FaultDomain: "zone-west"}})},
	}
}

func TestPublicCommandsV9RoundTripAllKindsAndCloneIsolation(t *testing.T) {
	for _, tc := range publicExecutionFramesV9() {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := Encode(tc.frame)
			if err != nil {
				t.Fatalf("公开命令编码失败: %v", err)
			}
			if version := binary.BigEndian.Uint16(encoded[8:10]); version != frameVersionV9 {
				t.Fatalf("公开来源命令wire版本=%d，期望%d", version, frameVersionV9)
			}
			decoded, err := Decode(encoded)
			if err != nil {
				t.Fatalf("公开命令解码失败: %v", err)
			}
			if !reflect.DeepEqual(decoded, tc.frame) {
				t.Fatalf("完整公开命令往返不一致:\n got=%#v\nwant=%#v", decoded, tc.frame)
			}
			assertPublicCommandCloneIsolation(t, decoded.Command)
		})
	}
}

func assertPublicCommandCloneIsolation(t *testing.T, command meta.Command) {
	t.Helper()
	before := command.Clone()
	clone := command.Clone()
	clone.ExecutionOrigin.Claim.ActionID = "clone-only-claim"
	switch command.Kind {
	case meta.CmdCreateQueue:
		clone.CreateQueue.Definition.Partitions[0] = "clone-partition"
		clone.CreateQueue.Partitions[0].Replicas[0].ReplicaID++
	case meta.CmdUpdateQueuePolicy:
		clone.UpdateQueuePolicy.Policy.RetryAlgorithm = "clone-only-algorithm"
	case meta.CmdUpdateQueuePolicyRollout:
		clone.UpdateQueuePolicyRollout.Policy.TerminalResultRetention++
	case meta.CmdCreateCredential:
		clone.CreateCredential.Credential.Roles[0] = "clone-role"
	case meta.CmdRevokeCredential:
		clone.RevokeCredential.KeyID = "clone-key"
	case meta.CmdReplaceCredentialRoles:
		clone.ReplaceCredentialRoles.Roles[0] = "clone-role"
	case meta.CmdUpsertRole:
		clone.UpsertRole.Role.Grants[0].Permission = "clone-permission"
	case meta.CmdBeginReplicaReplacement:
		clone.BeginReplicaReplacement.TargetNodeUID = "clone-node"
	case meta.CmdEnrollDataNode:
		clone.EnrollDataNode.Binding.SAN = "clone-san"
	default:
		t.Fatalf("未覆盖Clone隔离的公开命令kind: %s", command.Kind)
	}
	if !reflect.DeepEqual(command, before) {
		t.Fatalf("修改Clone影响了原命令: kind=%s", command.Kind)
	}
}

func TestPublicCommandV9RejectsMixedOrMismatchedPayload(t *testing.T) {
	mixed := &publicCommandV9{
		CreateCredential: &credentialRecordV9{},
		RevokeCredential: &revokeCredentialV9{},
	}
	if _, err := mixed.command(meta.CmdRevokeCredential); err == nil {
		t.Fatal("v9公开DTO接受多个payload")
	}

	mismatched := &publicCommandV9{CreateCredential: &credentialRecordV9{}}
	if _, err := mismatched.command(meta.CmdRevokeCredential); err == nil {
		t.Fatal("v9公开DTO接受与kind不匹配的payload")
	}
}

func TestUnsupportedExecutionOriginIsNotSilentlyDropped(t *testing.T) {
	command := meta.Command{
		Kind: meta.CmdRegisterNode, ClusterUID: "cluster-origin", MetaGroupUID: "meta-origin",
		Admin: &meta.AdminContext{ActionID: "register-node", Principal: "coordinator", Reason: "保留执行来源"},
		RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{
			UID: "node-origin", Revision: 1,
			Endpoints: meta.EndpointSet{Client: "127.0.0.1:7010", Admin: "127.0.0.1:7011", Raft: "127.0.0.1:7012"},
			Binding:   meta.CertificateBinding{SAN: "spiffe://rivetmq/node-origin", Fingerprint: [32]byte{1}},
			State:     meta.NodeJoining,
		}},
		ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionCoordinator, SystemOperation: "register-node"},
	}
	frame := Frame{
		Scope:   Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID},
		Origin:  Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 1},
		Command: command,
	}
	if _, err := Encode(frame); err == nil {
		t.Fatal("旧v1-v6 DTO悄悄丢弃了不支持编码的ExecutionOrigin")
	}
}
