package auth

import (
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestSessionSignerUsesMetaDomainSeparatedReceipts(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	receipt := meta.ServiceInstallReceipt{ClusterUID: "cluster-a", Instance: meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: signer.PublicKey(), SecurityEpoch: 1, SecurityDigest: [32]byte{1}, ReadIndex: 1, AppliedIndex: 1, CommitIndex: 1, Nonce: [16]byte{1}}
	receipt.Claim = signerClaimForTest("cluster-a", "node-a", signer.PublicKey())
	receipt.Use = meta.AuthorityManagement
	signed, err := signer.SignInstall(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := meta.VerifyServiceInstallReceipt(signed); err != nil {
		t.Fatal(err)
	}
	stop, err := signer.SignStop(meta.ServiceStopReceipt{Claim: signerClaimForTest("cluster-a", "node-a", signer.PublicKey()), ClusterUID: "cluster-a", Instance: meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: signer.PublicKey(), ReadIndex: 2, Nonce: [16]byte{2}})
	if err != nil || meta.VerifyServiceStopReceipt(stop) != nil {
		t.Fatalf("stop receipt 签名无效: %v", err)
	}
	observation, err := signer.SignPolicyObservation(meta.PolicyObservation{Claim: signerClaimForTest("cluster-a", "node-a", signer.PublicKey()), Use: meta.AuthorityData, ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "part-a", OwnerGroupUID: "owner-a", NodeUID: "node-a", BootID: [16]byte{1}, ReplicaID: 1, RunID: [16]byte{1}, Term: 1, LeaderSession: 1, MetaReadIndex: 1, DefinitionRevision: 1, PolicyDigest: [32]byte{1}})
	if err != nil || meta.VerifyPolicyObservation(observation) != nil {
		t.Fatalf("policy observation 签名无效: %v", err)
	}
	if signer.PublicKey() == ([32]byte{}) {
		t.Fatal("public key must be available")
	}
}

func TestSessionSignerSignsRegistrationProofForStableNonce(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	input := meta.RegisterServiceInput{Claim: signerClaimForTest("cluster-a", "node-a", signer.PublicKey()), Instance: meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{9}}
	signed, err := signer.SignRegistration("cluster-a", input)
	if err != nil {
		t.Fatal(err)
	}
	if err := meta.VerifyServiceRegistrationProof("cluster-a", signed); err != nil {
		t.Fatalf("registration proof 签名无效: %v", err)
	}
	changed := signed
	changed.ProofNonce[0]++
	if err := meta.VerifyServiceRegistrationProof("cluster-a", changed); err == nil {
		t.Fatal("签名不能与另一个 registration nonce 复用")
	}
	if _, err := signer.SignRegistration("cluster-a", meta.RegisterServiceInput{Instance: input.Instance}); err == nil {
		t.Fatal("缺少稳定 nonce 时不能签名登记证明")
	}
}

// TestSessionSignerSignsServiceStartWithoutChangingInput 检查启动签名不会改写冻结输入。
func TestSessionSignerSignsServiceStartWithoutChangingInput(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	admin := meta.AdminContext{ActionID: "start-1", Principal: "test", Reason: "启动证明测试", RequestID: "request-1", Source: "local", ObservedWallTime: "2026-11-08"}
	input := meta.BeginServiceTakeoverInput{NodeUID: "n", Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: "n", BootID: [16]byte{1}}, Nonce: [16]byte{2}}, Receipt: meta.InitReceipt{NodeUID: "n", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:7001"}, Binding: meta.CertificateBinding{SAN: "n.test", Fingerprint: [32]byte{4}}, BootID: [16]byte{1}, Nonce: [16]byte{3}, Capacity: 1}}
	before := input.Clone()
	signed, err := signer.SignServiceStart("cluster", "meta", admin, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := signed.Validate("cluster", "meta", admin); err != nil {
		t.Fatal(err)
	}
	if signed.Start.PublicKey != signer.PublicKey() {
		t.Fatal("启动证明未使用当前密钥")
	}
	if !reflect.DeepEqual(input, before) {
		t.Fatal("启动签名修改调用者原输入")
	}
	changed := signed.Clone()
	changed.ExpectedEpoch, changed.ExpectedBootID = 1, [16]byte{9}
	if meta.VerifyServiceStartProof("cluster", "meta", admin, changed) == nil {
		t.Fatal("启动签名未绑定固定前代")
	}
	again, err := signer.SignServiceStart("cluster", "meta", admin, signed)
	if err != nil || !reflect.DeepEqual(again, signed) {
		t.Fatalf("同一冻结输入签名不稳定: %v", err)
	}
	again.Start.Signature[0] ^= 1
	if reflect.DeepEqual(again.Start.Signature, signed.Start.Signature) {
		t.Fatal("签名结果共享原签名slice")
	}
	wrong := input.Clone()
	wrong.Start.PublicKey = [32]byte{9}
	if _, err := signer.SignServiceStart("cluster", "meta", admin, wrong); err == nil {
		t.Fatal("接受了另一把公钥")
	}
	var absent *SessionSigner
	if _, err := absent.SignServiceStart("cluster", "meta", admin, input); err == nil {
		t.Fatal("nil签名器被接受")
	}
	broken := &SessionSigner{private: []byte{1}, public: signer.public}
	if _, err := broken.SignServiceStart("cluster", "meta", admin, input); err == nil {
		t.Fatal("损坏私钥被接受")
	}
	wrong = input.Clone()
	wrong.Start.Nonce = [16]byte{}
	if _, err := signer.SignServiceStart("cluster", "meta", admin, wrong); err == nil {
		t.Fatal("零nonce被签名")
	}
}

// TestSessionSignerServiceStartAndRegistrationCannotSubstitute 确认启动与真实登记证明分域。
func TestSessionSignerServiceStartAndRegistrationCannotSubstitute(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	admin := meta.AdminContext{ActionID: "start-domain", Principal: "test", Reason: "启动与登记分域"}
	input := meta.BeginServiceTakeoverInput{NodeUID: "n", Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: "n", BootID: [16]byte{1}}, Nonce: [16]byte{2}}, Receipt: meta.InitReceipt{NodeUID: "n", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:7001"}, Binding: meta.CertificateBinding{SAN: "n.test", Fingerprint: [32]byte{4}}, BootID: [16]byte{1}, Nonce: [16]byte{3}, Capacity: 1}}
	start, err := signer.SignServiceStart("cluster", "meta", admin, input)
	if err != nil {
		t.Fatal(err)
	}
	registration, err := signer.SignRegistration("cluster", meta.RegisterServiceInput{Claim: signerClaimForTest("cluster", "n", signer.PublicKey()), Instance: meta.ServiceInstanceID{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{2}})
	if err != nil {
		t.Fatal(err)
	}
	badRegistration := registration
	badRegistration.ProofSignature = append([]byte(nil), start.Start.Signature...)
	if meta.VerifyServiceRegistrationProof("cluster", badRegistration) == nil {
		t.Fatal("启动证明被当作登记证明")
	}
	badStart := start.Clone()
	badStart.Start.Signature = append([]byte(nil), registration.ProofSignature...)
	if meta.VerifyServiceStartProof("cluster", "meta", admin, badStart) == nil {
		t.Fatal("登记证明被当作启动证明")
	}
}

func signerClaimForTest(cluster meta.ClusterUID, node meta.NodeUID, key [32]byte) meta.ServiceClaim {
	return meta.ServiceClaim{ClusterUID: cluster, MetaGroupUID: "meta-a", Instance: meta.ServiceInstanceID{NodeUID: node, ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: key, ActionID: "claim", Position: queue.Position{Index: 1}}
}

func TestSessionSignerDataGrantFrozenInputAndDomain(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	claim := signerClaimForTest("cluster-a", "node-a", signer.PublicKey())
	admin := meta.AdminContext{ActionID: "grant", Principal: "node", Reason: "data service"}
	input := meta.GrantServiceDataInput{Claim: claim, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, Nonce: [16]byte{2}, Targets: []queue.ServiceTarget{{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}}}
	before := input.Clone()
	signed, err := signer.SignServiceDataGrant(admin, input)
	if err != nil || meta.VerifyServiceDataGrantRequest(admin, signed) != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, input) {
		t.Fatal("签名修改调用者原请求")
	}
	again, err := signer.SignServiceDataGrant(admin, signed)
	if err != nil || !reflect.DeepEqual(again, signed) {
		t.Fatal("冻结原请求重签不稳定", err)
	}
	again.Targets[0].PlacementEpoch++
	again.Signature[0]++
	if reflect.DeepEqual(again, signed) || !reflect.DeepEqual(before, input) {
		t.Fatal("签名结果共享请求内存")
	}
	receipt := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityData, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: signer.PublicKey(), SecurityEpoch: 1, SecurityDigest: [32]byte{1}, ReadIndex: 2, AppliedIndex: 2, CommitIndex: 2, Nonce: [16]byte{2}}
	receipt, err = signer.SignInstall(receipt)
	if err != nil || meta.VerifyServiceInstallReceipt(receipt) != nil {
		t.Fatal("域分离的安装正例无效", err)
	}
	receipt.Signature = append([]byte(nil), signed.Signature...)
	if meta.VerifyServiceInstallReceipt(receipt) == nil {
		t.Fatal("授权请求被当成安装收据")
	}
	foreign := input.Clone()
	foreign.Claim.PublicKey[0]++
	if _, err := signer.SignServiceDataGrant(admin, foreign); err == nil {
		t.Fatal("签署其他实例公钥的claim")
	}
}

func TestSessionSignerTargetControlUsesOwnKeyAndCopies(t *testing.T) {
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	claim := signerClaimForTest("cluster-a", "node-a", signer.PublicKey())
	grant := meta.ServiceDataGrant{Claim: claim, ActionID: "grant", Position: queue.Position{Index: claim.Position.Index + 1}, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, Targets: []queue.ServiceTarget{{ClusterUID: string(claim.ClusterUID), MetaGroupUID: string(claim.MetaGroupUID), QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{1}}}}
	grant.Digest, err = meta.ServiceDataGrantDigest(grant)
	if err != nil {
		t.Fatal(err)
	}
	input := meta.ServiceTargetControl{Kind: meta.ServiceTargetObserve, Coordinator: claim, Grant: grant, Target: grant.Targets[0], Owner: "node-a", OwnerReplicaID: 1, BootstrapDigest: [32]byte{1}, Nonce: [16]byte{2}}
	before := input.Clone()
	signed, err := signer.SignServiceTargetControl(input)
	if err != nil || meta.VerifyServiceTargetControl(signed) != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, input) {
		t.Fatal("签名修改原请求")
	}
	again, err := signer.SignServiceTargetControl(signed)
	if err != nil || !reflect.DeepEqual(signed, again) {
		t.Fatal("同请求签名不稳定", err)
	}
	again.Signature[0]++
	again.Grant.Targets[0].PlacementEpoch++
	if !reflect.DeepEqual(before, input) || reflect.DeepEqual(again, signed) {
		t.Fatal("控制签名结果共享原输入")
	}
	foreign, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := foreign.SignServiceTargetControl(input); err == nil {
		t.Fatal("签署其他协调者的claim")
	}
	fence := queue.ServiceFenceRecord{Token: queue.ServiceToken{ClusterUID: string(claim.ClusterUID), MetaGroupUID: string(claim.MetaGroupUID), NodeUID: string(claim.Instance.NodeUID), Epoch: claim.Instance.ServiceEpoch, BootID: claim.Instance.BootID, PublicKey: claim.PublicKey}, ClaimActionID: string(claim.ActionID), ClaimPosition: claim.Position, InstalledPosition: queue.Position{Index: 1}}
	o := meta.ServiceTargetObservation{Subject: claim, GrantActionID: grant.ActionID, GrantPosition: grant.Position, GrantDigest: grant.Digest, Target: input.Target, Reporter: claim, Nonce: input.Nonce, RequestDigest: [32]byte{1}, ReplicaID: 1, RunID: [16]byte{1}, RequestID: [16]byte{2}, Term: 1, LeaderSession: 1, RuntimeEpoch: 1, ReadIndex: 2, AppliedIndex: 2, CommitIndex: 2, ConfigurationDigest: [32]byte{1}, Fence: fence, Capability: queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: fence.Token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: input.Target}, InstalledPosition: queue.Position{Index: 2}}}
	signedObservation, err := signer.SignServiceTargetObservation(o)
	if err != nil || meta.VerifyServiceTargetObservation(signedObservation) != nil {
		t.Fatal("本key观察签名失败", err)
	}
	if _, err := foreign.SignServiceTargetObservation(o); err == nil {
		t.Fatal("签署其他报告者claim")
	}
	signedObservation.Signature[0]++
	if len(o.Signature) != 0 {
		t.Fatal("观察签名修改输入")
	}
}
