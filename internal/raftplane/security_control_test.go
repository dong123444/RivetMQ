package raftplane

import (
	"crypto/ed25519"
	"crypto/rand"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func setAuthorityRequestIdentityForTest(t *testing.T, request *AuthorityRequest, claim meta.ServiceClaim, use meta.AuthorityUse) {
	t.Helper()
	v := reflect.ValueOf(request).Elem()
	claimField := v.FieldByName("Claim")
	useField := v.FieldByName("Use")
	if !claimField.IsValid() || !claimField.CanSet() || claimField.Type() != reflect.TypeOf(meta.ServiceClaim{}) {
		t.Fatal("AuthorityRequest.Claim 尚未提供")
	}
	if !useField.IsValid() || !useField.CanSet() || useField.Kind() != reflect.Uint8 {
		t.Fatal("AuthorityRequest.Use 尚未提供为 uint8 用途")
	}
	claimField.Set(reflect.ValueOf(claim))
	useField.SetUint(uint64(use))
}

func TestSessionAuthorityBindsClaimUseAndManagementResources(t *testing.T) {
	request, _ := sessionFixture(ControlAuthority)
	claim := meta.ServiceClaim{
		ClusterUID: meta.ClusterUID(request.Bootstrap.ClusterUID), MetaGroupUID: meta.MetaGroupUID(request.Bootstrap.MetaGroupUID),
		Instance: request.Control.Authority.Instance, PublicKey: request.Control.Authority.PublicKey,
		ActionID: "session-claim", Position: queue.Position{Index: 1},
	}
	setAuthorityRequestIdentityForTest(t, request.Control.Authority, claim, meta.AuthorityManagement)
	request.Control.Authority.QueueUIDs = []queue.QueueUID{"queue-a"}
	signSessionReadFixture(&request)
	if err := request.Validate(); err != nil {
		t.Fatalf("带规范管理资源的management authority应通过: %v", err)
	}

	dataUse := request
	dataAuthority := *request.Control.Authority
	dataUse.Control.Authority = &dataAuthority
	dataUse.Control.Authority.QueueUIDs = nil
	setAuthorityRequestIdentityForTest(t, dataUse.Control.Authority, claim, meta.AuthorityData)
	signSessionReadFixture(&dataUse)
	if err := dataUse.Validate(); err != nil {
		t.Fatalf("协议应识别合法DATA用途并交由Meta资格判定: %v", err)
	}
	invalidUse := request
	invalidAuthority := *request.Control.Authority
	invalidUse.Control.Authority = &invalidAuthority
	setAuthorityRequestIdentityForTest(t, invalidUse.Control.Authority, claim, meta.AuthorityUse(99))
	if invalidUse.Validate() == nil {
		t.Fatal("未知用途必须拒绝")
	}

	wrongClaim := request
	wrongAuthority := *request.Control.Authority
	wrongClaim.Control.Authority = &wrongAuthority
	foreign := claim
	foreign.ClusterUID = "foreign-cluster"
	setAuthorityRequestIdentityForTest(t, wrongClaim.Control.Authority, foreign, meta.AuthorityManagement)
	if wrongClaim.Validate() == nil {
		t.Fatal("与transport/bootstrap不一致的完整claim必须拒绝")
	}
}

func securityHeader() Header {
	return Header{Scope: GroupScope{Kind: "META", ClusterUID: "cluster-a", MetaGroupUID: "meta-a"}, FromNode: "node-a", ToNode: "node-b", From: 1, To: 2, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, Epoch: 1}
}

func securityClaim(header Header, public [32]byte) meta.ServiceClaim {
	return meta.ServiceClaim{ClusterUID: meta.ClusterUID(header.Scope.ClusterUID), MetaGroupUID: meta.MetaGroupUID(header.Scope.MetaGroupUID),
		Instance: meta.ServiceInstanceID{NodeUID: meta.NodeUID(header.FromNode), ServiceEpoch: 1, BootID: header.BootID}, PublicKey: public,
		ActionID: "session-claim", Position: queue.Position{Index: 1}}
}

func TestSecurityControlRequestHasTypedPayloadAndExactBinding(t *testing.T) {
	header := securityHeader()
	request := ControlRequest{Kind: ControlAuthority, Nonce: header.Nonce, Authority: &AuthorityRequest{Claim: securityClaim(header, [32]byte{9}), Use: meta.AuthorityManagement, Instance: meta.ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: header.BootID}, PublicKey: [32]byte{9}, QueueUIDs: []queue.QueueUID{"queue-a", "queue-b"}}}
	if err := validateControlRequest(request, header); err != nil {
		t.Fatalf("规范 authority 请求应通过: %v", err)
	}

	bad := request
	bad.Authority = &AuthorityRequest{Claim: request.Authority.Claim, Use: request.Authority.Use, Instance: request.Authority.Instance, PublicKey: request.Authority.PublicKey, QueueUIDs: []queue.QueueUID{"queue-b", "queue-a"}}
	if err := validateControlRequest(bad, header); err == nil {
		t.Fatal("未排序完整资源集必须拒绝")
	}
	bad = request
	bad.Query = &metastore.Query{Kind: metastore.QueryAuthSnapshot}
	if err := validateControlRequest(bad, header); err == nil {
		t.Fatal("AUTHORITY 不能夹带旧 META_QUERY 或任意查询")
	}
	bad = ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: request.Authority.Claim, Use: request.Authority.Use, Instance: request.Authority.Instance, PublicKey: request.Authority.PublicKey, QueueUIDs: request.Authority.QueueUIDs}}}
	if err := validateControlRequest(bad, header); err == nil {
		t.Fatal("旧 META_QUERY 不得暴露 AUTH_SNAPSHOT")
	}
	bad = request
	bad.Authority.Instance.BootID[0]++
	if err := validateControlRequest(bad, header); err == nil {
		t.Fatal("AUTHORITY boot 必须绑定 mTLS header")
	}
}

func TestSecurityControlRegistrationRequiresPeerBootPossession(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	header := securityHeader()
	var publicKey [32]byte
	copy(publicKey[:], public)
	claim := securityClaim(header, publicKey)
	in := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: publicKey, ProofNonce: header.Nonce}
	in.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes("cluster-a", in))
	request := ControlRequest{Kind: ControlRegisterService, Nonce: header.Nonce, Registration: &in}
	if err = validateControlRequest(request, header); err != nil {
		t.Fatalf("有效登记证明应通过: %v", err)
	}

	badHeader := header
	badHeader.FromNode = "node-forged"
	if err = validateControlRequest(request, badHeader); err == nil {
		t.Fatal("证书 peer 与 payload NodeUID 不同必须拒绝")
	}
	badHeader = header
	badHeader.BootID[0]++
	if err = validateControlRequest(request, badHeader); err == nil {
		t.Fatal("新 boot 不得借用旧 boot 的签名请求")
	}
	bad := request
	bad.Query = &metastore.Query{Kind: metastore.QueryMeta}
	if err = validateControlRequest(bad, header); err == nil {
		t.Fatal("登记签名请求不得夹带 arbitrary query")
	}
}

func TestSecurityControlSignedEvidenceNonceMustMatchRequestNonce(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	header := securityHeader()
	var publicKey [32]byte
	copy(publicKey[:], public)
	claim := securityClaim(header, publicKey)
	instance := claim.Instance
	otherNonce := [16]byte{9}

	t.Run("registration", func(t *testing.T) {
		in := meta.RegisterServiceInput{Claim: claim, Instance: instance, PublicKey: publicKey, ProofNonce: otherNonce}
		in.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes(meta.ClusterUID(header.Scope.ClusterUID), in))
		request := ControlRequest{Kind: ControlRegisterService, Nonce: header.Nonce, Registration: &in}
		if err := request.Validate(header); err == nil {
			t.Fatal("签名有效但登记证明nonce脱离请求nonce应被拒绝")
		}
		in.ProofNonce = header.Nonce
		in.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes(meta.ClusterUID(header.Scope.ClusterUID), in))
		request.Registration = &in
		if err := request.Validate(header); err != nil {
			t.Fatalf("绑定同一nonce的登记证明应通过: %v", err)
		}
	})

	t.Run("install", func(t *testing.T) {
		receipt := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: meta.ClusterUID(header.Scope.ClusterUID), Instance: instance, PublicKey: publicKey,
			SecurityEpoch: 1, SecurityDigest: [32]byte{1}, ReadIndex: 1, AppliedIndex: 1, CommitIndex: 1, Nonce: otherNonce}
		receipt.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(receipt))
		request := ControlRequest{Kind: ControlRecordServiceInstall, Nonce: header.Nonce, Install: &meta.RecordServiceInstallInput{Receipt: receipt}}
		if err := request.Validate(header); err == nil {
			t.Fatal("安装回执签名有效但nonce脱离请求nonce应被拒绝")
		}
		receipt.Nonce = header.Nonce
		receipt.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(receipt))
		request.Install.Receipt = receipt
		if err := request.Validate(header); err != nil {
			t.Fatalf("绑定同一nonce的安装回执应通过: %v", err)
		}
	})

	t.Run("stop", func(t *testing.T) {
		receipt := meta.ServiceStopReceipt{Claim: claim, ClusterUID: meta.ClusterUID(header.Scope.ClusterUID), Instance: instance, PublicKey: publicKey, ReadIndex: 1, Nonce: otherNonce}
		receipt.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(receipt))
		request := ControlRequest{Kind: ControlRecordServiceStop, Nonce: header.Nonce, Stop: &meta.RecordServiceStopInput{Receipt: receipt}}
		if err := request.Validate(header); err == nil {
			t.Fatal("停服回执签名有效但nonce脱离请求nonce应被拒绝")
		}
		receipt.Nonce = header.Nonce
		receipt.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(receipt))
		request.Stop.Receipt = receipt
		if err := request.Validate(header); err != nil {
			t.Fatalf("绑定同一nonce的停服回执应通过: %v", err)
		}
	})

	t.Run("policy observation", func(t *testing.T) {
		observation := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: meta.ClusterUID(header.Scope.ClusterUID), QueueUID: "queue-a", PartitionUID: "partition-a", OwnerGroupUID: "owner-a",
			NodeUID: meta.NodeUID(header.FromNode), BootID: header.BootID, PublicKey: publicKey, ReplicaID: 1, RunID: [16]byte{2}, Term: 1,
			LeaderSession: 1, MetaReadIndex: 1, DefinitionRevision: 1, PolicyDigest: [32]byte{1}}
		observation.Signature = ed25519.Sign(private, meta.PolicyObservationSigningBytes(observation))
		request := ControlRequest{Kind: ControlRecordPolicyObservation, Nonce: header.Nonce, Observation: &meta.RecordPolicyObservationInput{ActionID: "action-a", Observation: observation}}
		if err := request.Validate(header); err == nil {
			t.Fatal("观察签名未绑定header nonce时应拒绝")
		}
		header.Nonce = policyObservationControlNonce(observation)
		request.Nonce = header.Nonce
		if err := request.Validate(header); err != nil {
			t.Fatalf("观察签名派生nonce应与请求/header共同绑定: %v", err)
		}
	})
}

func TestSecurityControlResponseUsesExactTypedResult(t *testing.T) {
	header := securityHeader()
	request := ControlRequest{Kind: ControlRecordServiceInstall, Nonce: header.Nonce}
	response := ControlResponse{Nonce: request.Nonce, BootID: [16]byte{4}, Result: &meta.Result{Code: meta.CodeApplied}}
	if err := validateControlResponse(request, response); err != nil {
		t.Fatalf("安全写响应应为单一 typed result: %v", err)
	}
	response.Proof = &metaraft.ReadProof{}
	if err := validateControlResponse(request, response); err == nil {
		t.Fatal("typed result 不得混入 proof")
	}
}
