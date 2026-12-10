package meta

import (
	"crypto/ed25519"
	"reflect"
	"testing"
)

func serviceStartFixture() (ClusterUID, MetaGroupUID, AdminContext, BeginServiceTakeoverInput, ed25519.PrivateKey) {
	seed := [32]byte{1}
	private := ed25519.NewKeyFromSeed(seed[:])
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	admin := AdminContext{ActionID: "start-1", Principal: "test", Reason: "启动证明测试"}
	in := BeginServiceTakeoverInput{
		NodeUID: "n",
		Start:   ServiceStartProof{Identity: ServiceBootIdentity{NodeUID: "n", BootID: [16]byte{1}}, PublicKey: public, Nonce: [16]byte{2}},
		Receipt: InitReceipt{NodeUID: "n", Revision: 1, Endpoints: EndpointSet{Client: "127.0.0.1:6001", Admin: "127.0.0.1:6002", Raft: "127.0.0.1:7001"}, Binding: CertificateBinding{SAN: "n.test", Fingerprint: [32]byte{4}}, BootID: [16]byte{1}, Nonce: [16]byte{3}, Capacity: 1},
	}
	in.Start.Signature = ed25519.Sign(private, ServiceStartSigningBytes("cluster", "meta", admin, in))
	return "cluster", "meta", admin, in, private
}

func TestServiceStartProofBindsFrozenRequest(t *testing.T) {
	cluster, group, admin, input, _ := serviceStartFixture()
	if err := VerifyServiceStartProof(cluster, group, admin, input); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ServiceStartSigningBytes(cluster, group, admin, input), ServiceStartSigningBytes(cluster, group, admin, input)) {
		t.Fatal("相同冻结输入必须产生相同签名摘要")
	}
	mutations := map[string]func(*BeginServiceTakeoverInput){
		"node":             func(v *BeginServiceTakeoverInput) { v.NodeUID = "other" },
		"expected-epoch":   func(v *BeginServiceTakeoverInput) { v.ExpectedEpoch = 1; v.ExpectedBootID = [16]byte{9} },
		"expected-boot":    func(v *BeginServiceTakeoverInput) { v.ExpectedEpoch = 1; v.ExpectedBootID = [16]byte{9} },
		"start-node":       func(v *BeginServiceTakeoverInput) { v.Start.Identity.NodeUID = "other" },
		"start-boot":       func(v *BeginServiceTakeoverInput) { v.Start.Identity.BootID[0] = 9; v.Receipt.BootID[0] = 9 },
		"start-key":        func(v *BeginServiceTakeoverInput) { v.Start.PublicKey[0] ^= 1 },
		"start-nonce":      func(v *BeginServiceTakeoverInput) { v.Start.Nonce[0] ^= 1 },
		"receipt-node":     func(v *BeginServiceTakeoverInput) { v.Receipt.NodeUID = "other" },
		"receipt-revision": func(v *BeginServiceTakeoverInput) { v.Receipt.Revision++ },
		"receipt-client":   func(v *BeginServiceTakeoverInput) { v.Receipt.Endpoints.Client = "127.0.0.1:6009" },
		"receipt-admin":    func(v *BeginServiceTakeoverInput) { v.Receipt.Endpoints.Admin = "127.0.0.1:6009" },
		"receipt-raft":     func(v *BeginServiceTakeoverInput) { v.Receipt.Endpoints.Raft = "127.0.0.1:7009" },
		"receipt-san":      func(v *BeginServiceTakeoverInput) { v.Receipt.Binding.SAN = "other.test" },
		"receipt-pin":      func(v *BeginServiceTakeoverInput) { v.Receipt.Binding.Fingerprint[0] ^= 1 },
		"receipt-boot":     func(v *BeginServiceTakeoverInput) { v.Receipt.BootID[0] = 9; v.Start.Identity.BootID[0] = 9 },
		"receipt-nonce":    func(v *BeginServiceTakeoverInput) { v.Receipt.Nonce[0] ^= 1 },
		"receipt-capacity": func(v *BeginServiceTakeoverInput) { v.Receipt.Capacity++ },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := input.Clone()
			mutate(&changed)
			if err := VerifyServiceStartProof(cluster, group, admin, changed); err == nil {
				t.Fatal("修改签入字段后仍验证成功")
			}
		})
	}
	for name, verify := range map[string]func() error{
		"cluster": func() error { return VerifyServiceStartProof("other", group, admin, input) },
		"group":   func() error { return VerifyServiceStartProof(cluster, "other", admin, input) },
		"action": func() error {
			changed := admin
			changed.ActionID = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
		"principal": func() error {
			changed := admin
			changed.Principal = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
		"reason": func() error {
			changed := admin
			changed.Reason = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
		"request-id": func() error {
			changed := admin
			changed.RequestID = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
		"source": func() error {
			changed := admin
			changed.Source = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
		"observed-time": func() error {
			changed := admin
			changed.ObservedWallTime = "other"
			return VerifyServiceStartProof(cluster, group, changed, input)
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := verify(); err == nil {
				t.Fatal("跨 scope 或修改完整 Admin 后仍验证成功")
			}
		})
	}
}

func TestServiceStartProofRejectsInvalidShape(t *testing.T) {
	cluster, group, admin, input, _ := serviceStartFixture()
	cases := map[string]func(*BeginServiceTakeoverInput){
		"zero-node":       func(v *BeginServiceTakeoverInput) { v.NodeUID = "" },
		"zero-boot":       func(v *BeginServiceTakeoverInput) { v.Start.Identity.BootID = [16]byte{} },
		"zero-key":        func(v *BeginServiceTakeoverInput) { v.Start.PublicKey = [32]byte{} },
		"zero-nonce":      func(v *BeginServiceTakeoverInput) { v.Start.Nonce = [16]byte{} },
		"signature-short": func(v *BeginServiceTakeoverInput) { v.Start.Signature = make([]byte, 63) },
		"signature-long":  func(v *BeginServiceTakeoverInput) { v.Start.Signature = make([]byte, 65) },
		"receipt-binding": func(v *BeginServiceTakeoverInput) { v.Receipt.Nonce[0] = 0 },
		"expected-pair":   func(v *BeginServiceTakeoverInput) { v.ExpectedEpoch = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			changed := input.Clone()
			mutate(&changed)
			if err := changed.Validate(cluster, group, admin); err == nil {
				t.Fatal("非法启动证明输入被接受")
			}
		})
	}
	if err := input.Validate("", group, admin); err == nil {
		t.Fatal("非法 cluster scope 被接受")
	}
	if err := input.Validate(cluster, "", admin); err == nil {
		t.Fatal("非法 group scope 被接受")
	}
	badAdmin := admin
	badAdmin.ActionID = ""
	if err := input.Validate(cluster, group, badAdmin); err == nil {
		t.Fatal("非法 Admin 被接受")
	}
}

func TestServiceStartCloneIsolation(t *testing.T) {
	_, _, _, input, _ := serviceStartFixture()
	clone := input.Clone()
	clone.Start.Signature[0] ^= 1
	if input.Start.Signature[0] == clone.Start.Signature[0] {
		t.Fatal("Clone 与原输入共享启动签名 slice")
	}
}

func TestServiceStartProofIsDistinctFromRegistrationProof(t *testing.T) {
	cluster, group, admin, input, private := serviceStartFixture()
	registration := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: input.NodeUID, ServiceEpoch: 1, BootID: input.Start.Identity.BootID}, PublicKey: input.Start.PublicKey, ProofNonce: input.Start.Nonce}
	registration.Claim = metaTestServiceClaim(cluster, group, registration.Instance, registration.PublicKey, "claim-register", 1)
	registration.ProofSignature = ed25519.Sign(private, ServiceRegistrationSigningBytes(cluster, registration))
	if err := VerifyServiceRegistrationProof(cluster, registration); err != nil {
		t.Fatal(err)
	}
	wrongStart := input.Clone()
	wrongStart.Start.Signature = append([]byte(nil), registration.ProofSignature...)
	if err := VerifyServiceStartProof(cluster, group, admin, wrongStart); err == nil {
		t.Fatal("registration proof 不能代替完整启动 proof")
	}
	wrongRegistration := registration
	wrongRegistration.ProofSignature = append([]byte(nil), input.Start.Signature...)
	if err := VerifyServiceRegistrationProof(cluster, wrongRegistration); err == nil {
		t.Fatal("启动 proof 不能代替 registration proof")
	}
}
