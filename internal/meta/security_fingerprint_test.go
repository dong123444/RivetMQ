package meta

import "testing"

func TestSecurityFingerprintIncludesRegistrationProof(t *testing.T) {
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{1}, ProofNonce: [16]byte{1}, ProofSignature: make([]byte, 64)}
	in.Claim = metaTestServiceClaim("cluster-a", "meta-a", in.Instance, in.PublicKey, "claim-a", 1)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaTestAdmin("register-proof"), RegisterService: &in}
	a, err := SecurityFingerprint(cmd)
	if err != nil {
		t.Fatal(err)
	}
	in.ProofNonce[0] = 2
	cmd.RegisterService = &in
	b, err := SecurityFingerprint(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("registration nonce 未纳入 fingerprint")
	}
}
