package meta

import "testing"

func TestRegisterServiceCommandRequiresStablePossessionProof(t *testing.T) {
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{1}, ProofNonce: [16]byte{1}, ProofSignature: make([]byte, 64)}
	in.Claim = metaTestServiceClaim("cluster-a", "meta-a", in.Instance, in.PublicKey, "claim-a", 1)
	cmd := Command{Kind: CmdRegisterService, ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Admin: metaTestAdmin("register"), RegisterService: &in}
	if err := cmd.Validate(); err != nil {
		t.Fatalf("完整输入应能进入 reducer 验签: %v", err)
	}
	copy := cmd.Clone()
	copy.RegisterService.ProofSignature[0] = 1
	if cmd.RegisterService.ProofSignature[0] != 0 {
		t.Fatal("command clone 未复制 possession signature")
	}
	in.ProofNonce = [16]byte{}
	cmd.RegisterService = &in
	if err := cmd.Validate(); err == nil {
		t.Fatal("零 nonce 必须拒绝")
	}
}
