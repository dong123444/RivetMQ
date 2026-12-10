package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestServiceRegistrationProofBindsBootClusterAndKey(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	in := RegisterServiceInput{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, ProofNonce: [16]byte{2}}
	copy(in.PublicKey[:], pub)
	in.Claim = ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: in.Instance, PublicKey: in.PublicKey, ActionID: "claim-a", Position: queue.Position{Index: 2}}
	// 该单元测试只验证持钥证明的签名边界，不经过Reducer当前claim检查。
	in.ProofSignature = ed25519.Sign(priv, ServiceRegistrationSigningBytes("cluster-a", in))
	if err := VerifyServiceRegistrationProof("cluster-a", in); err != nil {
		t.Fatal(err)
	}
	if err := VerifyServiceRegistrationProof("cluster-b", in); err == nil {
		t.Fatal("跨集群 proof 被接受")
	}
	in.Instance.BootID[0] = 3
	if err := VerifyServiceRegistrationProof("cluster-a", in); err == nil {
		t.Fatal("跨 boot proof 被接受")
	}
}

func TestServiceInstanceKeepsIndependentUseInstallations(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	var public [32]byte
	copy(public[:], key.Public().(ed25519.PublicKey))
	id := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	claim := ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: id, PublicKey: public, ActionID: "claim", Position: queue.Position{Index: 1}}
	install := func(use AuthorityUse, read uint64) ServiceInstallReceipt {
		r := ServiceInstallReceipt{Claim: claim, Use: use, ClusterUID: claim.ClusterUID, Instance: id, PublicKey: public, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, ReadIndex: read, AppliedIndex: read, CommitIndex: read, Nonce: [16]byte{byte(use)}}
		r.Signature = ed25519.Sign(key, ServiceInstallSigningBytes(r))
		return r
	}
	management, data := install(AuthorityManagement, 5), install(AuthorityData, 3)
	raw, err := json.Marshal(map[string]any{"ClusterUID": claim.ClusterUID, "ID": id, "PublicKey": public, "RegisteredPosition": queue.Position{Index: 2}, "ManagementInstall": management, "DataInstall": data})
	if err != nil {
		t.Fatal(err)
	}
	var record ServiceInstanceRecord
	if err = json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	if err = record.Validate(); err != nil {
		t.Fatal(err)
	}
	clone := record.Clone()
	clone.ManagementInstall.Signature[0] ^= 1
	clone.DataInstall.Signature[0] ^= 1
	if reflect.DeepEqual(clone.ManagementInstall.Signature, record.ManagementInstall.Signature) || reflect.DeepEqual(clone.DataInstall.Signature, record.DataInstall.Signature) {
		t.Fatal("双槽clone共享签名")
	}
	clone = record.Clone()
	swapped := record.Clone()
	swapped.ManagementInstall = record.DataInstall
	if swapped.Validate() == nil {
		t.Fatal("DATA回执放进MGMT槽仍有效")
	}

	v := reflect.ValueOf(clone)
	for _, name := range []string{"ManagementInstall", "DataInstall"} {
		field := v.FieldByName(name)
		if !field.IsValid() || field.IsNil() {
			t.Fatal("服务实例没有保留独立用途安装", name)
		}
	}
}
