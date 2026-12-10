package meta

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func signedInstallForTest(t *testing.T, epoch uint64, digest [32]byte, read uint64) ServiceInstallReceipt {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	instance := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	var key [32]byte
	copy(key[:], pub)
	claim := ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: instance, PublicKey: key, ActionID: "claim-a", Position: queue.Position{Index: 2}}
	r := ServiceInstallReceipt{Claim: claim, Use: AuthorityManagement, ClusterUID: "cluster-a", Instance: instance, PublicKey: key, SecurityEpoch: epoch, SecurityDigest: digest, ReadIndex: read, AppliedIndex: read, CommitIndex: read, Nonce: [16]byte{1}}
	r.Signature = ed25519.Sign(priv, ServiceInstallSigningBytes(r))
	return r
}

func TestEnforcementRejectsInstallBelowTarget(t *testing.T) {
	digest := [32]byte{7}
	receipt := signedInstallForTest(t, 4, digest, 20)
	workflow := EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 5, SecurityDigest: [32]byte{8}, CommitPosition: queue.Position{Index: 18}, Targets: []EnforcementTarget{managementOnlyEnforcementTarget(receipt)}}
	if err := workflow.Validate(); err == nil {
		t.Fatal("必须拒绝低于 enforcement target 的安装 epoch")
	}
}

func TestEnforcementRejectsInstallBeforeCommitPosition(t *testing.T) {
	digest := [32]byte{7}
	receipt := signedInstallForTest(t, 5, digest, 17)
	workflow := EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 5, SecurityDigest: digest, CommitPosition: queue.Position{Index: 18}, Targets: []EnforcementTarget{managementOnlyEnforcementTarget(receipt)}}
	if err := workflow.Validate(); err == nil {
		t.Fatal("必须拒绝 read index 早于安全变更提交位置的安装")
	}
}

func TestEnforcementRequiresDigestMatchAtTargetEpoch(t *testing.T) {
	receipt := signedInstallForTest(t, 5, [32]byte{6}, 20)
	workflow := EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 5, SecurityDigest: [32]byte{7}, CommitPosition: queue.Position{Index: 18}, Targets: []EnforcementTarget{managementOnlyEnforcementTarget(receipt)}}
	if err := workflow.Validate(); err == nil {
		t.Fatal("同 epoch 安装 digest 必须等于 enforcement digest")
	}
}

func TestEnforcementManagementCannotCompleteDataUse(t *testing.T) {
	digest := [32]byte{7}
	receipt := signedInstallForTest(t, 5, digest, 20)
	target := EnforcementTarget{Instance: receipt.Instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{receipt}}
	if target.Installation(AuthorityManagement) == nil || target.Installation(AuthorityData) != nil || target.InstallationComplete() {
		t.Fatal("Installation或InstallationComplete未按用途分别判断")
	}
	workflow := EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 5, SecurityDigest: digest, CommitPosition: queue.Position{Index: 18}, Targets: []EnforcementTarget{target}}
	if status := workflow.Status(); status != WorkflowPending {
		t.Fatalf("管理安装回执不能完成同时要求DATA的enforcement: status=%s", status)
	}
	if missing := workflow.MissingInstances(); len(missing) != 1 || missing[0] != receipt.Instance {
		t.Fatalf("缺少DATA安装的实例必须保留在missing集合: %v", missing)
	}
}

func TestEnforcementInvalidRequiredUseCannotComplete(t *testing.T) {
	for _, required := range []uint8{0, uint8(AuthorityData), 4, 5} {
		t.Run(string(rune('0'+required)), func(t *testing.T) {
			target := EnforcementTarget{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, RequiredUse: required, GrantSetDigest: [32]byte{1}}
			workflow := enforcementRecordForTest(target)
			if target.InstallationComplete() || workflow.Status() != WorkflowPending || len(workflow.MissingInstances()) != 1 {
				t.Fatalf("非法RequiredUse不能误判为完成: required=%d status=%s missing=%v", required, workflow.Status(), workflow.MissingInstances())
			}
		})
	}
}

func TestEnforcementManagementAndDataInstallationsAreIndependent(t *testing.T) {
	management, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	for _, first := range []ServiceInstallReceipt{management, data} {
		target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{first}}
		workflow := enforcementRecordForTest(target)
		if workflow.Status() != WorkflowPending || len(workflow.MissingInstances()) != 1 {
			t.Fatalf("单用途安装不应覆盖另一用途: firstUse=%d status=%s missing=%v", first.Use, workflow.Status(), workflow.MissingInstances())
		}
		target.InstalledByUse = []ServiceInstallReceipt{management, data}
		workflow = enforcementRecordForTest(target)
		if err := workflow.Validate(); err != nil || !target.InstallationComplete() || workflow.Status() != WorkflowEnforced || len(workflow.MissingInstances()) != 0 {
			t.Fatalf("两种用途均安装后应完成 enforcement: status=%s missing=%v err=%v", workflow.Status(), workflow.MissingInstances(), err)
		}
	}
}

func TestEnforcementRejectsDuplicateUnknownUseAndMismatchedClaim(t *testing.T) {
	management, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	unknown := signInstallForEnforcementTest(t, AuthorityUse(4), management.Claim, enforcementTestPrivateKey(), 5, [32]byte{8}, 20)
	otherClaim := management.Claim
	otherClaim.ActionID = "other-claim"
	mismatched := signInstallForEnforcementTest(t, AuthorityData, otherClaim, enforcementTestPrivateKey(), 5, [32]byte{8}, 20)
	for name, receipts := range map[string][]ServiceInstallReceipt{
		"duplicate use":                          {management, management},
		"unknown use":                            {management, unknown},
		"cross use claim":                        {management, mismatched},
		"data without matching management claim": {data, mismatched},
	} {
		t.Run(name, func(t *testing.T) {
			target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: receipts}
			if err := target.Validate(); err == nil {
				t.Fatal("用途重复、未知或跨用途claim不一致的安装集合被接受")
			}
		})
	}
}

func TestEnforcementStopAndCloneCoverAllUseReceipts(t *testing.T) {
	management, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{management, data}}
	clone := target.Clone()
	target.InstalledByUse[0].Signature[0] = 0
	if clone.InstalledByUse[0].Signature[0] == 0 {
		t.Fatal("EnforcementTarget.Clone 与 InstalledByUse 签名共享底层切片")
	}
	returned := clone.Installation(AuthorityManagement)
	returned.Signature[0] = 0
	if clone.InstalledByUse[0].Signature[0] == 0 {
		t.Fatal("Installation 返回值修改影响了目标内部签名")
	}
	stop := signedStopForEnforcementTest(t, management.Claim, enforcementTestPrivateKey(), 22)
	stoppedTarget := clone.Clone()
	stoppedTarget.Stopped = &stop
	if err := stoppedTarget.Validate(); err == nil {
		t.Fatal("停服目标不能同时保留逐用途安装回执")
	}
}

func TestServiceInstanceLessOrdersEpochBeforeBoot(t *testing.T) {
	older := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{2}}
	newer := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 2, BootID: [16]byte{1}}
	if !serviceInstanceLess(older, newer) || serviceInstanceLess(newer, older) {
		t.Fatalf("相同Node的ServiceEpoch应先于BootID排序: older<newer=%v newer<older=%v", serviceInstanceLess(older, newer), serviceInstanceLess(newer, older))
	}
}

func enforcementRecordForTest(target EnforcementTarget) EnforcementRecord {
	return EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 5, SecurityDigest: [32]byte{8}, CommitPosition: queue.Position{Index: 18}, Targets: []EnforcementTarget{target}}
}

func managementOnlyEnforcementTarget(receipt ServiceInstallReceipt) EnforcementTarget {
	return EnforcementTarget{Instance: receipt.Instance, RequiredUse: uint8(AuthorityManagement), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{receipt}}
}

func signedInstallPairForTest(t *testing.T, epoch uint64, digest [32]byte, read uint64) (ServiceInstallReceipt, ServiceInstallReceipt, ServiceInstanceID) {
	t.Helper()
	priv := enforcementTestPrivateKey()
	pub := priv.Public().(ed25519.PublicKey)
	instance := ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}
	var key [32]byte
	copy(key[:], pub)
	claim := ServiceClaim{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", Instance: instance, PublicKey: key, ActionID: "claim-a", Position: queue.Position{Index: 2}}
	management := signInstallForEnforcementTest(t, AuthorityManagement, claim, priv, epoch, digest, read)
	data := signInstallForEnforcementTest(t, AuthorityData, claim, priv, epoch, digest, read+1)
	return management, data, instance
}

func signInstallForEnforcementTest(t *testing.T, use AuthorityUse, claim ServiceClaim, priv ed25519.PrivateKey, epoch uint64, digest [32]byte, read uint64) ServiceInstallReceipt {
	t.Helper()
	receipt := ServiceInstallReceipt{Claim: claim, Use: use, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, SecurityEpoch: epoch, SecurityDigest: digest, ReadIndex: read, AppliedIndex: read, CommitIndex: read, Nonce: [16]byte{1}}
	receipt.Signature = ed25519.Sign(priv, ServiceInstallSigningBytes(receipt))
	return receipt
}

func enforcementTestPrivateKey() ed25519.PrivateKey {
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 41
	return ed25519.NewKeyFromSeed(seed)
}

func signedStopForEnforcementTest(t *testing.T, claim ServiceClaim, priv ed25519.PrivateKey, read uint64) ServiceStopReceipt {
	t.Helper()
	stop := ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: read, Nonce: [16]byte{2}}
	stop.Signature = ed25519.Sign(priv, ServiceStopSigningBytes(stop))
	return stop
}
