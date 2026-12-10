package auth

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestSnapshotCloneDoesNotShareSlices(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	clone := proof.Snapshot.Clone()
	clone.Credentials[0].Roles[0] = "mutated"
	clone.Resources[0].OwnerGroups[0] = "mutated"
	clone.Resources[0].Bindings[0].PartitionUID = "mutated"
	if proof.Snapshot.Credentials[0].Roles[0] == "mutated" || proof.Snapshot.Resources[0].OwnerGroups[0] == "mutated" || proof.Snapshot.Resources[0].Bindings[0].PartitionUID == "mutated" {
		t.Fatal("snapshot clone shares mutable nested slices")
	}
}

func snapshotIdentity() InstanceIdentity {
	var identity InstanceIdentity
	identity.ClusterUID = "cluster-a"
	identity.MetaGroupUID = "meta-a"
	identity.Instance.NodeUID = "node-a"
	identity.Instance.ServiceEpoch = 1
	identity.Instance.BootID[0] = 1
	identity.PublicKey[0] = 2
	identity.Use = meta.AuthorityData
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "claim", Position: queue.Position{Index: 1}}
	return identity
}

func TestSnapshotRejectsIncompleteOrInconsistentBindings(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	identity := snapshotIdentity()
	valid := proof.Snapshot
	if err := valid.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Fatalf("fixture snapshot invalid: %v", err)
	}
	tests := map[string]func(*Snapshot){
		"credential epoch ahead": func(s *Snapshot) {
			s.Credentials[0].SecurityEpoch++
			s.Security.Digest, _ = meta.SecurityContentDigest(s.Credentials, s.Roles)
		},
		"cross cluster grant": func(s *Snapshot) {
			s.Roles[0].Grants[0].Resource.ClusterUID = "cluster-other"
			s.Security.Digest, _ = meta.SecurityContentDigest(s.Credentials, s.Roles)
		},
		"missing owner binding":         func(s *Snapshot) { s.Resources[0].OwnerGroups = nil },
		"unknown queue mode":            func(s *Snapshot) { s.Resources[0].Mode = "UNKNOWN" },
		"zero lifecycle epoch":          func(s *Snapshot) { s.Resources[0].LifecycleEpoch = 0 },
		"tombstone disagrees with mode": func(s *Snapshot) { s.Resources[0].Tombstone = true },
		"wrong queue set":               func(s *Snapshot) { s.Resources[0].QueueUID = "queue-other" },
		"invalid owner group":           func(s *Snapshot) { s.Resources[0].OwnerGroups[0] = " owner-a" },
		"registration key mismatch":     func(s *Snapshot) { s.Instance.PublicKey[0] = 3 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			candidate := valid.Clone()
			mutate(&candidate)
			if err := candidate.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err == nil {
				t.Fatal("inconsistent authority snapshot accepted")
			}
		})
	}
}

func TestSnapshotExplicitAbsenceAndTombstoneAreRepresentable(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	identity := snapshotIdentity()
	missing := proof.Snapshot.Clone()
	missing.Resources[0] = AuthResource{QueueUID: "queue-a"}
	if err := missing.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Fatalf("explicit absence must be representable: %v", err)
	}
	tombstone := proof.Snapshot.Clone()
	tombstone.Resources[0] = AuthResource{QueueUID: "queue-a", LifecycleEpoch: 2, Mode: queue.ModeDeleted, Tombstone: true}
	if err := tombstone.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Fatalf("explicit tombstone must be representable: %v", err)
	}
}

func TestSnapshotRejectsStoppedSameBootInstance(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	identity := snapshotIdentity()
	signer, err := NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	identity.PublicKey = signer.PublicKey()
	proof.Snapshot.Instance.PublicKey = identity.PublicKey
	receipt, err := signer.SignStop(meta.ServiceStopReceipt{ClusterUID: identity.ClusterUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ReadIndex: 2, Nonce: [16]byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	proof.Snapshot.Instance.Stop = &receipt
	if err := proof.Snapshot.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err == nil {
		t.Fatal("已停服的同一 boot 实例不得重新安装并开放服务")
	}
}

func TestSnapshotBindsEachOwnerGroupToCanonicalPartition(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	identity := snapshotIdentity()
	valid := proof.Snapshot.Clone()
	if err := valid.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Fatalf("fixture bindings invalid: %v", err)
	}
	for name, mutate := range map[string]func(*AuthResource){
		"binding missing":   func(r *AuthResource) { r.Bindings = nil },
		"owner mismatch":    func(r *AuthResource) { r.Bindings[0].OwnerGroupUID = "owner-b" },
		"partition missing": func(r *AuthResource) { r.Bindings[0].PartitionUID = "" },
		"duplicate partition": func(r *AuthResource) {
			r.OwnerGroups = []queue.OwnerGroupUID{"owner-a", "owner-b"}
			r.Bindings = []OwnerBinding{{PartitionUID: "part-a", OwnerGroupUID: "owner-a"}, {PartitionUID: "part-a", OwnerGroupUID: "owner-b"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := valid.Clone()
			mutate(&candidate.Resources[0])
			if err := candidate.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err == nil {
				t.Fatal("不完整或非规范 owner binding 被接受")
			}
		})
	}
	before, err := valid.ResourceDigest()
	if err != nil {
		t.Fatal(err)
	}
	changed := valid.Clone()
	changed.Resources[0].Bindings[0].PartitionUID = "part-b"
	after, err := changed.ResourceDigest()
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("resource digest 未绑定 partition→owner 映射")
	}
}

func TestSnapshotRejectsAggregateEncodingOverEightMiB(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	const resourceCount = 1024
	const ownerCount = 64
	owners := make([]queue.OwnerGroupUID, ownerCount)
	partitions := make([]queue.PartitionUID, ownerCount)
	for i := 0; i < ownerCount; i++ {
		suffix := fmt.Sprintf("%012d", i)
		owners[i] = queue.OwnerGroupUID(strings.Repeat("o", 116) + suffix)
		partitions[i] = queue.PartitionUID(strings.Repeat("p", 116) + suffix)
	}
	resources := make([]AuthResource, resourceCount)
	requested := make([]queue.QueueUID, resourceCount)
	for i := range resources {
		requested[i] = queue.QueueUID(fmt.Sprintf("queue-%04d", i))
		bindings := make([]OwnerBinding, ownerCount)
		for j := range bindings {
			bindings[j] = OwnerBinding{PartitionUID: partitions[j], OwnerGroupUID: owners[j]}
		}
		resources[i] = AuthResource{QueueUID: requested[i], Found: true, LifecycleEpoch: 1, Mode: queue.ModeActive, OwnerGroups: append([]queue.OwnerGroupUID(nil), owners...), Bindings: bindings}
	}
	snapshot := proof.Snapshot.Clone()
	snapshot.Resources = resources
	if err := snapshot.Validate(snapshotIdentity(), requested, resourceCount); err == nil {
		t.Fatal("序列化后超过 8 MiB 的完整 authority snapshot 必须拒绝")
	}
}

func TestSnapshotCurrentServiceSessionBinding(t *testing.T) {
	now := time.Unix(1, 0)
	_, _, proof, _ := gateFixture(t, &now, false)
	snapshot := proof.Snapshot.Clone()
	snapshot.Resources = nil
	snapshot.ServiceSession = nil
	identity := snapshotIdentity()
	identity.RequireServiceSession = true
	if err := snapshot.Validate(identity, nil, 1024); err == nil {
		t.Error("D身份不得接受缺失当前会话的快照")
	}
	session := meta.ServiceSessionRecord{ClusterUID: snapshot.ClusterUID, NodeUID: snapshot.Instance.ID.NodeUID, Epoch: 1, Instance: snapshot.Instance.ID, PublicKey: snapshot.Instance.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: "claim", ClaimPosition: queue.Position{Index: 1}}
	project := func(record meta.ServiceSessionRecord) Snapshot {
		out := snapshot.Clone()
		out.ServiceSession = &record
		return out
	}
	valid := project(session)
	clone := valid.Clone()
	clone.ServiceSession.ClaimActionID = "changed"
	if valid.ServiceSession.ClaimActionID != "claim" {
		t.Fatal("会话clone共享指针")
	}
	if err := valid.Validate(identity, nil, 1024); err != nil {
		t.Fatalf("当前空资源会话无效: %v", err)
	}
	invalid := session
	invalid.PublicKey[0]++
	if err := project(invalid).Validate(identity, nil, 1024); err == nil {
		t.Error("错误会话公钥被接受")
	}
	valid.Resources = proof.Snapshot.Resources
	if err := valid.Validate(identity, []queue.QueueUID{"queue-a"}, 1024); err != nil {
		t.Error("完整claim绑定的用途投影应允许权威资源集合", err)
	}
}

func TestSnapshotDataGrantValidationAndBudget(t *testing.T) {
	now := time.Unix(100, 0)
	_, _, proof, _, _ := dataExecutionFixture(t, now)
	identity := snapshotIdentity()
	for _, test := range []struct {
		name   string
		change func(*Snapshot)
	}{
		{"foreign-claim", func(s *Snapshot) { s.DataGrant.Claim.ActionID = "foreign" }},
		{"bad-digest", func(s *Snapshot) { s.DataGrant.Digest[0] ^= 1 }},
		{"future-security", func(s *Snapshot) { s.DataGrant.SecurityEpoch++ }},
		{"wrong-security-digest", func(s *Snapshot) { s.DataGrant.SecurityDigest[0] ^= 1 }},
		{"registration-not-after-claim", func(s *Snapshot) { s.Instance.RegisteredPosition = s.Claim.Position }},
		{"before-registration", func(s *Snapshot) { s.Instance.RegisteredPosition = s.DataGrant.Position }},
		{"missing-resource", func(s *Snapshot) { s.Resources = nil }},
		{"wrong-lifecycle", func(s *Snapshot) { s.Resources[0].LifecycleEpoch++ }},
		{"wrong-owner-binding", func(s *Snapshot) { s.Resources[0].Bindings[0].PartitionUID = "other" }},
		{"creating", func(s *Snapshot) { s.Resources[0].Mode = queue.ModeCreating }},
		{"deleted", func(s *Snapshot) { s.Resources[0].Mode = queue.ModeDeleted; s.Resources[0].Tombstone = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := proof.Snapshot.Clone()
			test.change(&s)
			if test.name != "bad-digest" {
				var err error
				s.DataGrant.Digest, err = meta.ServiceDataGrantDigest(*s.DataGrant)
				if err != nil {
					t.Fatal("反例授权必须先自洽", err)
				}
			}
			if err := s.Validate(identity, []queue.QueueUID{"queue-a"}, MaxAuthorityResources); err == nil {
				t.Fatal("无效DATA投影被接受")
			}
		})
	}
	s := proof.Snapshot.Clone()
	base := s.DataGrant.Targets[0]
	s.DataGrant.Targets = make([]queue.ServiceTarget, MaxAuthorityResources)
	s.Resources[0].Bindings = make([]OwnerBinding, MaxAuthorityResources)
	for i := range s.DataGrant.Targets {
		target := base
		target.PartitionUID = queue.PartitionUID(fmt.Sprintf("part-%04d", i))
		s.DataGrant.Targets[i] = target
		s.Resources[0].Bindings[i] = OwnerBinding{PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID}
	}
	var boundErr error
	s.DataGrant.Digest, boundErr = meta.ServiceDataGrantDigest(*s.DataGrant)
	if boundErr != nil {
		t.Fatal(boundErr)
	}
	if err := s.Validate(identity, []queue.QueueUID{"queue-a"}, MaxAuthorityResources); err != nil {
		t.Fatal("1024个规范完整目标被拒绝", err)
	}
	s = proof.Snapshot.Clone()
	s.DataGrant.Targets = make([]queue.ServiceTarget, MaxAuthorityResources+1)
	if err := s.ValidateBudget(nil, DefaultLimits()); err == nil {
		t.Fatal("DATA目标数未在复制前限界")
	}
	if _, err := s.ResourceDigest(); err == nil {
		t.Fatal("超量DATA目标进入摘要计算")
	}
	s = proof.Snapshot.Clone()
	s.DataGrant.ActionID = meta.ActionID(strings.Repeat("<&", MaxAuthorityBytes/3))
	if err := s.ValidateBudget(nil, DefaultLimits()); err == nil {
		t.Fatal("DATA grant文本未纳入8MiB预检")
	}
	// 历史grant允许被较新安全快照继续约束，不能要求每次凭据轮换都再授目标。
	s = proof.Snapshot.Clone()
	s.Security.Epoch++
	s.Credentials[0].SecurityEpoch = s.Security.Epoch
	var err error
	s.Security.Digest, err = s.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Validate(identity, []queue.QueueUID{"queue-a"}, MaxAuthorityResources); err != nil {
		t.Fatal("当前安全快照错误撤销历史有效grant", err)
	}
}

func TestSnapshotDataGrantDigestCloneAndReadIndexBinding(t *testing.T) {
	now := time.Unix(100, 0)
	gate, request, proof, _, _ := dataExecutionFixture(t, now)
	clone := proof.Snapshot.Clone()
	clone.DataGrant.Targets[0].PlacementEpoch++
	if clone.DataGrant == proof.Snapshot.DataGrant || clone.DataGrant.Targets[0] == proof.Snapshot.DataGrant.Targets[0] {
		t.Fatal("DATA投影clone共享目标")
	}
	old, err := proof.Snapshot.ResourceDigest()
	if err != nil {
		t.Fatal(err)
	}
	next, err := clone.ResourceDigest()
	if err != nil || old == next {
		t.Fatal("资源摘要没有绑定grant内容", err)
	}
	proof.Snapshot.DataGrant.Position.Index = proof.ReadIndex + 1
	proof.Snapshot.DataGrant.Digest, err = meta.ServiceDataGrantDigest(*proof.Snapshot.DataGrant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gate.Install(request, proof); err == nil {
		t.Fatal("读取屏障之前尚未提交的grant被安装")
	}
}
