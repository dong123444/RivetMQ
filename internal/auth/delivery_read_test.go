package auth

import (
	"context"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func deliveryReadFixture(t *testing.T, now *time.Time) (*Gate, Session) {
	t.Helper()
	gate, request, proof, raw := gateFixture(t, now, false)
	proof.Snapshot.Roles[0].Grants = []meta.Grant{{
		Permission: meta.PermissionQueueConsume,
		Resource:   meta.Resource{Kind: meta.ResourceQueue, ClusterUID: proof.Snapshot.ClusterUID, QueueUID: "queue-a"},
	}}
	digest, err := meta.SecurityContentDigest(proof.Snapshot.Credentials, proof.Snapshot.Roles)
	if err != nil {
		t.Fatal(err)
	}
	proof.Snapshot.Security.Digest = digest
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return gate, session
}

func refreshDeliveryReadProof(t *testing.T, gate *Gate, mutate func(*Snapshot)) {
	t.Helper()
	gate.mu.Lock()
	old := gate.installed
	snapshot := old.snapshot.Clone()
	readIndex, term := old.read+1, old.term
	gate.mu.Unlock()
	request, err := gate.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	mutate(&snapshot)
	digest, err := meta.SecurityContentDigest(snapshot.Credentials, snapshot.Roles)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Security.Digest = digest
	proof := AuthorityProof{Claim: gate.identity.Claim, Use: gate.identity.Use,
		RequestID:    request.id,
		ClusterUID:   gate.identity.ClusterUID,
		MetaGroupUID: gate.identity.MetaGroupUID,
		ReplicaID:    1,
		RunID:        [16]byte{2},
		ReadIndex:    readIndex,
		ObservedTerm: term,
		CommitIndex:  readIndex,
		AppliedIndex: readIndex,
		Snapshot:     snapshot,
	}
	if _, err := gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
}

func TestDeliveryReadReleaseAcceptsConsumeGrant(t *testing.T) {
	now := time.Unix(300, 0)
	gate, session := deliveryReadFixture(t, &now)
	request := DeliveryReadRequest("queue-a", "part-a", "owner-a", 1)
	called := false
	err := gate.Release(session, request, func() error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("真实 consume 授权的只读 Release 应成功: %v", err)
	}
	if !called {
		t.Fatal("通过授权后应释放已准备好的只读结果")
	}
}

func TestDeliveryReadInspectCannotReplaceConsume(t *testing.T) {
	now := time.Unix(310, 0)
	gate, session := deliveryReadFixture(t, &now)
	request := DeliveryReadRequest("queue-a", "part-a", "owner-a", 1)
	request.Permission = Permission(meta.PermissionQueueInspect)
	called := false
	err := gate.Release(session, request, func() error {
		called = true
		return nil
	})
	if err != ErrPermissionDenied {
		t.Fatalf("inspect 不得替代 consume，got %v", err)
	}
	if called {
		t.Fatal("inspect 被拒绝时不得释放结果")
	}
}

func TestDeliveryReadAdmitRejectsWriteCallback(t *testing.T) {
	now := time.Unix(320, 0)
	gate, session := deliveryReadFixture(t, &now)
	request := DeliveryReadRequest("queue-a", "part-a", "owner-a", 1)
	called := false
	err := gate.Admit(session, Admission{
		Scope:          request.Scope,
		QueueUID:       request.QueueUIDs[0],
		PartitionUID:   request.PartitionUID,
		OwnerGroupUID:  request.OwnerGroupUID,
		LifecycleEpoch: request.LifecycleEpoch,
		Permission:     request.Permission,
	}, func() error {
		called = true
		return nil
	})
	if err == nil {
		t.Fatal("ScopeDelivery 不得进入写入接纳")
	}
	if called {
		t.Fatal("ScopeDelivery 不得触发写 callback")
	}
}

func TestDeliveryReadRequiresExactResourceBinding(t *testing.T) {
	now := time.Unix(330, 0)
	gate, session := deliveryReadFixture(t, &now)
	base := DeliveryReadRequest("queue-a", "part-a", "owner-a", 1)
	cases := []struct {
		name   string
		mutate func(*ResourceRequest)
	}{
		{name: "foreign partition", mutate: func(r *ResourceRequest) { r.PartitionUID = "part-b" }},
		{name: "foreign owner", mutate: func(r *ResourceRequest) { r.OwnerGroupUID = "owner-b" }},
		{name: "wrong lifecycle epoch", mutate: func(r *ResourceRequest) { r.LifecycleEpoch++ }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := base
			request.QueueUIDs = append([]queue.QueueUID(nil), base.QueueUIDs...)
			tc.mutate(&request)
			called := false
			err := gate.Release(session, request, func() error {
				called = true
				return nil
			})
			if err != ErrPermissionDenied {
				t.Fatalf("错误资源绑定应拒绝，got %v", err)
			}
			if called {
				t.Fatal("错误资源绑定不得释放结果")
			}
		})
	}
}

func TestDeliveryReadRequiresKnownResource(t *testing.T) {
	now := time.Unix(335, 0)
	gate, session := deliveryReadFixture(t, &now)
	request := DeliveryReadRequest("queue-missing", "part-a", "owner-a", 1)
	err := gate.Release(session, request, func() error { return nil })
	if err != ErrAuthorityUnavailable {
		t.Fatalf("缺少 authority resource 时应返回不可用，got %v", err)
	}
}

func TestDeliveryReadReleaseRejectsInvalidScopeShape(t *testing.T) {
	now := time.Unix(340, 0)
	gate, session := deliveryReadFixture(t, &now)
	cases := []struct {
		name   string
		mutate func(*ResourceRequest)
	}{
		{name: "operation", mutate: func(r *ResourceRequest) { r.Operation = queue.CmdACK }},
		{name: "multiple queues", mutate: func(r *ResourceRequest) { r.QueueUIDs = append(r.QueueUIDs, "queue-b") }},
		{name: "cluster scope", mutate: func(r *ResourceRequest) { r.Cluster = true }},
		{name: "wrong permission", mutate: func(r *ResourceRequest) { r.Permission = Permission(meta.PermissionQueueInspect) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := DeliveryReadRequest("queue-a", "part-a", "owner-a", 1)
			tc.mutate(&request)
			called := false
			err := gate.Release(session, request, func() error {
				called = true
				return nil
			})
			if err != ErrPermissionDenied {
				t.Fatalf("非法只读 scope 应拒绝，got %v", err)
			}
			if called {
				t.Fatal("非法只读 scope 不得释放结果")
			}
		})
	}
}

func TestDeliveryReadReleaseChecksCurrentAuthorityAndLifecycle(t *testing.T) {
	t.Run("expired TTL", func(t *testing.T) {
		now := time.Unix(350, 0)
		gate, session := deliveryReadFixture(t, &now)
		now = now.Add(DefaultLimits().TTL)
		err := gate.Release(session, DeliveryReadRequest("queue-a", "part-a", "owner-a", 1), func() error { return nil })
		if err != ErrAuthorityUnavailable {
			t.Fatalf("过期 proof 应不可用，got %v", err)
		}
	})
	t.Run("revoked credential and epoch", func(t *testing.T) {
		now := time.Unix(360, 0)
		gate, session := deliveryReadFixture(t, &now)
		refreshDeliveryReadProof(t, gate, func(snapshot *Snapshot) {
			snapshot.Security.Epoch++
			snapshot.Credentials[0].SecurityEpoch = snapshot.Security.Epoch
			snapshot.Credentials[0].Status = meta.CredentialRevoked
		})
		err := gate.Release(session, DeliveryReadRequest("queue-a", "part-a", "owner-a", 1), func() error { return nil })
		if err != ErrUnauthenticated {
			t.Fatalf("撤销后的 key 应不可用，got %v", err)
		}
	})
	t.Run("sealed gate", func(t *testing.T) {
		now := time.Unix(370, 0)
		gate, session := deliveryReadFixture(t, &now)
		if _, err := gate.Seal(context.Background()); err != nil {
			t.Fatal(err)
		}
		err := gate.Release(session, DeliveryReadRequest("queue-a", "part-a", "owner-a", 1), func() error { return nil })
		if err != ErrServiceSealed {
			t.Fatalf("sealed gate 应拒绝释放，got %v", err)
		}
	})
	t.Run("deleted tombstone", func(t *testing.T) {
		now := time.Unix(380, 0)
		gate, session := deliveryReadFixture(t, &now)
		refreshDeliveryReadProof(t, gate, func(snapshot *Snapshot) {
			snapshot.Resources[0].LifecycleEpoch++
			snapshot.Resources[0].Mode = queue.ModeDeleted
			snapshot.Resources[0].Tombstone = true
		})
		err := gate.Release(session, DeliveryReadRequest("queue-a", "part-a", "owner-a", 2), func() error { return nil })
		if err != ErrPermissionDenied {
			t.Fatalf("deleted tombstone 不应开放消费只读查询，got %v", err)
		}
	})
}

func TestDeliveryReadReleaseAllowsPausedQueueModes(t *testing.T) {
	for _, mode := range []queue.QueueMode{queue.ModePausedPublish, queue.ModePausedClaim, queue.ModePausedAll, queue.ModeDraining} {
		t.Run(string(mode), func(t *testing.T) {
			now := time.Unix(390, 0)
			gate, session := deliveryReadFixture(t, &now)
			refreshDeliveryReadProof(t, gate, func(snapshot *Snapshot) {
				snapshot.Resources[0].Mode = mode
			})
			err := gate.Release(session, DeliveryReadRequest("queue-a", "part-a", "owner-a", 1), func() error { return nil })
			if err != nil {
				t.Fatalf("只读查询应允许队列模式 %s: %v", mode, err)
			}
		})
	}
}
