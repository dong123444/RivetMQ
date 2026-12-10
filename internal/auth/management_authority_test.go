package auth

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func authorityGateFixture(t *testing.T, now *time.Time, use meta.AuthorityUse) (*Gate, ManagementBootBinding, ProofRequest, AuthorityProof, string) {
	t.Helper()
	old, _, proof, raw := gateFixture(t, now, false)
	i := old.identity
	i.Claim = meta.ServiceClaim{ClusterUID: i.ClusterUID, MetaGroupUID: i.MetaGroupUID, Instance: i.Instance, PublicKey: i.PublicKey, ActionID: "claim", Position: queue.Position{Index: 1}}
	i.Use = use
	g, err := NewGate(i, DefaultLimits(), func() time.Time { return *now })
	if err != nil {
		t.Fatal(err)
	}
	r, err := g.BeginProof([]queue.QueueUID{"queue-a"})
	if err != nil {
		t.Fatal(err)
	}
	proof.RequestID, proof.Claim, proof.Use = r.ID(), i.Claim, use
	proof.Snapshot.Claim, proof.Snapshot.Use = i.Claim, use
	proof.Snapshot.ServiceSession = &meta.ServiceSessionRecord{ClusterUID: i.ClusterUID, NodeUID: i.Instance.NodeUID, Epoch: i.Instance.ServiceEpoch, Instance: i.Instance, PublicKey: i.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: i.Claim.ActionID, ClaimPosition: i.Claim.Position}
	proof.Snapshot.Roles[0].Grants = []meta.Grant{{Permission: meta.PermissionClusterConfigure, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: i.ClusterUID}}, {Permission: meta.PermissionQueueInspect, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: i.ClusterUID, QueueUID: "queue-a"}}, proof.Snapshot.Roles[0].Grants[0]}
	proof.Snapshot.Security.Digest, err = meta.SecurityContentDigest(proof.Snapshot.Credentials, proof.Snapshot.Roles)
	if err != nil {
		t.Fatal(err)
	}
	b := ManagementBootBinding{ClusterUID: i.ClusterUID, MetaGroupUID: i.MetaGroupUID, Boot: meta.ServiceBootIdentity{NodeUID: i.Instance.NodeUID, BootID: i.Instance.BootID}, PublicKey: i.PublicKey}
	return g, b, r, proof, raw
}

func TestManagementAuthorityUnboundNeverCallsOwner(t *testing.T) {
	a, err := NewManagementAuthority(ManagementBootBinding{ClusterUID: "c", MetaGroupUID: "m", Boot: meta.ServiceBootIdentity{NodeUID: "n", BootID: [16]byte{1}}, PublicKey: [32]byte{2}})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := a.Admit(Session{}, Admission{Scope: ScopeMeta}, func() error { calls++; return nil }); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatal(err)
	}
	if err := a.Bind(nil); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatal(err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.Bind(nil); !errors.Is(err, ErrServiceSealed) {
		t.Fatal(err)
	}
	if err := a.Admit(Session{}, Admission{}, func() error { calls++; return nil }); !errors.Is(err, ErrServiceSealed) || calls != 0 {
		t.Fatal(err, calls)
	}
}

func TestManagementAuthorityReadinessTracksProof(t *testing.T) {
	now := time.Unix(100, 0)
	g, b, request, proof, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
	a, err := NewManagementAuthority(b)
	if err != nil {
		t.Fatal(err)
	}
	ready, ok := any(a).(interface{ Ready() bool })
	if !ok {
		t.Fatal("管理就绪缺少当前证明状态")
	}
	if ready.Ready() {
		t.Fatal("未绑定时就绪")
	}
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	if ready.Ready() {
		t.Fatal("未安装证明时就绪")
	}
	if _, err := g.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	if !ready.Ready() {
		t.Fatal("有效管理证明未就绪")
	}
	now = now.Add(MaxTTL)
	if ready.Ready() {
		t.Fatal("到TTL边界仍就绪")
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ready.Ready() {
		t.Fatal("已封口管理对象仍就绪")
	}
}

func TestManagementAuthorityBindingIdentityAndOneObject(t *testing.T) {
	for _, mutate := range []string{"boot", "key", "node", "cluster", "group", "data", "absent-claim", "sealed"} {
		t.Run(mutate, func(t *testing.T) {
			now := time.Unix(100, 0)
			g, b, _, _, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
			a, err := NewManagementAuthority(b)
			if err != nil {
				t.Fatal(err)
			}
			switch mutate {
			case "boot":
				g.identity.Instance.BootID[0]++
			case "key":
				g.identity.PublicKey[0]++
			case "node":
				g.identity.Instance.NodeUID = "other"
			case "cluster":
				g.identity.ClusterUID = "other"
			case "group":
				g.identity.MetaGroupUID = "other"
			case "data":
				g.identity.Use = meta.AuthorityData
			case "absent-claim":
				g.identity.Claim = meta.ServiceClaim{}
			case "sealed":
				_ = g.CloseAdmission(context.Background())
			}
			if err := a.Bind(g); !errors.Is(err, ErrAuthorityUnavailable) {
				t.Fatal("错误绑定被接受", err)
			}
		})
	}
	now := time.Unix(100, 0)
	g, b, _, _, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
	a, _ := NewManagementAuthority(b)
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	other, _, _, _, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
	if err := a.Bind(other); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatal("相同身份的另一对象不能替换", err)
	}
}

func TestManagementAuthorityCloseDrainsOutsideProviderLock(t *testing.T) {
	now := time.Unix(100, 0)
	g, b, r, p, raw := authorityGateFixture(t, &now, meta.AuthorityManagement)
	if _, err := g.Install(r, p); err != nil {
		t.Fatal(err)
	}
	a, _ := NewManagementAuthority(b)
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	s, err := a.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := a.ExecutionClaim(s)
	if err != nil || claim != g.identity.Claim {
		t.Fatal(claim, err)
	}
	entered, unblock, completed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer func() {
		select {
		case <-unblock:
		default:
			close(unblock)
		}
	}()
	go func() {
		completed <- a.Admit(s, Admission{Scope: ScopeCluster, Permission: Permission(meta.PermissionClusterConfigure)}, func() error {
			// 回调可重入provider的Bind，证明provider短锁已释放。
			if err := a.Bind(g); err != nil {
				return err
			}
			close(entered)
			<-unblock
			return nil
		})
	}()
	select {
	case <-entered:
	case err := <-completed:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("provider锁阻塞回调")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := a.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("在途回调未排空", err)
	}
	if err := a.Bind(g); !errors.Is(err, ErrServiceSealed) {
		t.Fatal(err)
	}
	close(unblock)
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.CheckSession(s); !errors.Is(err, ErrServiceSealed) {
		t.Fatal(err)
	}
	if g.sealedReceipt != nil || a.active != 0 {
		t.Fatal("伪造Stop或引用未排空")
	}
}

func TestManagementAuthorityBindCloseRace(t *testing.T) {
	for n := 0; n < 32; n++ {
		now := time.Unix(100, 0)
		g, b, _, _, _ := authorityGateFixture(t, &now, meta.AuthorityManagement)
		a, _ := NewManagementAuthority(b)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := a.Bind(g); err != nil && !errors.Is(err, ErrServiceSealed) {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := a.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
		if err := a.Bind(g); !errors.Is(err, ErrServiceSealed) {
			t.Fatal("并发关闭后重开", err)
		}
		if a.gate != nil && !g.sealed.Load() {
			t.Fatal("已绑定Gate未封口")
		}
	}
}

func TestManagementAuthorityBindingNeverExtendsProofTTL(t *testing.T) {
	now := time.Unix(100, 0)
	g, b, r, p, raw := authorityGateFixture(t, &now, meta.AuthorityManagement)
	now = now.Add(g.limits.TTL / 2)
	if _, err := g.Install(r, p); err != nil {
		t.Fatal(err)
	}
	a, _ := NewManagementAuthority(b)
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	s, err := a.Authenticate(raw)
	if err != nil {
		t.Fatal(err)
	}
	now = r.started.Add(g.limits.TTL)
	if err := a.Bind(g); err != nil {
		t.Fatal(err)
	}
	if err := a.CheckSession(s); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatal("绑定延长原请求TTL", err)
	}
}
