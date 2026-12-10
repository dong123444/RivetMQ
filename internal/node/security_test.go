package node

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestAuthorizedAPIsRejectUnregisteredBoot(t *testing.T) {
	r := &Runtime{options: Options{ClusterUID: "cluster-a", MetaGroupUID: "meta-a", NodeUID: "node-a"}}
	if _, err := r.AuthenticateAPIKey("rvmq_0123456789abcdef0123456789abcdef.secret"); !errors.Is(err, ErrExternalSealed) && !errors.Is(err, ErrExternalNotReady) {
		t.Fatalf("未登记实例不应认证API key: %v", err)
	}
	if _, err := r.ProposeAuthorized(context.Background(), zeroSession(), logcodecScope("cluster-a"), queue.Command{}); !errors.Is(err, ErrExternalSealed) && !errors.Is(err, ErrExternalNotReady) {
		t.Fatalf("未登记实例不应接纳数据命令: %v", err)
	}
	if _, err := r.ReadMetaAuthorized(context.Background(), zeroSession(), metastore.Query{Kind: metastore.QueryMeta}); !errors.Is(err, ErrExternalSealed) && !errors.Is(err, ErrExternalNotReady) {
		t.Fatalf("未登记实例不应提供授权Meta读取: %v", err)
	}
}

func zeroSession() auth.Session { return auth.Session{} }

func logcodecScope(cluster string) logcodec.Scope {
	return logcodec.Scope{ClusterUID: cluster, QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o"}
}

func TestAuthorityResourceReservationReleasesAndPromotesAtomically(t *testing.T) {
	r := &Runtime{groups: map[logcodec.Scope]*managedGroup{}, desiredResources: map[queue.QueueUID]struct{}{}, resourceRefs: map[queue.QueueUID]uint32{}}
	release, err := r.reserveAuthorityResource("queue-temp")
	if err != nil {
		t.Fatal(err)
	}
	if r.resourceRefs["queue-temp"] != 1 {
		t.Fatal("预期持有一个临时引用")
	}
	release(false)
	release(true)
	if _, ok := r.resourceRefs["queue-temp"]; ok {
		t.Fatal("release必须幂等并清理引用")
	}
	if _, ok := r.desiredResources["queue-temp"]; ok {
		t.Fatal("先释放后调用的重复promote不得保留资源")
	}

	release, err = r.reserveAuthorityResource("queue-kept")
	if err != nil {
		t.Fatal(err)
	}
	release(true)
	if _, ok := r.resourceRefs["queue-kept"]; ok {
		t.Fatal("promote后临时引用应释放")
	}
	if _, ok := r.desiredResources["queue-kept"]; !ok {
		t.Fatal("获准且存在的目标应提升为持续资源")
	}
}

func TestFullManagedGroupsTakePriorityOverPersistentMetaResources(t *testing.T) {
	r := &Runtime{groups: make(map[logcodec.Scope]*managedGroup), desiredResources: map[queue.QueueUID]struct{}{"queue-extra": {}}, resourceRefs: map[queue.QueueUID]uint32{"queue-temp": 1}}
	for i := 0; i < auth.MaxAuthorityResources; i++ {
		uid := queue.QueueUID(fmt.Sprintf("queue-%04d", i))
		scope := logcodec.Scope{ClusterUID: "cluster-a", QueueUID: uid, PartitionUID: queue.PartitionUID(fmt.Sprintf("part-%04d", i)), OwnerGroupUID: queue.OwnerGroupUID(fmt.Sprintf("owner-%04d", i))}
		r.groups[scope] = &managedGroup{queueUID: uid}
	}
	uids, err := r.authorityQueueUIDs()
	if err != nil {
		t.Fatalf("达到固定资源上限的真实managed groups不应被Meta历史资源阻断: %v", err)
	}
	if len(uids) != auth.MaxAuthorityResources {
		t.Fatalf("groups资源数=%d, want %d", len(uids), auth.MaxAuthorityResources)
	}
	if _, retained := r.desiredResources["queue-extra"]; retained {
		t.Fatal("满额managed groups后应淘汰不在groups中的Meta资源")
	}
	if _, retained := r.resourceRefs["queue-temp"]; retained {
		t.Fatal("拓扑增长导致超额时应先淘汰临时引用，不能阻断groups完整proof")
	}
	if _, err := r.reserveAuthorityResource("queue-new"); !errors.Is(err, auth.ErrResourceLimit) {
		t.Fatalf("满额真实资源应拒绝新的临时目标: %v", err)
	}
}

func TestExternalActiveOperationSetHasFixedUpperBound(t *testing.T) {
	externalCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &Runtime{sessionSigner: &auth.SessionSigner{}, externalCtx: externalCtx,
		externalActive: make(map[uint64]struct{}, auth.MaxWaitTickets)}
	r.authGate.Store(&auth.Gate{})
	r.registered.Store(true)
	r.authInstalled.Store(true)
	for i := uint64(1); i <= auth.MaxWaitTickets; i++ {
		r.externalActive[i] = struct{}{}
	}
	if _, _, err := r.beginExternalOperation(context.Background()); !errors.Is(err, auth.ErrResourceLimit) {
		t.Fatalf("external活动集合达到固定预算后应拒绝新操作: %v", err)
	}
	if len(r.externalActive) != auth.MaxWaitTickets {
		t.Fatalf("活动操作集合长度改变: %d", len(r.externalActive))
	}
}
