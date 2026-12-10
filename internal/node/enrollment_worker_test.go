package node

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestEnrollmentBootDiscoveryTLS(t *testing.T) {
	a, d, initial := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: d.options.NodeUID})
	if err != nil || proof.Value.BootstrapNode == nil {
		t.Fatal(err)
	}
	peer, err := bootstrapPeer(*proof.Value.BootstrapNode, string(d.options.NodeUID))
	if err != nil {
		t.Fatal(err)
	}
	request := raftplane.InitRequest{ClusterUID: string(a.options.ClusterUID), MetaGroupUID: string(a.options.MetaGroupUID), FromNodeUID: string(a.options.NodeUID), ToNodeUID: string(d.options.NodeUID), ControllerReplicaID: localMetaReplica(a.options), FromBootID: a.bootID, Nonce: randomNonce(), MetaBootstrapDigest: a.options.metaBootstrapDigest(), ExpectedRevision: initial.Revision}
	raw, err := json.Marshal(struct {
		raftplane.InitRequest
		DiscoverBoot bool
	}{request, true})
	if err != nil || json.Unmarshal(raw, &request) != nil {
		t.Fatal(err)
	}
	response, err := a.client.ProbeNode(ctx, peer, request)
	if err != nil || response.Receipt.BootID != d.bootID || response.ServicePublicKey != d.sessionSigner.PublicKey() {
		t.Fatal("已登记JOINING节点无法发现实际Boot/key", err)
	}
	bad := peer
	bad.Fingerprint[0] ^= 1
	if _, err := a.client.ProbeNode(ctx, bad, request); err == nil {
		t.Fatal("首次发现绕过目录pin")
	}
	if result, err := a.ActivateDataNode(ctx, meta.AdminContext{ActionID: "discovery-activate", Principal: "test", Reason: "发现后反向精确挑战"}, response.Receipt); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	request.ExpectedRevision++
	request.Nonce = randomNonce()
	if _, err := a.client.ProbeNode(ctx, peer, request); err == nil {
		t.Fatal("首次发现模式被用于ACTIVE节点")
	}
	request.ExpectedBootID = d.bootID
	raw, err = json.Marshal(struct {
		raftplane.InitRequest
		DiscoverBoot bool
	}{request, false})
	if err != nil || json.Unmarshal(raw, &request) != nil {
		t.Fatal(err)
	}
	if _, err := a.client.ProbeNode(ctx, peer, request); err != nil {
		t.Fatal("ACTIVE节点原有精确Boot挑战被破坏", err)
	}
}

func TestEnrollmentWorkerPassesOfflineNode(t *testing.T) {
	a, d, _ := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	proposal, err := a.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "enroll-offline-first", Principal: "test", Reason: "离线节点不能阻塞后续在线节点"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: "000-offline", Endpoints: meta.EndpointSet{Raft: "127.0.0.1:1"}, Binding: meta.CertificateBinding{SAN: "offline", Fingerprint: [32]byte{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatal(outcome)
	}
	a.serviceDataPausedForTest.Store(false)
	for {
		proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: d.options.NodeUID})
		if err == nil && proof.Value.Node != nil && proof.Value.Node.State == meta.NodeActive {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("后台未在离线节点之后激活在线D", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: "000-offline"})
	if err != nil || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeJoining {
		t.Fatal("离线节点被伪激活", err)
	}
	if d.meta.Load() != nil {
		t.Fatal("动态加入创建了D本机Meta")
	}
}
