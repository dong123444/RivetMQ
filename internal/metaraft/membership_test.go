package metaraft

import (
	"context"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"go.etcd.io/raft/v3/raftpb"
)

func TestStatusReturnsActualConfStateCloneAndStepPeerChecksBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	identity := m2bIdentity(1)
	runner, err := Open(Options{DataDir: t.TempDir(), Identity: identity, ManualTicks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close(context.Background())
	if err = m2bElectUntilReady(ctx, runner, 1); err != nil {
		t.Fatal(err)
	}
	status := runner.Status()
	if len(status.ConfState.Voters) != 1 || status.ConfState.Voters[0] != 1 {
		t.Fatalf("actual applied ConfState missing: %+v", status.ConfState)
	}
	status.ConfState.Voters[0] = 99
	if runner.Status().ConfState.Voters[0] != 1 {
		t.Fatal("Status exposed mutable ConfState storage")
	}
	message := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 1, Term: runner.Status().Term}
	wrong := PeerContext{NodeUID: meta.NodeUID("node-2"), ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID}
	if err = runner.StepPeer(ctx, wrong, message); err == nil {
		t.Fatal("StepPeer accepted node/replica mismatch")
	}
	wrong.NodeUID = identity.NodeUID
	wrong.ClusterUID = "other"
	if err = runner.StepPeer(ctx, wrong, message); err == nil {
		t.Fatal("StepPeer accepted wrong cluster scope")
	}
}
