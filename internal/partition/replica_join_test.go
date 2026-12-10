package partition

import (
	"context"
	"errors"
	"github.com/dong123444/RivetMQ/internal/storage"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

type replicaJoinGateFunc func(ReplicaJoinAdmission, func() error) error

func (f replicaJoinGateFunc) AdmitReplicaJoin(a ReplicaJoinAdmission, open func() error) error {
	return f(a, open)
}

func TestReplicaJoinOpenGate(t *testing.T) {
	for _, mode := range []string{"missing", "deny", "no callback", "allow", "post deny"} {
		t.Run(mode, func(t *testing.T) {
			id := replicaJoinIdentity()
			root := filepath.Join(t.TempDir(), "replica")
			options := Options{Identity: id, DataDir: root, ManualTicks: true}
			called := false
			if mode != "missing" {
				options.JoinGate = replicaJoinGateFunc(func(a ReplicaJoinAdmission, open func() error) error {
					called = true
					if a.Scope != id.Scope || a.ReplicaID != id.ReplicaID || a.Origin != *id.Join || !reflect.DeepEqual(a.InitialPeers, id.InitialPeers) {
						t.Fatal("Gate来源不完整")
					}
					if mode == "deny" {
						return ErrPeerRejected
					}
					if mode == "no callback" {
						return nil
					}
					err := open()
					if mode == "post deny" {
						return errors.Join(err, ErrPeerRejected)
					}
					return err
				})
			}
			r, err := Open(options)
			if mode == "allow" {
				if err != nil || r == nil || !called {
					t.Fatal("合法加入未打开", err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if r.Status().Commit != 0 || r.Status().Ready {
					t.Fatal("空加入副本获得业务资格")
				}
				if err := r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				if err == nil || r != nil {
					t.Fatal("未批准加入却启动")
				}
				if mode != "post deny" {
					if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("拒绝加入仍写目录", err)
					}
				} else {
					d, err := storage.OpenDirectory(root, id)
					if err != nil {
						t.Fatal("回滚未释放运行锁", err)
					}
					if err := d.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
	}
}

func replicaJoinIdentity() storage.Identity {
	id := runnerIdentity([]uint64{1, 2, 3}, 4)
	id.Join = &storage.ReplicaJoinOrigin{OperationID: "replace-C-with-D", AttemptID: [16]byte{2}, PlanDigest: [32]byte{3}, NodeUID: "D", SourcePlacementEpoch: 1, GenesisIndex: 5}
	return id
}

func TestReplicaJoinEmptyWALDoesNotBootstrap(t *testing.T) {
	root, id := t.TempDir(), replicaJoinIdentity()
	for i := 0; i < 2; i++ {
		res, err := recoverResources(root, id, nil, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		meta, metaErr := res.state.Meta()
		status := res.node.Status()
		last, lastErr := res.memory.LastIndex()
		closeErr := closeRecoveryResources(res)
		if metaErr != nil || lastErr != nil || closeErr != nil {
			t.Fatal(metaErr, lastErr, closeErr)
		}
		if meta.AppliedIndex != 0 || meta.GenesisPosition.Index != 0 || status.Commit != 0 || status.Lead != 0 || last != 0 || len(meta.ConfState.Voters) != 0 {
			t.Fatalf("加入副本自行Bootstrap: meta=%+v commit=%d last=%d", meta, status.Commit, last)
		}
	}
}

func TestReplicaJoinBindingsUseCurrentSourceRatherThanOriginalGenesis(t *testing.T) {
	id := replicaJoinIdentity()
	id.ReplicaID = 5
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bindings := []PeerBinding{{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "D", ReplicaID: 4}}
	gate := replicaJoinGateFunc(func(_ ReplicaJoinAdmission, open func() error) error { return open() })
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, PeerBindings: bindings, JoinGate: gate, ManualTicks: true})
	if err != nil {
		t.Fatal("后续加入者被强制绑定已退出的原Genesis成员", err)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]PeerBinding{bindings[:2], {{NodeUID: "A", ReplicaID: 1}, {NodeUID: "B", ReplicaID: 2}, {NodeUID: "self", ReplicaID: 5}}} {
		if validatePeerBindings(id, bad) == nil {
			t.Fatal("不完整源或新目标冒充源成员")
		}
	}
}
