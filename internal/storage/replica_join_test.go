package storage

import (
	"context"
	"encoding/json"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/raft/v3/raftpb"
	"path/filepath"
	"reflect"
	"testing"
)

// joinedIdentityFixture经JSON构造，保证新来源确实进入持久WAL身份。
func joinedIdentityFixture(t *testing.T) Identity {
	t.Helper()
	id := validIdentity()
	id.InitialPeers, id.ReplicaID, id.DevelopmentSingleNode = []uint64{1, 2, 3}, 4, false
	data, err := json.Marshal(struct {
		Identity
		Join any
	}{id, map[string]any{"OperationID": "replace-C-with-D", "AttemptID": [16]byte{2}, "PlanDigest": [32]byte{3}, "NodeUID": "D", "SourcePlacementEpoch": uint64(1), "GenesisIndex": uint64(4)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestReplicaJoinIdentityValidation(t *testing.T) {
	base := joinedIdentityFixture(t)
	for name, change := range map[string]func(*Identity){
		"missing origin":  func(id *Identity) { id.Join = nil },
		"original member": func(id *Identity) { id.ReplicaID = 2 },
		"operation":       func(id *Identity) { id.Join.OperationID = "" },
		"attempt":         func(id *Identity) { id.Join.AttemptID = [16]byte{} },
		"plan":            func(id *Identity) { id.Join.PlanDigest = [32]byte{} },
		"node":            func(id *Identity) { id.Join.NodeUID = "" },
		"epoch":           func(id *Identity) { id.Join.SourcePlacementEpoch = 0 },
		"overflow":        func(id *Identity) { id.Join.SourcePlacementEpoch = ^uint64(0) },
		"genesis":         func(id *Identity) { id.Join.GenesisIndex = 0 },
		"rf1":             func(id *Identity) { id.InitialPeers = []uint64{1}; id.DevelopmentSingleNode = true },
	} {
		t.Run(name, func(t *testing.T) {
			id := cloneIdentity(base)
			change(&id)
			if id.Validate() == nil {
				t.Fatal("非法加入来源通过")
			}
		})
	}
	copy := cloneIdentity(base)
	copy.Join.NodeUID = "E"
	copy.InitialPeers[0] = 99
	if base.Join.NodeUID != "D" || base.InitialPeers[0] != 1 {
		t.Fatal("加入身份共享引用")
	}
}

func TestReplicaJoinGenesisPosition(t *testing.T) {
	id := joinedIdentityFixture(t)
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), id, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	g := logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}
	if err := s.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, g); err == nil {
		t.Fatal("错误Genesis位置被接受")
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 0 {
		t.Fatal("拒绝后状态被改写", err)
	}
	if err := s.ApplyConfState(raftpb.Entry{Index: 1, Term: 1, Type: raftpb.EntryConfChange}, raftpb.ConfState{Voters: id.InitialPeers}); err != nil {
		t.Fatal(err)
	}
	for _, index := range []uint64{2, 3} {
		if err := s.ApplyNoop(raftpb.Entry{Index: index, Term: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ApplyGenesis(raftpb.Entry{Index: 4, Term: 1}, g); err != nil {
		t.Fatal("合法Genesis被拒绝", err)
	}
	rows := sfRows(t, s)
	path := sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), path, id, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal("合法加入快照被拒绝", err)
	}
	bad := cloneIdentity(id)
	bad.Join.GenesisIndex++
	path = sfPath(t)
	if _, err := WriteStateSnapshotFile(context.Background(), path, bad, rows, DefaultStateSnapshotFileLimits()); err == nil {
		t.Fatal("其他Genesis来源接受快照")
	}
	sfAbsent(t, path)
}

func TestReplicaJoinIdentityWAL(t *testing.T) {
	id := joinedIdentityFixture(t)
	if err := id.Validate(); err != nil {
		t.Fatalf("明确加入来源被拒绝: %v", err)
	}
	root := t.TempDir()
	d, err := OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	w, recovered, err := OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.New {
		t.Fatal("首次WAL不是新建")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	w, recovered, err = OpenWAL(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.New || !reflect.DeepEqual(d.Identity(), id) {
		t.Fatal("加入来源重开丢失")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// 形状仍合法的来源变更也不能重用旧WAL。
	id.Join.PlanDigest[0]++
	d, err = OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	if bad, _, err := OpenWAL(d, nil); err == nil {
		bad.Close()
		t.Fatal("来源篡改仍打开旧WAL")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
