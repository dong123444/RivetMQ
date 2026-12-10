package storage

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotCandidate(t *testing.T, m SnapshotManifest) SnapshotCandidate {
	t.Helper()
	data, err := EncodeSnapshotManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	return SnapshotCandidate{LookupKey: key, Manifest: data}
}
func snapshotMarker(m SnapshotManifest) walpb.Snapshot {
	cs := m.ConfState
	return walpb.Snapshot{Index: m.Index, Term: m.Term, ConfState: &cs}
}

func TestSnapshotMetadataLatest(t *testing.T) {
	latest := snapshotFixture()
	old := snapshotFixture()
	old.Index = 90
	old.Term = 6
	candidate := snapshotCandidate(t, latest)
	markers := []walpb.Snapshot{{}, snapshotMarker(old), snapshotMarker(latest), snapshotMarker(latest)}
	hs := raftpb.HardState{Term: 8, Commit: 103}
	orphan := SnapshotCandidate{LookupKey: "未对应任何 marker", Manifest: []byte("孤儿损坏元数据")}
	candidates := []SnapshotCandidate{orphan, candidate, candidate}
	original := append([]byte(nil), candidate.Manifest...)
	selected, err := SelectSnapshotMetadata(latest.Scope, hs, markers, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if selected.Anchor.Index != 100 || selected.Manifest == nil || selected.Manifest.Generation != latest.Generation {
		t.Fatalf("错误选择: %+v", selected)
	}
	if !reflect.DeepEqual(selected.Anchor.ConfState.Voters, []uint64{1, 2, 3}) {
		t.Fatal("锚点未规范化")
	}
	selected.Anchor.ConfState.Voters[0] = 77
	if selected.Manifest.ConfState.Voters[0] != 1 {
		t.Fatal("锚点和 manifest 输出共享配置切片")
	}
	selected.Manifest.ConfState.Voters[0] = 88
	if markers[2].ConfState.Voters[1] != 1 || !bytes.Equal(candidate.Manifest, original) {
		t.Fatal("输出改变输入")
	}
	// 历史 marker 的 manifest 允许已退休，仍必须选择最新锚点。
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{candidate}); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotMetadataNoFallback(t *testing.T) {
	latest := snapshotFixture()
	old := snapshotFixture()
	old.Index = 90
	old.Term = 6
	markers := []walpb.Snapshot{snapshotMarker(old), snapshotMarker(latest)}
	hs := raftpb.HardState{Term: 8, Commit: 103}
	oldCandidate := snapshotCandidate(t, old)
	candidate := snapshotCandidate(t, latest)
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{oldCandidate}); !errors.Is(err, ErrSnapshotMissing) {
		t.Fatalf("最新缺失被回退: %v", err)
	}
	bad := candidate
	bad.Manifest = append([]byte(nil), candidate.Manifest...)
	bad.Manifest[46] ^= 1
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{oldCandidate, bad}); !errors.Is(err, ErrSnapshotFormat) {
		t.Fatalf("损坏被回退: %v", err)
	}
	different := snapshotFixture()
	different.Generation = [16]byte{9}
	different.State.Name = SnapshotStateName(different.Generation)
	collision := snapshotCandidate(t, different)
	if collision.LookupKey != candidate.LookupKey {
		t.Fatal("同锚点键应相同")
	}
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{candidate, collision}); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("冲突被接受: %v", err)
	}
	foreign := snapshotFixture()
	foreign.Scope.PartitionUID = "foreign"
	mismatch := snapshotCandidate(t, foreign)
	mismatch.LookupKey = candidate.LookupKey
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{mismatch}); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("其他分区被接受: %v", err)
	}
	wrongCS := snapshotFixture()
	wrongCS.ConfState = raftpb.ConfState{Voters: []uint64{1, 2}}
	mismatch = snapshotCandidate(t, wrongCS)
	mismatch.LookupKey = candidate.LookupKey
	if _, err := SelectSnapshotMetadata(latest.Scope, hs, markers, []SnapshotCandidate{mismatch}); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("其他实际配置被接受: %v", err)
	}
}

func TestSnapshotMetadataInvalidMarkers(t *testing.T) {
	m := snapshotFixture()
	sameIndex := snapshotFixture()
	sameIndex.Term = 8
	differentCS := snapshotFixture()
	differentCS.ConfState = raftpb.ConfState{Voters: []uint64{1, 2}}
	lowerIndex := snapshotFixture()
	lowerIndex.Index = 99
	lowerTerm := snapshotFixture()
	lowerTerm.Index = 101
	lowerTerm.Term = 6
	cases := []struct {
		name    string
		markers []walpb.Snapshot
		hs      raftpb.HardState
		want    error
	}{
		{"term-conflict", []walpb.Snapshot{snapshotMarker(m), snapshotMarker(sameIndex)}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotConflict},
		{"cs-conflict", []walpb.Snapshot{snapshotMarker(m), snapshotMarker(differentCS)}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotConflict},
		{"index-rollback", []walpb.Snapshot{snapshotMarker(m), snapshotMarker(lowerIndex)}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotConflict},
		{"term-rollback", []walpb.Snapshot{snapshotMarker(m), snapshotMarker(lowerTerm)}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotConflict},
		{"beyond-commit", []walpb.Snapshot{snapshotMarker(m)}, raftpb.HardState{Term: 9, Commit: 99}, ErrSnapshotFormat},
		{"beyond-term", []walpb.Snapshot{snapshotMarker(m)}, raftpb.HardState{Term: 6, Commit: 103}, ErrSnapshotFormat},
		{"nil-config", []walpb.Snapshot{{Index: 100, Term: 7}}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotFormat},
		{"zero-after-anchor", []walpb.Snapshot{snapshotMarker(m), {}}, raftpb.HardState{Term: 9, Commit: 103}, ErrSnapshotConflict},
		{"zero-with-term", []walpb.Snapshot{{Term: 1}}, raftpb.HardState{Term: 1}, ErrSnapshotFormat},
		{"zero-with-config", []walpb.Snapshot{{ConfState: &raftpb.ConfState{}}}, raftpb.HardState{Term: 1}, ErrSnapshotFormat},
		{"zero-hardstate-term", nil, raftpb.HardState{Commit: 1}, ErrSnapshotFormat},
	}
	candidate := snapshotCandidate(t, m)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := SelectSnapshotMetadata(m.Scope, tc.hs, tc.markers, []SnapshotCandidate{candidate}); !errors.Is(err, tc.want) {
				t.Fatalf("错误=%v", err)
			}
		})
	}
	invalidHistorical := snapshotFixture()
	invalidHistorical.Index = 90
	invalidHistorical.ConfState = raftpb.ConfState{Voters: []uint64{1, 1}}
	if _, err := SelectSnapshotMetadata(m.Scope, raftpb.HardState{Term: 8, Commit: 103}, []walpb.Snapshot{snapshotMarker(invalidHistorical), snapshotMarker(m)}, []SnapshotCandidate{candidate}); !errors.Is(err, ErrSnapshotFormat) {
		t.Fatalf("历史 marker 配置损坏被忽略: %v", err)
	}
	for _, markers := range [][]walpb.Snapshot{nil, {{}, {}}} {
		got, err := SelectSnapshotMetadata(m.Scope, raftpb.HardState{}, markers, []SnapshotCandidate{candidate})
		if err != nil || got.Anchor.Index != 0 || got.Anchor.ConfState != nil || got.Manifest != nil {
			t.Fatalf("零锚点: %+v %v", got, err)
		}
	}
}

func TestSnapshotSuffixBounds(t *testing.T) {
	m := snapshotFixture()
	anchor := snapshotMarker(m)
	entries := []raftpb.Entry{
		{Index: 101, Term: 7, Type: raftpb.EntryNormal},
		{Index: 102, Term: 8, Type: raftpb.EntryConfChange},
		{Index: 103, Term: 8, Type: raftpb.EntryConfChangeV2},
		{Index: 104, Term: 9, Type: raftpb.EntryNormal, Data: []byte("未提交尾部")},
	}
	got, err := ValidateSnapshotSuffix(anchor, raftpb.HardState{Term: 9, Commit: 103}, entries)
	if err != nil || got.LastIndex != 104 || got.CommittedCount != 3 {
		t.Fatalf("绝对索引边界: %+v %v", got, err)
	}
	empty, err := ValidateSnapshotSuffix(anchor, raftpb.HardState{Term: 7, Commit: 100}, nil)
	if err != nil || empty.LastIndex != 100 || empty.CommittedCount != 0 {
		t.Fatalf("空后缀: %+v %v", empty, err)
	}
	zero, err := ValidateSnapshotSuffix(walpb.Snapshot{}, raftpb.HardState{Term: 1, Commit: 1}, []raftpb.Entry{{Index: 1, Term: 1}})
	if err != nil || zero.LastIndex != 1 || zero.CommittedCount != 1 {
		t.Fatalf("从1起始: %+v %v", zero, err)
	}
	maximum := snapshotMarker(m)
	maximum.Index = math.MaxUint64
	last, err := ValidateSnapshotSuffix(maximum, raftpb.HardState{Term: 7, Commit: math.MaxUint64}, nil)
	if err != nil || last.LastIndex != math.MaxUint64 {
		t.Fatalf("最大索引空后缀: %+v %v", last, err)
	}
	if _, err := ValidateSnapshotSuffix(maximum, raftpb.HardState{Term: 7, Commit: math.MaxUint64}, []raftpb.Entry{{Index: 0, Term: 7}}); !errors.Is(err, ErrSnapshotFormat) {
		t.Fatalf("溢出未拒绝: %v", err)
	}
	cases := []struct {
		name    string
		hs      raftpb.HardState
		entries []raftpb.Entry
	}{
		{"commit-before-anchor", raftpb.HardState{Term: 9, Commit: 99}, nil},
		{"empty-missing-commit", raftpb.HardState{Term: 9, Commit: 101}, nil},
		{"commit-beyond-last", raftpb.HardState{Term: 9, Commit: 102}, []raftpb.Entry{{Index: 101, Term: 7}}},
		{"gap", raftpb.HardState{Term: 9, Commit: 100}, []raftpb.Entry{{Index: 102, Term: 7}}},
		{"duplicate-index", raftpb.HardState{Term: 9, Commit: 100}, []raftpb.Entry{{Index: 101, Term: 7}, {Index: 101, Term: 7}}},
		{"zero-term", raftpb.HardState{Term: 9, Commit: 100}, []raftpb.Entry{{Index: 101}}},
		{"below-anchor-term", raftpb.HardState{Term: 9, Commit: 100}, []raftpb.Entry{{Index: 101, Term: 6}}},
		{"entry-term-rollback", raftpb.HardState{Term: 9, Commit: 100}, []raftpb.Entry{{Index: 101, Term: 9}, {Index: 102, Term: 8}}},
		{"above-hardstate-term", raftpb.HardState{Term: 8, Commit: 100}, []raftpb.Entry{{Index: 101, Term: 9}}},
		{"hardstate-term-below-anchor", raftpb.HardState{Term: 6, Commit: 100}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateSnapshotSuffix(anchor, tc.hs, tc.entries); !errors.Is(err, ErrSnapshotFormat) {
				t.Fatalf("错误=%v", err)
			}
		})
	}
}
