package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotFixture() SnapshotManifest {
	generation := [16]byte{1}
	return SnapshotManifest{
		FormatVersion: 1,
		Scope:         logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"},
		Generation:    generation, Index: 100, Term: 7,
		ConfState: raftpb.ConfState{Voters: []uint64{3, 1, 2}},
		State:     SnapshotFile{Name: SnapshotStateName(generation), Size: 4096, Checksum: sha256.Sum256([]byte("state"))},
		Bodies: []SnapshotBody{
			{SegmentID: [16]byte{2}, Size: 200, Checksum: sha256.Sum256([]byte("body2"))},
			{SegmentID: [16]byte{1}, Size: 100, Checksum: sha256.Sum256([]byte("body1"))},
		},
	}
}

func snapshotFrame(payload []byte) []byte {
	out := make([]byte, 46+len(payload))
	copy(out, "RVMQSNP1")
	binary.BigEndian.PutUint16(out[8:10], 1)
	binary.BigEndian.PutUint32(out[10:14], uint32(len(payload)))
	sum := sha256.Sum256(payload)
	copy(out[14:46], sum[:])
	copy(out[46:], payload)
	return out
}

func TestSnapshotManifestRoundTrip(t *testing.T) {
	input := snapshotFixture()
	before, _ := json.Marshal(input)
	data, err := EncodeSnapshotManifest(input)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSnapshotManifest(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.ConfState.Voters, []uint64{1, 2, 3}) || got.Bodies[0].SegmentID != ([16]byte{1}) {
		t.Fatalf("未规范排序: %+v", got)
	}
	after, _ := json.Marshal(input)
	if !bytes.Equal(before, after) {
		t.Fatal("编码改变了输入")
	}
	again, err := EncodeSnapshotManifest(got)
	if err != nil || !bytes.Equal(data, again) {
		t.Fatalf("往返字节不一致: %v", err)
	}
	got.ConfState.Voters[0] = 99
	got.Bodies[0].Size = 999
	if input.ConfState.Voters[1] != 1 || input.Bodies[1].Size != 100 {
		t.Fatal("输出别名污染输入")
	}
	decoded, err := DecodeSnapshotManifest(data)
	if err != nil || decoded.ConfState.Voters[0] != 1 || decoded.Bodies[0].Size != 100 {
		t.Fatalf("解码未独立拥有数据: %v", err)
	}
}

func TestSnapshotLookupIdentity(t *testing.T) {
	m := snapshotFixture()
	key, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, m.ConfState)
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
		t.Fatalf("非法键: %q", key)
	}
	if key != "9b2c189f71ddc6d4647218830c681d5d4bf15d1d0dae1d623337702103b2cb7f" {
		t.Fatalf("v1 键字节合同改变: %s", key)
	}
	sorted := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	same, err := SnapshotLookupKey(m.Scope, m.Index, m.Term, sorted)
	if err != nil || same != key {
		t.Fatalf("成员顺序改变键: %v", err)
	}
	changes := []SnapshotManifest{snapshotFixture(), snapshotFixture(), snapshotFixture(), snapshotFixture(), snapshotFixture(), snapshotFixture(), snapshotFixture()}
	changes[0].Scope.ClusterUID = "c2"
	changes[1].Scope.QueueUID = "q2"
	changes[2].Scope.OwnerGroupUID = "o2"
	changes[3].Scope.PartitionUID = "p2"
	changes[4].Index++
	changes[5].Term++
	changes[6].ConfState.Voters = []uint64{1, 2}
	for i, changed := range changes {
		other, err := SnapshotLookupKey(changed.Scope, changed.Index, changed.Term, changed.ConfState)
		if err != nil || other == key {
			t.Fatalf("身份维度 %d 未隔离: %v", i, err)
		}
	}
	otherReplica := snapshotFixture()
	otherReplica.Generation = [16]byte{9}
	otherReplica.State.Name = SnapshotStateName(otherReplica.Generation)
	otherReplica.State.Checksum = sha256.Sum256([]byte("另一副本状态布局"))
	other, err := SnapshotLookupKey(otherReplica.Scope, otherReplica.Index, otherReplica.Term, otherReplica.ConfState)
	if err != nil || other != key {
		t.Fatalf("本地物理布局进入逻辑键: %v", err)
	}
	if otherReplica.State.Name != "g-09000000000000000000000000000000.state" {
		t.Fatal(otherReplica.State.Name)
	}
}

func TestSnapshotManifestConfState(t *testing.T) {
	cases := []struct {
		name  string
		cs    raftpb.ConfState
		valid bool
	}{
		{"stable", raftpb.ConfState{Voters: []uint64{3, 1, 2}, Learners: []uint64{4}}, true},
		{"joint-disjoint", raftpb.ConfState{Voters: []uint64{1}, VotersOutgoing: []uint64{2}}, true},
		{"joint-demotion", raftpb.ConfState{Voters: []uint64{1}, VotersOutgoing: []uint64{2}, LearnersNext: []uint64{2}, AutoLeave: true}, true},
		{"empty", raftpb.ConfState{}, false},
		{"duplicates", raftpb.ConfState{Voters: []uint64{1, 1}}, false},
		{"zero-after-voter", raftpb.ConfState{Voters: []uint64{1, 0}}, false},
		{"zero-before-voter", raftpb.ConfState{Voters: []uint64{0, 1}}, false},
		{"stable-autoleave", raftpb.ConfState{Voters: []uint64{1}, AutoLeave: true}, false},
		{"stable-learners-next", raftpb.ConfState{Voters: []uint64{1}, LearnersNext: []uint64{2}}, false},
		{"voter-learner-overlap", raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{2}}, false},
		{"outgoing-learner-overlap", raftpb.ConfState{Voters: []uint64{1}, VotersOutgoing: []uint64{2}, Learners: []uint64{2}}, false},
		{"next-not-outgoing", raftpb.ConfState{Voters: []uint64{1}, VotersOutgoing: []uint64{2}, LearnersNext: []uint64{3}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := snapshotFixture()
			m.ConfState = tc.cs
			before, _ := json.Marshal(tc.cs)
			if err := ValidateRaftConfState(tc.cs); (err == nil) != tc.valid {
				t.Fatalf("独立成员校验与实际配置合法性不匹配: %v", err)
			}
			data, err := EncodeSnapshotManifest(m)
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
				got, err := DecodeSnapshotManifest(data)
				if err != nil {
					t.Fatal(err)
				}
				if err := tc.cs.Equivalent(got.ConfState); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrSnapshotFormat) {
				t.Fatalf("应拒绝配置: %v", err)
			}
			after, _ := json.Marshal(tc.cs)
			if !bytes.Equal(before, after) {
				t.Fatal("配置输入被修改")
			}
		})
	}
}

func TestSnapshotManifestInvalidFields(t *testing.T) {
	cases := []struct {
		name   string
		change func(*SnapshotManifest)
		want   error
	}{
		{"version", func(m *SnapshotManifest) { m.FormatVersion = 2 }, ErrSnapshotFormat},
		{"zero-generation", func(m *SnapshotManifest) { m.Generation = [16]byte{} }, ErrSnapshotFormat},
		{"zero-index", func(m *SnapshotManifest) { m.Index = 0 }, ErrSnapshotFormat},
		{"zero-term", func(m *SnapshotManifest) { m.Term = 0 }, ErrSnapshotFormat},
		{"empty-scope", func(m *SnapshotManifest) { m.Scope.ClusterUID = "" }, ErrSnapshotFormat},
		{"invalid-utf8", func(m *SnapshotManifest) { m.Scope.ClusterUID = string([]byte{0xff}) }, ErrSnapshotFormat},
		{"scope-limit", func(m *SnapshotManifest) { m.Scope.ClusterUID = strings.Repeat("x", 129) }, ErrSnapshotLimit},
		{"state-path", func(m *SnapshotManifest) { m.State.Name = "../state" }, ErrSnapshotFormat},
		{"state-zero", func(m *SnapshotManifest) { m.State.Size = 0 }, ErrSnapshotFormat},
		{"state-overflow", func(m *SnapshotManifest) { m.State.Size = uint64(math.MaxInt64) + 1 }, ErrSnapshotFormat},
		{"body-zero-id", func(m *SnapshotManifest) { m.Bodies[0].SegmentID = [16]byte{} }, ErrSnapshotFormat},
		{"body-duplicate", func(m *SnapshotManifest) { m.Bodies[1].SegmentID = m.Bodies[0].SegmentID }, ErrSnapshotFormat},
		{"body-short", func(m *SnapshotManifest) { m.Bodies[0].Size = 91 }, ErrSnapshotFormat},
		{"body-overflow", func(m *SnapshotManifest) { m.Bodies[0].Size = uint64(math.MaxInt64) + 1 }, ErrSnapshotFormat},
		{"body-limit", func(m *SnapshotManifest) { m.Bodies = make([]SnapshotBody, 16385) }, ErrSnapshotLimit},
		{"conf-limit", func(m *SnapshotManifest) { m.ConfState.Voters = make([]uint64, 1025) }, ErrSnapshotLimit},
		{"combined-conf-limit", func(m *SnapshotManifest) {
			m.ConfState.Voters = make([]uint64, 768)
			m.ConfState.Learners = make([]uint64, 257)
		}, ErrSnapshotLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := snapshotFixture()
			tc.change(&m)
			if _, err := EncodeSnapshotManifest(m); !errors.Is(err, tc.want) {
				t.Fatalf("编码错误=%v", err)
			}
			// encoding/json 会替换非法 UTF-8；原始非法字节由后面的帧测试覆盖。
			if tc.name == "invalid-utf8" {
				return
			}
			payload, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeSnapshotManifest(snapshotFrame(payload)); !errors.Is(err, tc.want) {
				t.Fatalf("解码错误=%v", err)
			}
		})
	}
	m := snapshotFixture()
	m.Bodies = nil
	m.State.Checksum = [32]byte{}
	if _, err := EncodeSnapshotManifest(m); err != nil {
		t.Fatalf("空正文列表或固定零 checksum 不应被误拒绝: %v", err)
	}
}

func TestSnapshotManifestCapacityBoundary(t *testing.T) {
	m := snapshotFixture()
	m.Scope.ClusterUID = strings.Repeat("x", 128)
	m.State.Size = math.MaxInt64
	m.Bodies = make([]SnapshotBody, 16384)
	for i := range m.Bodies {
		binary.BigEndian.PutUint64(m.Bodies[i].SegmentID[8:], uint64(i+1))
		m.Bodies[i].Size = 92
	}
	data, err := EncodeSnapshotManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSnapshotManifest(data)
	if err != nil || len(got.Bodies) != 16384 || got.State.Size != math.MaxInt64 {
		t.Fatalf("合法容量边界被拒绝: %v", err)
	}
	m.Bodies = nil
	m.ConfState.Voters = make([]uint64, 1024)
	for i := range m.ConfState.Voters {
		m.ConfState.Voters[i] = uint64(i + 1)
	}
	data, err = EncodeSnapshotManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err = DecodeSnapshotManifest(data)
	if err != nil || len(got.ConfState.Voters) != 1024 {
		t.Fatalf("合法成员边界被拒绝: %v", err)
	}
}

func TestSnapshotManifestRejectsNonCanonical(t *testing.T) {
	data, err := EncodeSnapshotManifest(snapshotFixture())
	if err != nil {
		t.Fatal(err)
	}
	payload := data[46:]
	mutations := [][]byte{
		append([]byte(" "), payload...),
		append(append([]byte(nil), payload...), []byte(" {}")...),
		bytes.Replace(payload, []byte("\"index\":100"), []byte("\"index\":1e2"), 1),
		bytes.Replace(payload, []byte("\"format_version\":1"), []byte("\"format_version\":1,\"format_version\":1"), 1),
		bytes.Replace(payload, []byte("\"format_version\":1"), []byte("\"format_version\":1,\"unknown\":1"), 1),
		bytes.Replace(payload, []byte("\"voters\":[1,2,3]"), []byte("\"voters\":[3,2,1]"), 1),
		bytes.Replace(payload, []byte("\"ClusterUID\":\"c\""), []byte{'"', 'C', 'l', 'u', 's', 't', 'e', 'r', 'U', 'I', 'D', '"', ':', '"', 0xff, '"'}, 1),
	}
	unsorted, _ := json.Marshal(snapshotFixture())
	mutations = append(mutations, unsorted)
	for i, raw := range mutations {
		if bytes.Equal(raw, payload) {
			t.Fatalf("夹具 %d 没有改变 payload", i)
		}
		if _, err := DecodeSnapshotManifest(snapshotFrame(raw)); !errors.Is(err, ErrSnapshotFormat) {
			t.Fatalf("非规范 %d: %v", i, err)
		}
	}
	corruptions := [][]byte{data[:45], append(append([]byte(nil), data...), 0)}
	for _, offset := range []int{0, 8, 13, 14, 46} {
		bad := append([]byte(nil), data...)
		bad[offset] ^= 0x80
		corruptions = append(corruptions, bad)
	}
	for i, bad := range corruptions {
		if _, err := DecodeSnapshotManifest(bad); !errors.Is(err, ErrSnapshotFormat) {
			t.Fatalf("损坏帧 %d: %v", i, err)
		}
	}
	oversized := make([]byte, 46+8*1024*1024+1)
	if _, err := DecodeSnapshotManifest(oversized); !errors.Is(err, ErrSnapshotLimit) {
		t.Fatalf("输入未限长: %v", err)
	}
}
