package storage

import (
	"bytes"
	"fmt"
	"math"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

type SnapshotCandidate struct {
	LookupKey string
	Manifest  []byte
}
type SnapshotSelection struct {
	Anchor   walpb.Snapshot
	Manifest *SnapshotManifest
}
type SnapshotSuffixBounds struct {
	LastIndex      uint64
	CommittedCount int
}

func validateSnapshotHardState(hs raftpb.HardState) error {
	if hs.Term == 0 && (hs.Vote != 0 || hs.Commit != 0) {
		return fmt.Errorf("%w: 零 term HardState", ErrSnapshotFormat)
	}
	return nil
}

func canonicalSnapshotMarker(marker walpb.Snapshot) (walpb.Snapshot, error) {
	if marker.Index == 0 {
		if marker.Term != 0 || marker.ConfState != nil {
			return walpb.Snapshot{}, fmt.Errorf("%w: 零 marker", ErrSnapshotFormat)
		}
		return walpb.Snapshot{}, nil
	}
	if marker.Term == 0 || marker.ConfState == nil {
		return walpb.Snapshot{}, fmt.Errorf("%w: 非零 marker", ErrSnapshotFormat)
	}
	cs, err := canonicalSnapshotConf(*marker.ConfState)
	if err != nil {
		return walpb.Snapshot{}, err
	}
	return walpb.Snapshot{Index: marker.Index, Term: marker.Term, ConfState: &cs}, nil
}

func SelectSnapshotMetadata(scope logcodec.Scope, hs raftpb.HardState, markers []walpb.Snapshot, candidates []SnapshotCandidate) (SnapshotSelection, error) {
	if err := validateSnapshotScope(scope); err != nil {
		return SnapshotSelection{}, err
	}
	if err := validateSnapshotHardState(hs); err != nil {
		return SnapshotSelection{}, err
	}
	var latest walpb.Snapshot
	for _, record := range markers {
		marker, err := canonicalSnapshotMarker(record)
		if err != nil {
			return SnapshotSelection{}, err
		}
		if marker.Index > hs.Commit || marker.Term > hs.Term {
			return SnapshotSelection{}, fmt.Errorf("%w: marker 超过 HardState", ErrSnapshotFormat)
		}
		if marker.Index < latest.Index || marker.Term < latest.Term {
			return SnapshotSelection{}, fmt.Errorf("%w: marker 记录回退", ErrSnapshotConflict)
		}
		if marker.Index == latest.Index {
			if marker.Index == 0 {
				continue
			}
			if marker.Term != latest.Term || marker.ConfState.Equivalent(*latest.ConfState) != nil {
				return SnapshotSelection{}, fmt.Errorf("%w: 同 index marker", ErrSnapshotConflict)
			}
			continue
		}
		latest = marker
	}
	if latest.Index == 0 {
		return SnapshotSelection{}, nil
	}
	key, err := SnapshotLookupKey(scope, latest.Index, latest.Term, *latest.ConfState)
	if err != nil {
		return SnapshotSelection{}, err
	}
	var selected *SnapshotManifest
	var selectedBytes []byte
	for _, candidate := range candidates {
		if candidate.LookupKey != key {
			continue
		}
		manifest, err := DecodeSnapshotManifest(candidate.Manifest)
		if err != nil {
			return SnapshotSelection{}, err
		}
		manifestKey, err := SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
		if err != nil {
			return SnapshotSelection{}, err
		}
		if manifestKey != key || manifest.Scope != scope || manifest.Index != latest.Index || manifest.Term != latest.Term || manifest.ConfState.Equivalent(*latest.ConfState) != nil {
			return SnapshotSelection{}, fmt.Errorf("%w: manifest 与 marker/Scope 不匹配", ErrSnapshotConflict)
		}
		if selected != nil {
			if !bytes.Equal(selectedBytes, candidate.Manifest) {
				return SnapshotSelection{}, fmt.Errorf("%w: 同键不同 manifest", ErrSnapshotConflict)
			}
			continue
		}
		// selectedBytes 仅在调用内比较；返回的 manifest 已由解码器独立持有。
		selected, selectedBytes = &manifest, candidate.Manifest
	}
	if selected == nil {
		return SnapshotSelection{}, fmt.Errorf("%w: index=%d", ErrSnapshotMissing, latest.Index)
	}
	return SnapshotSelection{Anchor: latest, Manifest: selected}, nil
}

func ValidateSnapshotSuffix(anchor walpb.Snapshot, hs raftpb.HardState, entries []raftpb.Entry) (SnapshotSuffixBounds, error) {
	canonical, err := canonicalSnapshotMarker(anchor)
	if err != nil {
		return SnapshotSuffixBounds{}, err
	}
	if err := validateSnapshotHardState(hs); err != nil {
		return SnapshotSuffixBounds{}, err
	}
	if canonical.Term > hs.Term || canonical.Index > hs.Commit {
		return SnapshotSuffixBounds{}, fmt.Errorf("%w: 锚点超过 HardState", ErrSnapshotFormat)
	}
	count := uint64(len(entries))
	if count > math.MaxUint64-canonical.Index {
		return SnapshotSuffixBounds{}, fmt.Errorf("%w: 后缀索引溢出", ErrSnapshotFormat)
	}
	last := canonical.Index + count
	if hs.Commit > last {
		return SnapshotSuffixBounds{}, fmt.Errorf("%w: 后缀未覆盖 commit", ErrSnapshotFormat)
	}
	previousTerm := canonical.Term
	for i, entry := range entries {
		expected := canonical.Index + uint64(i) + 1
		if entry.Index != expected || entry.Term == 0 || entry.Term < previousTerm || entry.Term > hs.Term {
			return SnapshotSuffixBounds{}, fmt.Errorf("%w: 后缀 index/term index=%d", ErrSnapshotFormat, expected)
		}
		previousTerm = entry.Term
	}
	// Commit-S 已证明不超过 len(entries)，转换 int 不会溢出。
	return SnapshotSuffixBounds{LastIndex: last, CommittedCount: int(hs.Commit - canonical.Index)}, nil
}
