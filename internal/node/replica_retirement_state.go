package node

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

const replicaRetirementBucket = "replica-retirements"

// 本机退役记录独立于可重建的分区目录和运行世代。
type replicaRetirement struct {
	Scope                     logcodec.Scope
	NodeUID                   meta.NodeUID
	ActionID                  meta.ActionID
	ReplicaID, PlacementEpoch uint64
	Directory                 string `json:",omitempty"`
	PlanDigest                [32]byte
	Cutover                   queue.Position
}

func (v replicaRetirement) key(options Options) (string, error) {
	if v.NodeUID != options.NodeUID || v.Scope.ClusterUID != string(options.ClusterUID) ||
		v.Scope.QueueUID == "" || v.Scope.PartitionUID == "" || v.Scope.OwnerGroupUID == "" ||
		v.ActionID == "" || v.ReplicaID == 0 || v.PlacementEpoch == 0 || v.PlanDigest == ([32]byte{}) ||
		v.Cutover.Index == 0 || v.Cutover.Ordinal != 0 {
		return "", errors.New("本机副本退役记录缺少完整来源")
	}
	directory := v.Directory
	if directory == "" {
		directory = filepath.Base(partitionDirectory(options.DataDir, v.Scope))
	}
	base := filepath.Base(partitionDirectory(options.DataDir, v.Scope))
	if filepath.Base(directory) != directory || directory == "." || directory == ".." || (directory != base && directory != fmt.Sprintf("%s-r-%020d", base, v.ReplicaID)) || !strings.HasPrefix(directory, base) {
		return "", errors.New("本机副本退役目录身份无效")
	}
	return directory, nil
}

func readReplicaRetirementBucket(b *bolt.Bucket, options Options, visit func(string, replicaRetirement) error) error {
	if b == nil {
		return nil
	}
	return b.ForEach(func(k, raw []byte) error {
		var v replicaRetirement
		if err := decodeNodeStateCanonical(raw, &v); err != nil {
			return err
		}
		key, err := v.key(options)
		if err != nil || string(k) != key {
			return errors.Join(err, errors.New("本机副本退役记录键不匹配"))
		}
		return visit(key, v)
	})
}

func (s *nodeState) persistReplicaRetirement(v replicaRetirement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.poison != nil {
		return errNodeStatePoisoned
	}
	key, err := v.key(s.options)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte(replicaRetirementBucket))
		if err != nil {
			return err
		}
		if old := b.Get([]byte(key)); old != nil {
			var prior replicaRetirement
			if err := decodeNodeStateCanonical(old, &prior); err != nil {
				return err
			}
			if prior != v {
				return rejectNodeState("副本已以不同合同永久退役")
			}
			return nil
		}
		return b.Put([]byte(key), raw)
	})
}

func (s *nodeState) isReplicaRetired(scope logcodec.Scope, replicaID ...uint64) (bool, error) {
	if s == nil {
		return false, nil
	}
	directory := filepath.Base(partitionDirectory(s.options.DataDir, scope))
	if len(replicaID) > 0 && replicaID[0] != 0 {
		directory = filepath.Base(partitionDirectoryForReplicaID(s.options.DataDir, scope, replicaID[0]))
	}
	var retired bool
	err := s.withRead(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(replicaRetirementBucket))
		retired = b != nil && b.Get([]byte(directory)) != nil
		return nil
	})
	return retired, err
}

func (s *nodeState) findReplicaRetirement(scope logcodec.Scope, replicaID uint64) (string, error) {
	var directory string
	err := s.withRead(func(tx *bolt.Tx) error {
		return readReplicaRetirementBucket(tx.Bucket([]byte(replicaRetirementBucket)), s.options, func(key string, record replicaRetirement) error {
			if record.Scope == scope && record.ReplicaID == replicaID {
				directory = key
			}
			return nil
		})
	})
	return directory, err
}

func (s *nodeState) includeRetiredInventory(known map[string]struct{}) error {
	if s == nil {
		return nil
	}
	return s.withRead(func(tx *bolt.Tx) error {
		return readReplicaRetirementBucket(tx.Bucket([]byte(replicaRetirementBucket)), s.options, func(key string, record replicaRetirement) error {
			if record.Directory == "" {
				record.Directory = key
			}
			known[key] = struct{}{}
			return nil
		})
	})
}

func (r *Runtime) lockReplicaOpen(directory string) (func(), error) {
	lock := r.replicaLifecycleLock(directory)
	lock.Lock()
	var retired bool
	err := r.nodeState.withRead(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(replicaRetirementBucket))
		retired = b != nil && b.Get([]byte(filepath.Base(directory))) != nil
		return nil
	})
	if err != nil || retired {
		lock.Unlock()
		return nil, errors.Join(err, errors.New("本机精确副本目录已永久退役或无法读取退役状态"))
	}
	return lock.Unlock, nil
}

func (r *Runtime) replicaLifecycleLock(directory string) *sync.Mutex {
	digest := sha256.Sum256([]byte(directory))
	return &r.replicaLifecycle[int(digest[0])%len(r.replicaLifecycle)]
}
