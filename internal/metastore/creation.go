package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func creationCurrentKey(uid queue.QueueUID) []byte { return append([]byte{0}, []byte(uid)...) }
func creationRecordKey(uid queue.QueueUID, attempt meta.AttemptID) []byte {
	key := append([]byte{1}, []byte(uid)...)
	key = append(key, 0)
	return append(key, attempt[:]...)
}
func readinessRecordKey(attempt meta.AttemptID, partition queue.PartitionUID, replica uint64) []byte {
	key := append([]byte(nil), attempt[:]...)
	key = append(key, []byte(partition)...)
	key = append(key, 0)
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], replica)
	return append(key, encoded[:]...)
}

func validateCreationState(tx *bolt.Tx, logical meta.StateMeta) error {
	attempts := tx.Bucket(bucketCreationAttempts)
	receipts := tx.Bucket(bucketReplicaReadiness)
	if attempts == nil || receipts == nil {
		return errors.New("creation/readiness bucket 缺失")
	}
	records := make(map[string]meta.CreationRecord)
	latest := make(map[queue.QueueUID]meta.CreationRecord)
	pointers := make(map[queue.QueueUID]meta.AttemptID)
	numbers := make(map[queue.QueueUID]map[uint64]struct{})
	byQueue := make(map[queue.QueueUID][]meta.CreationRecord)
	c := attempts.Cursor()
	for key, value := c.First(); key != nil; key, value = c.Next() {
		if len(key) == 0 {
			return errors.New("creation_attempts 含空 key")
		}
		if key[0] == 0 {
			uid := queue.QueueUID(string(key[1:]))
			if !validStateIdentityText(string(uid)) || len(value) != 16 {
				return errors.New("current creation 指针 key/value 无效")
			}
			var attempt meta.AttemptID
			copy(attempt[:], value)
			if _, duplicate := pointers[uid]; duplicate {
				return errors.New("Queue 存在重复 current creation 指针")
			}
			pointers[uid] = attempt
			continue
		}
		if key[0] != 1 {
			return errors.New("creation_attempts 含未知 key 类型")
		}
		sep := len(key) - 17
		if sep <= 1 || key[sep] != 0 {
			return errors.New("creation attempt key 格式无效")
		}
		var record meta.CreationRecord
		if err := decodeState(value, &record); err != nil {
			return err
		}
		uid := queue.QueueUID(string(key[1:sep]))
		var attempt meta.AttemptID
		copy(attempt[:], key[sep+1:])
		if record.QueueUID != uid || record.AttemptID != attempt || record.Validate() != nil {
			return errors.New("CreationRecord key 或对象无效")
		}
		if _, exists := records[creationRecordIdentity(uid, attempt)]; exists {
			return errors.New("CreationRecord 重复")
		}
		records[creationRecordIdentity(uid, attempt)] = record
		byQueue[uid] = append(byQueue[uid], record)
		if numbers[uid] == nil {
			numbers[uid] = make(map[uint64]struct{})
		}
		if _, duplicate := numbers[uid][record.Number]; duplicate {
			return errors.New("同一 Queue 的 CreationRecord Number 重复")
		}
		numbers[uid][record.Number] = struct{}{}
		if old := latest[uid]; record.Number > old.Number {
			latest[uid] = record
		}
	}
	for uid, values := range numbers {
		var q meta.QueueDefinition
		found, err := readStateValue(tx.Bucket(bucketQueues), []byte(uid), &q)
		if err != nil || !found || q.UID != uid || q.Validate() != nil {
			return errors.Join(err, errors.New("CreationRecord Queue 缺失或无效"))
		}
		if len(values) != int(latest[uid].Number) {
			return errors.New("CreationRecord Number 序列有缺口")
		}
		var targetCount uint64
		for _, partitionUID := range q.Partitions {
			var part meta.PartitionDefinition
			found, err := readStateValue(tx.Bucket(bucketPartitions), []byte(partitionUID), &part)
			if err != nil || !found || part.ValidateFor(q) != nil {
				return errors.Join(err, errors.New("CreationRecord Queue 的 Partition 缺失或无效"))
			}
			targetCount += uint64(len(part.Replicas))
		}
		if targetCount == 0 || targetCount > 3072 {
			return errors.New("CreationRecord 对应的目标副本数无效")
		}
		for _, record := range byQueue[uid] {
			if record.TargetCount != uint32(targetCount) || record.DefinitionRevision > q.Revision {
				return errors.New("CreationRecord 固定头与 Queue 计划不一致")
			}
		}
	}
	for uid, record := range latest {
		attempt, hasPointer := pointers[uid]
		if !hasPointer || attempt != record.AttemptID {
			return errors.New("current creation 索引缺失或不指向最新attempt")
		}
	}
	for uid, attempt := range pointers {
		record, ok := records[creationRecordIdentity(uid, attempt)]
		if !ok || latest[uid].AttemptID != record.AttemptID {
			return errors.New("current creation 指向缺失或非最新 attempt")
		}
	}
	c = receipts.Cursor()
	for key, value := c.First(); key != nil; key, value = c.Next() {
		if len(key) < 16+1+8 {
			return errors.New("readiness key 长度无效")
		}
		sep := bytes.LastIndexByte(key[16:len(key)-8], 0)
		if sep < 0 {
			return errors.New("readiness key 缺少分隔符")
		}
		var attempt meta.AttemptID
		copy(attempt[:], key[:16])
		partUID := queue.PartitionUID(string(key[16 : 16+sep]))
		replica := binary.BigEndian.Uint64(key[len(key)-8:])
		var receipt meta.ReplicaReadiness
		if err := decodeState(value, &receipt); err != nil {
			return err
		}
		if receipt.AttemptID != attempt || receipt.Scope.PartitionUID != partUID || receipt.ReplicaID != replica || receipt.Validate() != nil {
			return errors.New("ReplicaReadiness key 或对象无效")
		}
		if _, ok := records[creationRecordIdentity(queue.QueueUID(receipt.Scope.QueueUID), attempt)]; !ok {
			return errors.New("ReplicaReadiness 引用的attempt缺失")
		}
		var q meta.QueueDefinition
		found, err := readStateValue(tx.Bucket(bucketQueues), []byte(receipt.Scope.QueueUID), &q)
		if err != nil || !found || q.UID != queue.QueueUID(receipt.Scope.QueueUID) {
			return errors.Join(err, errors.New("ReplicaReadiness Queue 缺失或损坏"))
		}
		var p meta.PartitionDefinition
		found, err = readStateValue(tx.Bucket(bucketPartitions), []byte(partUID), &p)
		if err != nil || !found || p.QueueUID != q.UID || p.OwnerGroupUID != queue.OwnerGroupUID(receipt.Scope.OwnerGroupUID) {
			return errors.Join(err, errors.New("ReplicaReadiness placement关联无效"))
		}
		placements := p.Replicas
		if p.PlacementEpoch != receipt.PlacementEpoch {
			v := &boltReadView{tx: tx, meta: logical}
			cut, found, err := readCurrentCutover(v, p)
			if err != nil || !found {
				return errors.Join(err, errors.New("历史回执所属放置缺少持久切换来源"))
			}
			g, ok := v.ReplacementGenesis(cut.Intent)
			if !ok || g.PlacementEpoch != receipt.PlacementEpoch || g.Digest != receipt.GenesisDigest {
				return errors.Join(v.Error(), errors.New("历史 readiness 与原 Genesis 不符"))
			}
			placements = g.Replicas
		}
		matched := false
		for _, placement := range placements {
			if placement.ReplicaID == replica && placement.NodeUID == receipt.NodeUID {
				matched = true
				break
			}
		}
		if !matched {
			return errors.New("ReplicaReadiness node/replica映射无效")
		}
		if receipt.Scope.ClusterUID != string(logical.ClusterUID) {
			return errors.New("ReplicaReadiness cluster scope 无效")
		}
	}
	return nil
}

func creationRecordIdentity(uid queue.QueueUID, attempt meta.AttemptID) string {
	return string(uid) + "\x00" + string(attempt[:])
}

func validateCreationBatchWrites(tx *bolt.Tx, batch meta.MutationBatch) error {
	for _, record := range batch.CreationWrites {
		key := creationRecordKey(record.QueueUID, record.AttemptID)
		if tx.Bucket(bucketCreationAttempts).Get(key) != nil {
			return errors.New("creation attempt 已存在")
		}
		if current := tx.Bucket(bucketCreationAttempts).Get(creationCurrentKey(record.QueueUID)); current != nil {
			var old meta.AttemptID
			if len(current) != 16 {
				return errors.New("current creation 指针损坏")
			}
			copy(old[:], current)
			var previous meta.CreationRecord
			found, err := readStateValue(tx.Bucket(bucketCreationAttempts), creationRecordKey(record.QueueUID, old), &previous)
			if err != nil || !found {
				return errors.Join(err, errors.New("current creation 目标损坏"))
			}
			if record.Number != previous.Number+1 {
				return errors.New("creation attempt Number 未递增")
			}
		} else if record.Number != 1 {
			return errors.New("首个 creation attempt Number 必须为1")
		}
	}
	for _, receipt := range batch.ReadinessWrites {
		key := readinessRecordKey(receipt.AttemptID, receipt.Scope.PartitionUID, receipt.ReplicaID)
		if tx.Bucket(bucketReplicaReadiness).Get(key) != nil {
			return errors.New("副本 readiness 已存在")
		}
	}
	return nil
}
