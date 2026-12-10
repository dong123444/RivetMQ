package meta

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

type AttemptID [16]byte

type InitReceipt struct {
	NodeUID   NodeUID
	Revision  uint64
	Endpoints EndpointSet
	Binding   CertificateBinding
	BootID    [16]byte
	Nonce     [16]byte
	Capacity  uint32
}

type ActivateNodeInput struct {
	NodeUID          NodeUID
	ExpectedRevision uint64
	Receipt          InitReceipt
}

type BeginQueueCreationInput struct {
	QueueUID         queue.QueueUID
	ExpectedRevision uint64
	AttemptID        AttemptID
	PlanDigest       [32]byte
}

type CreationRecord struct {
	QueueUID           queue.QueueUID
	AttemptID          AttemptID
	Number             uint64
	DefinitionRevision uint64
	PlanDigest         [32]byte
	TargetCount        uint32
}

type ReplicaReadiness struct {
	AttemptID       AttemptID
	Scope           logcodec.Scope
	NodeUID         NodeUID
	ReplicaID       uint64
	PlacementEpoch  uint64
	BootID          [16]byte
	RunID           [16]byte
	Nonce           [16]byte
	RuntimeEpoch    uint64
	CommitIndex     uint64
	AppliedIndex    uint64
	PersistedIndex  uint64
	GenesisPosition queue.Position
	AppliedTerm     uint64
	GenesisDigest   [32]byte
	ConfState       raftpb.ConfState
	Enabled         bool
	RebuildComplete bool
}

type RecordReplicaReadyInput struct{ Receipt ReplicaReadiness }

type ActivateQueueCreationInput struct {
	QueueUID         queue.QueueUID
	AttemptID        AttemptID
	ExpectedRevision uint64
	ReceiptDigest    [32]byte
}

type ReadinessView interface {
	ReadView
	Creation(queue.QueueUID) (CreationRecord, bool)
	CreationAttempt(queue.QueueUID, AttemptID) (CreationRecord, bool)
	Readiness(AttemptID, queue.PartitionUID, uint64) (ReplicaReadiness, bool)
}

func (r InitReceipt) Validate() error {
	if err := validateMetaText(string(r.NodeUID), 1, 128); err != nil {
		return fmt.Errorf("Node UID 无效: %w", err)
	}
	if r.Revision == 0 || r.Capacity == 0 || r.BootID == ([16]byte{}) || r.Nonce == ([16]byte{}) {
		return errors.New("初始化回执 revision、capacity、BootID 和 nonce 必须非零")
	}
	if err := r.Endpoints.Validate(); err != nil {
		return err
	}
	return r.Binding.Validate()
}

func (r ReplicaReadiness) Clone() ReplicaReadiness {
	r.ConfState.Voters = cloneUint64s(r.ConfState.Voters)
	r.ConfState.Learners = cloneUint64s(r.ConfState.Learners)
	r.ConfState.VotersOutgoing = cloneUint64s(r.ConfState.VotersOutgoing)
	r.ConfState.LearnersNext = cloneUint64s(r.ConfState.LearnersNext)
	return r
}

func cloneUint64s(values []uint64) []uint64 {
	if values == nil {
		return nil
	}
	return append([]uint64(nil), values...)
}

func creationKey(queueUID queue.QueueUID, attemptID AttemptID) string {
	return string(queueUID) + "\x00" + string(attemptID[:])
}
func readinessKey(attemptID AttemptID, partitionUID queue.PartitionUID, replicaID uint64) string {
	return string(attemptID[:]) + "\x00" + string(partitionUID) + "\x00" + strconv.FormatUint(replicaID, 10)
}

func (r ReplicaReadiness) Validate() error {
	if r.AttemptID == (AttemptID{}) || r.PlacementEpoch == 0 {
		return errors.New("副本回执 attempt 或 scope 不完整")
	}
	for _, field := range []struct{ name, value string }{{"Cluster UID", r.Scope.ClusterUID}, {"Queue UID", string(r.Scope.QueueUID)}, {"Partition UID", string(r.Scope.PartitionUID)}, {"OwnerGroup UID", string(r.Scope.OwnerGroupUID)}} {
		if err := validateMetaText(field.value, 1, 128); err != nil {
			return fmt.Errorf("%s 无效: %w", field.name, err)
		}
	}
	if err := validateMetaText(string(r.NodeUID), 1, 128); err != nil {
		return fmt.Errorf("Node UID 无效: %w", err)
	}
	if r.ReplicaID == 0 || r.BootID == ([16]byte{}) || r.RunID == ([16]byte{}) || r.Nonce == ([16]byte{}) || r.RuntimeEpoch == 0 {
		return errors.New("副本回执身份、epoch 和 nonce 必须非零")
	}
	if r.GenesisPosition.Index == 0 || r.GenesisPosition.Ordinal != 0 || r.CommitIndex < r.AppliedIndex || r.AppliedIndex < r.GenesisPosition.Index || r.PersistedIndex < r.AppliedIndex || r.AppliedTerm == 0 || r.GenesisDigest == ([32]byte{}) {
		return errors.New("副本回执 Genesis、commit、applied、persisted 或 term 不满足初始化条件")
	}
	if !r.Enabled || !r.RebuildComplete {
		return errors.New("副本回执要求 enabled 和 rebuild complete")
	}
	if len(r.ConfState.Voters) == 0 || len(r.ConfState.Learners) != 0 || len(r.ConfState.VotersOutgoing) != 0 || len(r.ConfState.LearnersNext) != 0 || r.ConfState.AutoLeave {
		return errors.New("副本回执 ConfState 不能包含 learner 或 joint 状态")
	}
	for i, id := range r.ConfState.Voters {
		if id == 0 || i > 0 && r.ConfState.Voters[i-1] >= id {
			return errors.New("副本回执 voters 必须非零且严格升序")
		}
	}
	return nil
}

func (r CreationRecord) Validate() error {
	if err := validateMetaText(string(r.QueueUID), 1, 128); err != nil {
		return err
	}
	if r.AttemptID == (AttemptID{}) || r.Number == 0 || r.DefinitionRevision == 0 || r.PlanDigest == ([32]byte{}) || r.TargetCount == 0 || r.TargetCount > 3072 {
		return errors.New("CreationRecord 固定头字段无效")
	}
	return nil
}

func PlanDigest(definition QueueDefinition, partitions []PartitionDefinition) ([32]byte, error) {
	if err := definition.Validate(); err != nil {
		return [32]byte{}, err
	}
	if len(partitions) != len(definition.Partitions) || len(partitions) == 0 {
		return [32]byte{}, errors.New("计划分区集合不完整")
	}
	copyParts := make([]PartitionDefinition, len(partitions))
	for i := range partitions {
		copyParts[i] = partitions[i].Clone()
	}
	sort.Slice(copyParts, func(i, j int) bool { return bytes.Compare([]byte(copyParts[i].UID), []byte(copyParts[j].UID)) < 0 })
	for i, part := range copyParts {
		if err := part.ValidateFor(definition); err != nil {
			return [32]byte{}, err
		}
		if part.State != PartitionCreating || part.PlacementEpoch == 0 {
			return [32]byte{}, errors.New("计划分区必须处于 CREATING 且 placement epoch 非零")
		}
		if i > 0 && copyParts[i-1].UID == part.UID {
			return [32]byte{}, errors.New("计划分区 UID 重复")
		}
		sort.Slice(part.Replicas, func(i, j int) bool {
			if part.Replicas[i].ReplicaID != part.Replicas[j].ReplicaID {
				return part.Replicas[i].ReplicaID < part.Replicas[j].ReplicaID
			}
			return bytes.Compare([]byte(part.Replicas[i].NodeUID), []byte(part.Replicas[j].NodeUID)) < 0
		})
		for j := 1; j < len(part.Replicas); j++ {
			if part.Replicas[j-1].ReplicaID == part.Replicas[j].ReplicaID || part.Replicas[j-1].NodeUID == part.Replicas[j].NodeUID {
				return [32]byte{}, errors.New("计划副本标识重复")
			}
		}
	}
	for i := range copyParts {
		if copyParts[i].UID != definition.Partitions[i] {
			return [32]byte{}, errors.New("计划分区必须按 Queue 定义顺序输入")
		}
	}
	data, err := json.Marshal(struct {
		Domain     string
		Definition QueueDefinition
		Partitions []PartitionDefinition
	}{"rivetmq.meta.plan.v2", definition.Clone(), copyParts})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}

func ReadinessDigest(receipts []ReplicaReadiness) ([32]byte, error) {
	if len(receipts) == 0 || len(receipts) > 3072 {
		return [32]byte{}, errors.New("副本回执集合数量无效")
	}
	ordered := make([]ReplicaReadiness, len(receipts))
	for i := range receipts {
		if err := receipts[i].Validate(); err != nil {
			return [32]byte{}, err
		}
		ordered[i] = receipts[i].Clone()
		if i > 0 && (ordered[i].AttemptID != ordered[0].AttemptID || ordered[i].Scope.ClusterUID != ordered[0].Scope.ClusterUID || ordered[i].Scope.QueueUID != ordered[0].Scope.QueueUID) {
			return [32]byte{}, errors.New("回执集合必须属于同一 attempt、cluster 和 queue")
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Scope.PartitionUID != ordered[j].Scope.PartitionUID {
			return bytes.Compare([]byte(ordered[i].Scope.PartitionUID), []byte(ordered[j].Scope.PartitionUID)) < 0
		}
		return ordered[i].ReplicaID < ordered[j].ReplicaID
	})
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].Scope.PartitionUID == ordered[i].Scope.PartitionUID && ordered[i-1].ReplicaID == ordered[i].ReplicaID {
			return [32]byte{}, errors.New("副本回执集合包含重复目标")
		}
	}
	data, err := json.Marshal(struct {
		Domain   string
		Receipts []ReplicaReadiness
	}{"rivetmq.meta.readiness.v2", ordered})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}

// GenesisDigest 返回由已验证数据 scope 和固定初始成员确定的语义摘要。
// 它不包含 Genesis 日志位置；位置由各副本实际 StateMeta 回执提供。
func GenesisDigest(scope logcodec.Scope, peers []uint64) ([32]byte, error) {
	for _, field := range []struct{ name, value string }{{"Cluster UID", scope.ClusterUID}, {"Queue UID", string(scope.QueueUID)}, {"OwnerGroup UID", string(scope.OwnerGroupUID)}, {"Partition UID", string(scope.PartitionUID)}} {
		if err := validateMetaText(field.value, 1, 128); err != nil {
			return [32]byte{}, fmt.Errorf("%s 无效: %w", field.name, err)
		}
	}
	if len(peers) == 0 || len(peers) > 64 {
		return [32]byte{}, errors.New("Genesis 初始成员数量无效")
	}
	ordered := append([]uint64(nil), peers...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	for i, peer := range ordered {
		if peer == 0 || i > 0 && ordered[i-1] == peer {
			return [32]byte{}, errors.New("Genesis 初始成员必须非零且唯一")
		}
	}
	data, err := json.Marshal(struct {
		Domain string
		Scope  logcodec.Scope
		Peers  []uint64
	}{"RivetMQ/data-genesis-semantic/v1", scope, ordered})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}
