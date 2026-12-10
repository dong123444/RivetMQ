package meta

import (
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func validateReplicaReplacementAuditResult(a AuditRecord) error {
	r := a.Result
	if a.Kind != CmdBeginReplicaReplacement || !validResultCode(r.Code) || r.ActionID != a.Context.ActionID || r.AuditSequence != a.Sequence || r.AppliedPosition != a.Position {
		return errors.New("成员替换审计结果身份、种类或位置无效")
	}
	if hasForeignAuditSummary(a) {
		return errors.New("成员替换审计不能携带其他命令的摘要字段")
	}
	if validateMetaText(string(r.QueueUID), 1, 128) != nil || r.NodeUID != "" {
		return errors.New("成员替换结果必须绑定 Queue UID")
	}
	if a.BeforeReplicaReplacement != nil {
		return errors.New("成员替换意图不允许覆盖既有记录")
	}
	if r.Code == CodeApplied {
		if a.AfterReplicaReplacement == nil || a.ActionConflict != nil || a.Outcome != nil {
			return errors.New("成功成员替换审计必须只包含 AfterReplicaReplacement")
		}
		record := a.AfterReplicaReplacement
		if err := record.Validate(); err != nil {
			return err
		}
		if record.ActionID != r.ActionID || record.CommitPosition != r.AppliedPosition || record.QueueUID != r.QueueUID || record.QueueRevision != r.Revision {
			return errors.New("成员替换审计结果与 AfterReplicaReplacement 不匹配")
		}
		return nil
	}
	if a.AfterReplicaReplacement != nil {
		return errors.New("成员替换业务拒绝不能写入 replacement 记录")
	}
	if r.Code == CodeConflict && a.ActionConflict != nil {
		if a.ActionConflict.ActionID != r.ActionID || a.ActionConflict.OriginalFingerprint == ([32]byte{}) || a.ActionConflict.AttemptedFingerprint != a.Fingerprint || a.Outcome != nil {
			return errors.New("成员替换 ActionConflict 摘要无效")
		}
		return nil
	}
	if a.ActionConflict != nil || a.Outcome == nil || a.Outcome.Kind != a.Kind || a.Outcome.Code != r.Code || validateMetaText(a.Outcome.Target, 1, 256) != nil {
		return errors.New("成员替换业务拒绝缺少匹配的 Outcome 摘要")
	}
	return nil
}

func hasForeignAuditSummary(a AuditRecord) bool {
	return a.BeforeNode != nil || a.AfterNode != nil || a.BeforeQueue != nil || a.AfterQueue != nil ||
		a.BeforeCreation != nil || a.AfterCreation != nil || a.BeforeReadiness != nil || a.AfterReadiness != nil ||
		a.BeforePartitionsDigest != nil || a.AfterPartitionsDigest != nil || a.BeforeSecurity != nil || a.AfterSecurity != nil ||
		a.BeforeCredential != nil || a.AfterCredential != nil || a.BeforeRole != nil || a.AfterRole != nil ||
		a.BeforeService != nil || a.AfterService != nil || a.AfterEnforcement != nil || len(a.AfterEnforcements) != 0 || a.AfterPolicyRollout != nil
}

const maxReplicaReplacementRecords uint64 = 1024

const replicaReplacementBindingDigestDomain = "rivetmq.meta.replica-replacement.binding.v1"
const replicaReplacementPlanDigestDomain = "rivetmq.meta.replica-replacement.plan.v1"

type BeginReplicaReplacementInput struct {
	QueueUID                   queue.QueueUID
	PartitionUID               queue.PartitionUID
	OwnerGroupUID              queue.OwnerGroupUID
	ExpectedQueueRevision      uint64
	ExpectedLifecycleEpoch     uint64
	ExpectedPlacementEpoch     uint64
	OldNodeUID                 NodeUID
	OldReplicaID               uint64
	TargetNodeUID              NodeUID
	ExpectedTargetNodeRevision uint64
	TargetReplicaID            uint64
	AttemptID                  AttemptID
}

func (in BeginReplicaReplacementInput) Validate() error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{"Queue UID", string(in.QueueUID)},
		{"Partition UID", string(in.PartitionUID)},
		{"OwnerGroup UID", string(in.OwnerGroupUID)},
		{"old Node UID", string(in.OldNodeUID)},
		{"target Node UID", string(in.TargetNodeUID)},
	} {
		if err := validateMetaText(field.value, 1, 128); err != nil {
			return fmt.Errorf("%s 无效: %w", field.name, err)
		}
	}
	if in.ExpectedQueueRevision == 0 || in.ExpectedLifecycleEpoch == 0 || in.ExpectedPlacementEpoch == 0 || in.ExpectedTargetNodeRevision == 0 {
		return errors.New("替换意图 fence/revision 必须大于零")
	}
	if in.OldReplicaID == 0 || in.TargetReplicaID == 0 {
		return errors.New("old/target Replica ID 必须大于零")
	}
	if in.OldNodeUID == in.TargetNodeUID || in.OldReplicaID == in.TargetReplicaID {
		return errors.New("替换目标必须与源 Node UID 和 Replica ID 均不同")
	}
	if in.AttemptID == (AttemptID{}) {
		return errors.New("替换 AttemptID 不能为零")
	}
	return nil
}

func (in BeginReplicaReplacementInput) Clone() BeginReplicaReplacementInput { return in }

type ReplicaReplacementStatus string

const ReplicaReplacementPlanned ReplicaReplacementStatus = "PLANNED"

type ReplicaReplacementRecord struct {
	ActionID             ActionID
	AttemptID            AttemptID
	Revision             uint64
	CommitPosition       queue.Position
	ClusterUID           ClusterUID
	MetaGroupUID         MetaGroupUID
	QueueUID             queue.QueueUID
	PartitionUID         queue.PartitionUID
	OwnerGroupUID        queue.OwnerGroupUID
	QueueRevision        uint64
	LifecycleEpoch       uint64
	SourcePlacementEpoch uint64
	TargetPlacementEpoch uint64
	OldNodeUID           NodeUID
	OldReplicaID         uint64
	TargetNodeUID        NodeUID
	TargetReplicaID      uint64
	TargetNodeRevision   uint64
	TargetEndpoints      EndpointSet
	TargetBinding        CertificateBinding
	TargetBindingDigest  [32]byte
	SourceReplicas       []ReplicaPlacement
	TargetReplicas       []ReplicaPlacement
	PlanDigest           [32]byte
	Status               ReplicaReplacementStatus
}

func (r ReplicaReplacementRecord) Validate() error {
	if err := validateMetaText(string(r.ActionID), 1, 128); err != nil {
		return fmt.Errorf("replacement ActionID 无效: %w", err)
	}
	if r.AttemptID == (AttemptID{}) || r.Revision != 1 {
		return errors.New("replacement AttemptID 或 revision 无效")
	}
	if r.CommitPosition.Index == 0 || r.CommitPosition.Ordinal != 0 {
		return errors.New("replacement commit position 无效")
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"Cluster UID", string(r.ClusterUID)},
		{"MetaGroup UID", string(r.MetaGroupUID)},
		{"Queue UID", string(r.QueueUID)},
		{"Partition UID", string(r.PartitionUID)},
		{"OwnerGroup UID", string(r.OwnerGroupUID)},
		{"old Node UID", string(r.OldNodeUID)},
		{"target Node UID", string(r.TargetNodeUID)},
	} {
		if err := validateMetaText(field.value, 1, 128); err != nil {
			return fmt.Errorf("replacement %s 无效: %w", field.name, err)
		}
	}
	if r.QueueRevision == 0 || r.LifecycleEpoch == 0 || r.SourcePlacementEpoch == 0 || r.TargetNodeRevision == 0 {
		return errors.New("replacement revision/epoch 必须大于零")
	}
	if r.SourcePlacementEpoch == math.MaxUint64 || r.TargetPlacementEpoch != r.SourcePlacementEpoch+1 {
		return errors.New("replacement target placement epoch 必须恰为 source epoch 加一")
	}
	if r.OldReplicaID == 0 || r.TargetReplicaID == 0 || r.OldReplicaID == r.TargetReplicaID || r.OldNodeUID == r.TargetNodeUID {
		return errors.New("replacement old/target 身份无效")
	}
	if err := r.TargetEndpoints.Validate(); err != nil {
		return fmt.Errorf("replacement target endpoints 无效: %w", err)
	}
	if err := r.TargetBinding.Validate(); err != nil {
		return fmt.Errorf("replacement target binding 无效: %w", err)
	}
	if r.TargetBindingDigest != replicaReplacementBindingDigest(r.TargetNodeUID, r.TargetNodeRevision, r.TargetEndpoints, r.TargetBinding) {
		return errors.New("replacement target binding digest 不匹配")
	}
	if err := validateReplacementReplicas(r.SourceReplicas); err != nil {
		return fmt.Errorf("replacement source replicas 无效: %w", err)
	}
	if err := validateReplacementReplicas(r.TargetReplicas); err != nil {
		return fmt.Errorf("replacement target replicas 无效: %w", err)
	}
	if len(r.SourceReplicas) != 3 || len(r.TargetReplicas) != 3 {
		return errors.New("replacement source/target 必须各有三个副本")
	}
	oldCount, targetCount := 0, 0
	for _, replica := range r.SourceReplicas {
		if replica.NodeUID == r.OldNodeUID && replica.ReplicaID == r.OldReplicaID {
			oldCount++
		}
	}
	for _, replica := range r.TargetReplicas {
		if replica.NodeUID == r.TargetNodeUID && replica.ReplicaID == r.TargetReplicaID {
			targetCount++
		}
	}
	if oldCount != 1 || targetCount != 1 {
		return errors.New("replacement 集合必须包含精确的 old 和 target 身份")
	}
	sourceRemainder := make([]ReplicaPlacement, 0, 2)
	targetRemainder := make([]ReplicaPlacement, 0, 2)
	for _, replica := range r.SourceReplicas {
		if replica.NodeUID != r.OldNodeUID || replica.ReplicaID != r.OldReplicaID {
			sourceRemainder = append(sourceRemainder, replica)
		}
	}
	for _, replica := range r.TargetReplicas {
		if replica.NodeUID != r.TargetNodeUID || replica.ReplicaID != r.TargetReplicaID {
			targetRemainder = append(targetRemainder, replica)
		}
	}
	if len(sourceRemainder) != 2 || len(targetRemainder) != 2 || sourceRemainder[0] != targetRemainder[0] || sourceRemainder[1] != targetRemainder[1] {
		return errors.New("replacement target 集合必须恰好替换一个 source 副本")
	}
	if r.Status != ReplicaReplacementPlanned {
		return errors.New("replacement status 必须为 PLANNED")
	}
	if r.PlanDigest != replicaReplacementPlanDigest(r) {
		return errors.New("replacement plan digest 不匹配")
	}
	return nil
}

func (r ReplicaReplacementRecord) Clone() ReplicaReplacementRecord {
	clone := r
	if r.SourceReplicas != nil {
		clone.SourceReplicas = append([]ReplicaPlacement(nil), r.SourceReplicas...)
	}
	if r.TargetReplicas != nil {
		clone.TargetReplicas = append([]ReplicaPlacement(nil), r.TargetReplicas...)
	}
	return clone
}

func validateReplacementReplicas(replicas []ReplicaPlacement) error {
	if len(replicas) != 3 {
		return errors.New("副本集合必须恰有三个元素")
	}
	nodes := make(map[NodeUID]struct{}, len(replicas))
	for i, replica := range replicas {
		if err := validateMetaText(string(replica.NodeUID), 1, 128); err != nil {
			return err
		}
		if replica.ReplicaID == 0 || (i > 0 && replicas[i-1].ReplicaID >= replica.ReplicaID) {
			return errors.New("Replica ID 必须非零且严格升序")
		}
		if _, exists := nodes[replica.NodeUID]; exists {
			return errors.New("Node UID 不能重复")
		}
		nodes[replica.NodeUID] = struct{}{}
	}
	return nil
}

func replicaReplacementBindingDigest(node NodeUID, revision uint64, endpoints EndpointSet, binding CertificateBinding) [32]byte {
	e := newFingerprintEncoder()
	e.text(replicaReplacementBindingDigestDomain)
	e.text(string(node))
	e.u64(revision)
	e.endpoints(endpoints)
	e.binding(binding)
	var digest [32]byte
	copy(digest[:], e.hash.Sum(nil))
	return digest
}

func replicaReplacementPlanDigest(record ReplicaReplacementRecord) [32]byte {
	e := newFingerprintEncoder()
	e.text(replicaReplacementPlanDigestDomain)
	e.text(string(record.ActionID))
	e.bytes(record.AttemptID[:])
	e.u64(record.Revision)
	e.u64(record.CommitPosition.Index)
	e.u32(record.CommitPosition.Ordinal)
	e.text(string(record.ClusterUID))
	e.text(string(record.MetaGroupUID))
	e.text(string(record.QueueUID))
	e.text(string(record.PartitionUID))
	e.text(string(record.OwnerGroupUID))
	e.u64(record.QueueRevision)
	e.u64(record.LifecycleEpoch)
	e.u64(record.SourcePlacementEpoch)
	e.u64(record.TargetPlacementEpoch)
	e.text(string(record.OldNodeUID))
	e.u64(record.OldReplicaID)
	e.text(string(record.TargetNodeUID))
	e.u64(record.TargetReplicaID)
	e.u64(record.TargetNodeRevision)
	e.endpoints(record.TargetEndpoints)
	e.binding(record.TargetBinding)
	e.bytes(record.TargetBindingDigest[:])
	eReplacementReplicas(e, record.SourceReplicas)
	eReplacementReplicas(e, record.TargetReplicas)
	e.text(string(record.Status))
	var digest [32]byte
	copy(digest[:], e.hash.Sum(nil))
	return digest
}

func eReplacementReplicas(e *fingerprintEncoder, replicas []ReplicaPlacement) {
	e.u64(uint64(len(replicas)))
	for _, replica := range replicas {
		e.text(string(replica.NodeUID))
		e.u64(replica.ReplicaID)
	}
}

func replicaIDText(id uint64) string { return strconv.FormatUint(id, 10) }

type MembershipView interface {
	ReadView
	ReplicaReplacement(ActionID) (ReplicaReplacementRecord, bool)
	ActiveReplicaReplacement(queue.PartitionUID) (ReplicaReplacementRecord, bool)
	ReplicaReplacementCount() (uint64, error)
	MetaReplicaIDUsed(uint64) bool
}
