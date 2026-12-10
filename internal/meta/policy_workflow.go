package meta

import (
	"crypto/ed25519"
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type PolicyTarget struct {
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
	Observation   *PolicyObservation
}

func (t PolicyTarget) Clone() PolicyTarget {
	if t.Observation != nil {
		v := t.Observation.Clone()
		t.Observation = &v
	}
	return t
}

type PolicyRolloutRecord struct {
	ActionID           ActionID
	Revision           uint64
	QueueUID           queue.QueueUID
	DefinitionRevision uint64
	PolicyDigest       [32]byte
	CommitPosition     queue.Position
	Targets            []PolicyTarget
}

// PolicyRolloutView 返回完整、有限的未完成 rollout 集合。
type PolicyRolloutView interface {
	PendingPolicyRollouts() ([]PolicyRolloutRecord, error)
}

func (r PolicyRolloutRecord) Clone() PolicyRolloutRecord {
	r.Targets = append([]PolicyTarget(nil), r.Targets...)
	for i := range r.Targets {
		r.Targets[i] = r.Targets[i].Clone()
	}
	return r
}
func (r PolicyRolloutRecord) Validate() error {
	if err := validateMetaText(string(r.ActionID), 1, 128); err != nil {
		return err
	}
	if err := validateMetaText(string(r.QueueUID), 1, 128); err != nil {
		return err
	}
	if r.Revision == 0 || r.DefinitionRevision == 0 || r.PolicyDigest == ([32]byte{}) || r.CommitPosition.Index == 0 || r.CommitPosition.Ordinal != 0 || len(r.Targets) == 0 || len(r.Targets) > maxWorkflowTargets {
		return errors.New("PolicyRolloutRecord 字段或 target 数量无效")
	}
	seenOwners := make(map[queue.OwnerGroupUID]struct{}, len(r.Targets))
	for i, t := range r.Targets {
		if err := validateMetaText(string(t.PartitionUID), 1, 128); err != nil {
			return err
		}
		if err := validateMetaText(string(t.OwnerGroupUID), 1, 128); err != nil {
			return err
		}
		if i > 0 && r.Targets[i-1].PartitionUID >= t.PartitionUID {
			return errors.New("policy rollout targets 必须按 partition 排序且唯一")
		}
		if _, ok := seenOwners[t.OwnerGroupUID]; ok {
			return errors.New("policy rollout owner group 必须唯一")
		}
		seenOwners[t.OwnerGroupUID] = struct{}{}
		if t.Observation != nil {
			if err := VerifyPolicyObservation(*t.Observation); err != nil {
				return err
			}
			if t.Observation.PartitionUID != t.PartitionUID || t.Observation.OwnerGroupUID != t.OwnerGroupUID {
				return errors.New("策略观察目标不匹配")
			}
			if t.Observation.QueueUID != r.QueueUID || t.Observation.DefinitionRevision != r.DefinitionRevision || t.Observation.PolicyDigest != r.PolicyDigest || t.Observation.MetaReadIndex < r.CommitPosition.Index {
				return errors.New("策略观察与 rollout revision/digest/commit position 不匹配")
			}
		}
	}
	return nil
}
func (r PolicyRolloutRecord) Status() WorkflowStatus {
	for _, t := range r.Targets {
		if t.Observation == nil {
			return WorkflowPending
		}
	}
	return WorkflowConverged
}
func (r PolicyRolloutRecord) MissingPartitions() []queue.PartitionUID {
	out := make([]queue.PartitionUID, 0)
	for _, t := range r.Targets {
		if t.Observation == nil {
			out = append(out, t.PartitionUID)
		}
	}
	return out
}

type PolicyObservation struct {
	Claim              ServiceClaim
	Use                AuthorityUse
	ClusterUID         ClusterUID
	QueueUID           queue.QueueUID
	PartitionUID       queue.PartitionUID
	OwnerGroupUID      queue.OwnerGroupUID
	NodeUID            NodeUID
	BootID             [16]byte
	PublicKey          [32]byte
	ReplicaID          uint64
	RunID              [16]byte
	Term               uint64
	LeaderSession      uint64
	MetaReadIndex      uint64
	DefinitionRevision uint64
	PolicyDigest       [32]byte
	Signature          []byte
}

func (o PolicyObservation) Clone() PolicyObservation {
	o.Signature = append([]byte(nil), o.Signature...)
	return o
}
func (o PolicyObservation) Validate() error {
	if err := o.Claim.Validate(); err != nil {
		return err
	}
	if o.Use != AuthorityData || o.Claim.ClusterUID != o.ClusterUID || o.Claim.Instance.NodeUID != o.NodeUID || o.Claim.Instance.BootID != o.BootID || o.Claim.PublicKey != o.PublicKey {
		return errors.New("PolicyObservation claim 身份或 DATA 用途绑定无效")
	}
	for _, v := range []string{string(o.ClusterUID), string(o.QueueUID), string(o.PartitionUID), string(o.OwnerGroupUID), string(o.NodeUID)} {
		if err := validateMetaText(v, 1, 128); err != nil {
			return err
		}
	}
	if o.BootID == ([16]byte{}) || o.PublicKey == ([32]byte{}) || o.ReplicaID == 0 || o.RunID == ([16]byte{}) || o.Term == 0 || o.LeaderSession == 0 || o.MetaReadIndex == 0 || o.DefinitionRevision == 0 || o.PolicyDigest == ([32]byte{}) || len(o.Signature) != 64 {
		return errors.New("PolicyObservation 字段无效")
	}
	return nil
}

func PolicyObservationSigningBytes(o PolicyObservation) []byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.policy.observation.v2")
	digest, _ := ServiceClaimDigest(o.Claim)
	e.bytes(digest[:])
	e.u64(uint64(o.Use))
	e.text(string(o.ClusterUID))
	e.text(string(o.QueueUID))
	e.text(string(o.PartitionUID))
	e.text(string(o.OwnerGroupUID))
	e.text(string(o.NodeUID))
	e.bytes(o.BootID[:])
	e.bytes(o.PublicKey[:])
	e.u64(o.ReplicaID)
	e.bytes(o.RunID[:])
	e.u64(o.Term)
	e.u64(o.LeaderSession)
	e.u64(o.MetaReadIndex)
	e.u64(o.DefinitionRevision)
	e.bytes(o.PolicyDigest[:])
	return e.hash.Sum(nil)
}
func VerifyPolicyObservation(o PolicyObservation) error {
	if err := o.Validate(); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(o.PublicKey[:]), PolicyObservationSigningBytes(o), o.Signature) {
		return errors.New("PolicyObservation 签名无效")
	}
	return nil
}

func policyDigest(p queue.TaskPolicySnapshot) [32]byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.queue.policy.v1")
	e.policy(p)
	var out [32]byte
	copy(out[:], e.hash.Sum(nil))
	return out
}
