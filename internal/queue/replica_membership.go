package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"unicode"
)

// ReplicaMember是数据组永久成员映射，不表示节点当前具备业务资格。
type ReplicaMember struct {
	NodeUID   string
	ReplicaID uint64
}

func membershipTextValid(value string) bool {
	if !serviceFenceTextValid(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validateReplicaMembers(members []ReplicaMember) error {
	if len(members) != 1 && len(members) != 3 {
		return errors.New("副本集合必须为RF1或RF3")
	}
	nodes := make(map[string]bool, len(members))
	for i, m := range members {
		if !membershipTextValid(m.NodeUID) || m.ReplicaID == 0 || nodes[m.NodeUID] || i > 0 && members[i-1].ReplicaID >= m.ReplicaID {
			return errors.New("副本映射不是规范唯一集合")
		}
		nodes[m.NodeUID] = true
	}
	return nil
}

// ReplicaPlacementDigest保留Meta现有长度前缀/大端二进制规范，作为控制面和数据面的共同规则。
func ReplicaPlacementDigest(q QueueUID, p PartitionUID, g OwnerGroupUID, epoch uint64, state string, members []ReplicaMember) ([32]byte, error) {
	if !membershipTextValid(string(q)) || !membershipTextValid(string(p)) || !membershipTextValid(string(g)) || epoch == 0 || state != "ACTIVE" && state != "CREATING" || validateReplicaMembers(members) != nil {
		return [32]byte{}, errors.New("placement摘要输入无效")
	}
	h := sha256.New()
	integer := func(n uint64) { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); _, _ = h.Write(b[:]) }
	text := func(s string) { integer(uint64(len(s))); _, _ = h.Write([]byte(s)) }
	text("rivetmq.service.placement.v1")
	text(string(p))
	text(string(q))
	text(string(g))
	integer(epoch)
	text(state)
	integer(uint64(len(members)))
	for _, m := range members {
		text(m.NodeUID)
		integer(m.ReplicaID)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// ReplicaMembershipPlan是固定一次替换的数据合同；初始接纳仍须验证原Meta授权证明。
type ReplicaMembershipPlan struct {
	OperationID                string
	AttemptID                  [16]byte
	MetaPlanDigest             [32]byte
	MetaPosition               Position
	SourceTarget, TargetTarget ServiceTarget
	Source, Target             [3]ReplicaMember
	OldReplicaID, NewReplicaID uint64
	GenesisPosition            Position
	GenesisPeers               [3]uint64
}

func (p ReplicaMembershipPlan) Clone() ReplicaMembershipPlan {

	return p
}

func (p ReplicaMembershipPlan) Validate() error {
	if !membershipTextValid(p.OperationID) || !membershipTextValid(p.SourceTarget.ClusterUID) || !membershipTextValid(p.SourceTarget.MetaGroupUID) || p.AttemptID == ([16]byte{}) || p.MetaPlanDigest == ([32]byte{}) || p.MetaPosition.Index == 0 || p.MetaPosition.Ordinal != 0 || p.GenesisPosition.Index == 0 || p.GenesisPosition.Ordinal != 0 || p.SourceTarget.Validate() != nil || p.TargetTarget.Validate() != nil || validateReplicaMembers(p.Source[:]) != nil || validateReplicaMembers(p.Target[:]) != nil {
		return errors.New("成员合同来源或固定集合无效")
	}
	for i, id := range p.GenesisPeers {
		if id == 0 || i > 0 && p.GenesisPeers[i-1] >= id || id == p.NewReplicaID {
			return errors.New("成员合同原Genesis身份无效或复用原ID")
		}
	}
	want := p.SourceTarget
	want.PlacementEpoch++
	want.PlacementDigest = p.TargetTarget.PlacementDigest
	if p.SourceTarget.PlacementEpoch == ^uint64(0) || want != p.TargetTarget || p.OldReplicaID == 0 || p.NewReplicaID == 0 || p.OldReplicaID == p.NewReplicaID {
		return errors.New("成员合同scope或placement未严格递增")
	}
	oldFound, newFound := false, false
	for _, source := range p.Source {
		if source.ReplicaID == p.NewReplicaID {
			return errors.New("目标ReplicaID已经属于源集合")
		}
		if source.ReplicaID == p.OldReplicaID {
			oldFound = true
			continue
		}
		if !slices.Contains(p.Target[:], source) {
			return errors.New("成员合同改变了其他副本")
		}
	}
	for _, target := range p.Target {
		if target.ReplicaID == p.OldReplicaID {
			return errors.New("旧ReplicaID仍在目标集合")
		}
		if target.ReplicaID == p.NewReplicaID {
			newFound = true
			for _, source := range p.Source {
				if source.NodeUID == target.NodeUID {
					return errors.New("新目标复用源NodeUID")
				}
			}
		}
	}
	if !oldFound || !newFound {
		return errors.New("成员合同没有精确替换一个副本")
	}
	for _, entry := range []struct {
		target  ServiceTarget
		members []ReplicaMember
	}{{p.SourceTarget, p.Source[:]}, {p.TargetTarget, p.Target[:]}} {
		digest, err := ReplicaPlacementDigest(entry.target.QueueUID, entry.target.PartitionUID, entry.target.OwnerGroupUID, entry.target.PlacementEpoch, "ACTIVE", entry.members)
		if err != nil || digest != entry.target.PlacementDigest {
			return errors.New("成员合同placement摘要不一致")
		}
	}
	return nil
}

func (p ReplicaMembershipPlan) Digest() ([32]byte, error) {
	if err := p.Validate(); err != nil {
		return [32]byte{}, err
	}
	data, err := json.Marshal(p)
	if err != nil || len(data) > 16<<10 {
		return [32]byte{}, errors.New("成员合同编码超过16KiB预算")
	}
	return sha256.Sum256(append([]byte("rivetmq.data.membership-plan.v1\x00"), data...)), nil
}

type ReplicaMembershipPhase uint8

const (
	ReplicaMembershipPrepared ReplicaMembershipPhase = iota + 1
	ReplicaMembershipLearner
	ReplicaMembershipJoint
	ReplicaMembershipSwitched
)

type ReplicaMembershipRecord struct {
	Plan                               ReplicaMembershipPlan
	Digest                             [32]byte
	Phase                              ReplicaMembershipPhase
	Prepared, Learner, Joint, Switched Position
	Floor                              ServiceTarget
}

func (r ReplicaMembershipRecord) Clone() ReplicaMembershipRecord { r.Plan = r.Plan.Clone(); return r }

func (r ReplicaMembershipRecord) LastPosition() Position {
	switch r.Phase {
	case ReplicaMembershipPrepared:
		return r.Prepared
	case ReplicaMembershipLearner:
		return r.Learner
	case ReplicaMembershipJoint:
		return r.Joint
	case ReplicaMembershipSwitched:
		return r.Switched
	}
	return Position{}
}

func (r ReplicaMembershipRecord) Validate() error {
	digest, err := r.Plan.Digest()
	if err != nil || digest != r.Digest || r.Phase < ReplicaMembershipPrepared || r.Phase > ReplicaMembershipSwitched {
		return errors.New("成员记录合同或阶段无效")
	}
	previous := r.Plan.GenesisPosition.Index
	for i, at := range []Position{r.Prepared, r.Learner, r.Joint, r.Switched} {
		if i < int(r.Phase) {
			if at.Ordinal != 0 || at.Index <= previous {
				return errors.New("成员步骤位置未严格递增")
			}
			previous = at.Index
		} else if at != (Position{}) {
			return errors.New("成员记录包含未来步骤")
		}
	}
	want := r.Plan.SourceTarget
	if r.Phase == ReplicaMembershipSwitched {
		want = r.Plan.TargetTarget
	}
	if r.Floor != want {
		return errors.New("成员记录floor与实际阶段不一致")
	}
	return nil
}

func NewReplicaMembershipRecord(plan ReplicaMembershipPlan, at Position) (ReplicaMembershipRecord, error) {
	digest, err := plan.Digest()
	if err != nil {
		return ReplicaMembershipRecord{}, err
	}
	r := ReplicaMembershipRecord{Plan: plan.Clone(), Digest: digest, Phase: ReplicaMembershipPrepared, Prepared: at, Floor: plan.SourceTarget}
	if err := r.Validate(); err != nil {
		return ReplicaMembershipRecord{}, err
	}
	return r, nil
}

func (r ReplicaMembershipRecord) Advance(phase ReplicaMembershipPhase, at Position) (ReplicaMembershipRecord, error) {
	if r.Validate() != nil || phase != r.Phase+1 || phase > ReplicaMembershipSwitched || at.Ordinal != 0 || at.Index <= r.LastPosition().Index {
		return ReplicaMembershipRecord{}, errors.New("成员步骤跳跃或位置回退")
	}
	next := r.Clone()
	next.Phase = phase
	switch phase {
	case ReplicaMembershipLearner:
		next.Learner = at
	case ReplicaMembershipJoint:
		next.Joint = at
	case ReplicaMembershipSwitched:
		next.Switched = at
		next.Floor = r.Plan.TargetTarget
	}
	if err := next.Validate(); err != nil {
		return ReplicaMembershipRecord{}, err
	}
	return next, nil
}
