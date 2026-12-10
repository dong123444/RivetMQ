package metastore

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

const QueryOwnDataControl QueryKind = "OWN_DATA_CONTROL"

// OwnDataControlQuery只确认单个本机目标，不授予任意Meta读取或写入权限。
type OwnDataControlQuery struct {
	Coordinator  meta.ServiceClaim
	QueueUID     queue.QueueUID
	PartitionUID queue.PartitionUID
	AttemptID    meta.AttemptID
	Target       *meta.ServiceTargetControl
	Retirement   *meta.ServiceRetirementControl `json:",omitempty"`
}

type OwnDataControlContext struct {
	RequestDigest   [32]byte
	CoordinatorNode meta.NodeRecord
}

func (q OwnDataControlQuery) Clone() OwnDataControlQuery {
	if q.Target != nil {
		x := q.Target.Clone()
		q.Target = &x
	}
	if q.Retirement != nil {
		x := q.Retirement.Clone()
		q.Retirement = &x
	}
	return q
}

func (q OwnDataControlQuery) Validate(owner meta.ServiceClaim) error {
	if owner.Validate() != nil || q.Coordinator.Validate() != nil || owner.ClusterUID != q.Coordinator.ClusterUID || owner.MetaGroupUID != q.Coordinator.MetaGroupUID || q.QueueUID == "" || q.PartitionUID == "" {
		return errors.New("本机目标控制身份或范围无效")
	}
	for _, text := range []string{string(q.QueueUID), string(q.PartitionUID)} {
		if !utf8.ValidString(text) || len(text) > 128 || strings.TrimSpace(text) != text {
			return errors.New("本机目标文本无效")
		}
		for _, r := range text {
			if unicode.IsControl(r) {
				return errors.New("本机目标含控制字符")
			}
		}
	}
	if c := q.Retirement; c != nil {
		if q.AttemptID != (meta.AttemptID{}) || q.Target != nil || c.Verify() != nil || c.Coordinator != q.Coordinator || c.Owner != owner.Instance.NodeUID || c.Target.QueueUID != q.QueueUID || c.Target.PartitionUID != q.PartitionUID {
			return errors.New("本机退休控制与原挑战或承载身份不符")
		}
	} else if q.Target == nil {
		if q.AttemptID == (meta.AttemptID{}) {
			return errors.New("本机创建控制缺少固定attempt")
		}
	} else {
		c := q.Target
		if q.AttemptID != (meta.AttemptID{}) || meta.VerifyServiceTargetControl(*c) != nil || c.Coordinator != q.Coordinator || c.Owner != owner.Instance.NodeUID || c.Target.QueueUID != q.QueueUID || c.Target.PartitionUID != q.PartitionUID {
			return errors.New("本机目标控制与原签名或owner不符")
		}
	}
	return nil
}

func OwnDataControlDigest(owner meta.ServiceClaim, q OwnDataControlQuery) ([32]byte, error) {
	if err := q.Validate(owner); err != nil {
		return [32]byte{}, err
	}
	raw, err := json.Marshal(struct {
		Domain string
		Owner  meta.ServiceClaim
		Query  OwnDataControlQuery
	}{"RivetMQ/own-data-control/v1", owner, q})
	if err != nil || len(raw) > 8<<20 {
		return [32]byte{}, errors.New("本机目标控制超过预算")
	}
	return sha256.Sum256(raw), nil
}

func currentDataControlClaim(view *boltReadView, claim meta.ServiceClaim, role meta.NodeRole) (meta.NodeRecord, bool, error) {
	return dataControlClaim(view, claim, role, true)
}

func dataControlClaim(view *boltReadView, claim meta.ServiceClaim, role meta.NodeRole, requireRegistered bool) (meta.NodeRecord, bool, error) {
	if claim.ClusterUID != view.meta.ClusterUID || claim.MetaGroupUID != view.meta.MetaGroupUID {
		return meta.NodeRecord{}, false, nil
	}
	head, found := view.ServiceSession(claim.Instance.NodeUID)
	if !found || head.Instance != claim.Instance || head.PublicKey != claim.PublicKey || head.ClaimActionID != claim.ActionID || head.ClaimPosition != claim.Position {
		return meta.NodeRecord{}, false, view.Error()
	}
	node, found := view.Node(claim.Instance.NodeUID)
	if !found || node.State != meta.NodeActive {
		return meta.NodeRecord{}, false, view.Error()
	}
	attributes, found := view.CatalogAttributes(node.UID)
	if !found || attributes.NodeRevision != node.Revision || attributes.Roles&role != role {
		return meta.NodeRecord{}, false, view.Error()
	}
	service, found := view.ServiceInstance(claim.Instance)
	if !found && requireRegistered || found && (service.PublicKey != claim.PublicKey || service.Stop != nil) {
		return meta.NodeRecord{}, false, view.Error()
	}
	return node, true, view.Error()
}

// 所有来源检查与拓扑投影共用一个原生读事务，不能拼接不同时刻的授权事实。
func readOwnDataControl(tx *bolt.Tx, view *boltReadView, q Query, value ReadValue) (ReadValue, error) {
	control, owner := q.OwnDataControl, q.Authority.Claim
	requireRegistered := control.Retirement == nil
	if _, ok, err := dataControlClaim(view, owner, meta.NodeRoleData, requireRegistered); err != nil || !ok {
		return ReadValue{}, err
	}
	coordinator, ok, err := dataControlClaim(view, control.Coordinator, meta.NodeRoleController, requireRegistered)
	if err != nil || !ok {
		return ReadValue{}, err
	}
	topology, found, err := readQueueTopology(tx, control.QueueUID)
	if err != nil || !found {
		return ReadValue{}, err
	}
	var part *meta.PartitionDefinition
	for i := range topology.Partitions {
		if topology.Partitions[i].UID == control.PartitionUID {
			part = &topology.Partitions[i]
			break
		}
	}
	if part == nil {
		return ReadValue{}, nil
	}
	var replica uint64
	for _, p := range part.Replicas {
		if p.NodeUID == owner.Instance.NodeUID {
			replica = p.ReplicaID
		}
	}
	if replica == 0 {
		return ReadValue{}, nil
	}
	if c := control.Retirement; c != nil {
		if c.ReplicaID != replica {
			return ReadValue{}, nil
		}
		ok, err := validateOwnRetirementControl(view, *c)
		if err != nil || !ok {
			return ReadValue{}, err
		}
	} else if control.Target == nil {
		if topology.Definition.Mode != queue.ModeCreating || topology.Creation == nil || topology.Creation.AttemptID != control.AttemptID || part.State != meta.PartitionCreating {
			return ReadValue{}, nil
		}
	} else {
		c := control.Target
		if _, ok, err := currentDataControlClaim(view, c.Grant.Claim, meta.NodeRoleData); err != nil || !ok {
			return ReadValue{}, err
		}
		original, found := view.ServiceDataGrant(c.Grant.ActionID)
		if err := view.Error(); err != nil {
			return ReadValue{}, err
		}
		if !found || !reflect.DeepEqual(original, c.Grant) || c.OwnerReplicaID != replica || topology.Definition.Mode == queue.ModeCreating || topology.Definition.Mode == queue.ModeDeleted || topology.Definition.LifecycleEpoch != c.Target.LifecycleEpoch || part.State != meta.PartitionActive || part.OwnerGroupUID != c.Target.OwnerGroupUID || part.PlacementEpoch != c.Target.PlacementEpoch {
			return ReadValue{}, nil
		}
		digest, err := meta.ServiceTargetPlacementDigest(*part)
		if err != nil {
			return ReadValue{}, err
		}
		if digest != c.Target.PlacementDigest {
			return ReadValue{}, nil
		}
	}
	digest, err := OwnDataControlDigest(owner, *control)
	if err != nil {
		return ReadValue{}, err
	}
	value.Topology = ptrQueueTopology(topology)
	value.OwnDataControl = &OwnDataControlContext{RequestDigest: digest, CoordinatorNode: coordinator}
	return value, nil
}

func validateOwnRetirementControl(view *boltReadView, c meta.ServiceRetirementControl) (bool, error) {
	voters, err := view.MetaVoterNodes()
	if err != nil || !slices.Contains(voters, c.Coordinator.Instance.NodeUID) || c.BootstrapDigest != view.meta.BootstrapDigest {
		return false, err
	}
	r, found := view.ServiceRetirement(c.Subject.Instance)
	if !found || !c.MatchesRetirement(r) || !slices.Contains(r.Targets, c.OriginalTarget) {
		return false, view.Error()
	}
	head, found := view.ServiceSession(c.Marker.Instance.NodeUID)
	if !found || head.ClusterUID != c.Marker.ClusterUID || head.Instance != c.Marker.Instance || head.PublicKey != c.Marker.PublicKey || head.ClaimActionID != c.Marker.ActionID || head.ClaimPosition != c.Marker.Position {
		return false, view.Error()
	}
	matches, err := meta.ServiceGrantTargetMatches(view, c.Target)
	if err != nil || !matches {
		return false, err
	}
	// 读取事务可以和最后一次切换处于同一 index，证明提交则必须更晚。
	replicas, _, err := view.retirementPlacement(c, queue.Position{Index: view.meta.AppliedPosition.Index, Ordinal: 1})
	return len(replicas) != 0, err
}
