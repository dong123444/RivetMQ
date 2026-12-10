package metastore

import (
	"bytes"
	"errors"
	"slices"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	MaxEnforcementRetirementRows   = 32
	MaxEnforcementRetirementScopes = 128
)

type EnforcementRetirementPhase string

const (
	EnforcementRetirementPending EnforcementRetirementPhase = "PENDING"
	EnforcementRetirementFenced  EnforcementRetirementPhase = "FENCED"
	EnforcementRetirementStopped EnforcementRetirementPhase = "STOPPED"
)

type EnforcementRetirementDetail struct {
	Instance     meta.ServiceInstanceID
	Phase        EnforcementRetirementPhase
	CompletedAt  queue.Position
	MissingCount uint32
	Missing      []queue.ServiceTarget
}

type EnforcementRetirementDetails struct {
	Items     []EnforcementRetirementDetail
	Truncated bool
}

func (d EnforcementRetirementDetails) Clone() EnforcementRetirementDetails {
	d.Items = slices.Clone(d.Items)
	for i := range d.Items {
		d.Items[i].Missing = slices.Clone(d.Items[i].Missing)
	}
	return d
}

// 只投影本工作流的固定目标，并在同一读取事务内计算尚缺的授权范围。
func readEnforcementRetirementDetails(v *boltReadView, record meta.EnforcementRecord) (*EnforcementRetirementDetails, error) {
	var details EnforcementRetirementDetails
	scopeBudget := MaxEnforcementRetirementScopes
	for _, target := range record.Targets {
		item := EnforcementRetirementDetail{Instance: target.Instance}
		switch {
		case target.Fenced != nil:
			item.Phase, item.CompletedAt = EnforcementRetirementFenced, target.Fenced.Position
		case target.Stopped != nil:
			item.Phase = EnforcementRetirementStopped
		case !target.InstallationComplete():
			r, found := v.ServiceRetirement(target.Instance)
			if !found {
				continue
			}
			p, _ := v.ServiceRetirementProgress(target.Instance)
			if p.CompletedAt.Index != 0 || p.Proven >= uint32(len(r.Targets)) {
				return nil, errors.New("工作流缺少已完成退休的原子引用")
			}
			item.Phase, item.MissingCount = EnforcementRetirementPending, uint32(len(r.Targets))-p.Proven
			for i, scope := range r.Targets {
				if len(item.Missing) == scopeBudget {
					break
				}
				if v.tx.Bucket(bucketServiceRetirementProofs).Get(retirementProofKey(target.Instance, uint32(i))) == nil {
					item.Missing = append(item.Missing, scope)
				}
			}
			scopeBudget -= len(item.Missing)
			details.Truncated = details.Truncated || uint32(len(item.Missing)) < item.MissingCount
		default:
			continue
		}
		if len(details.Items) == MaxEnforcementRetirementRows {
			details.Truncated = true
			break
		}
		details.Items = append(details.Items, item)
	}
	if err := v.Error(); err != nil || len(details.Items) == 0 {
		return nil, err
	}
	return &details, nil
}

// ServiceRetirementStatus 返回一个有界原始闭包和仍缺少新鲜观察的精确范围。
type ServiceRetirementStatus struct {
	Record   meta.ServiceRetirementRecord
	Progress meta.ServiceRetirementProgress
	Marker   meta.ServiceClaim
	Missing  []queue.ServiceTarget
	Stopped  bool
}

func (s ServiceRetirementStatus) Clone() ServiceRetirementStatus {
	s.Record = s.Record.Clone()
	s.Missing = slices.Clone(s.Missing)
	return s
}

func readServiceRetirementStatus(v *boltReadView, id meta.ServiceInstanceID, pending bool) (*ServiceRetirementStatus, error) {
	if pending {
		cursor := v.tx.Bucket(bucketPendingServiceRetirements).Cursor()
		var key []byte
		if id == (meta.ServiceInstanceID{}) {
			key, _ = cursor.First()
		} else {
			previous := serviceKey(id)
			key, _ = cursor.Seek(previous)
			if bytes.Equal(previous, key) {
				key, _ = cursor.Next()
			}
		}
		if key == nil {
			return nil, nil
		}
		var err error
		id, err = serviceKeyFromBytes(key)
		if err != nil {
			return nil, err
		}
	}
	r, found := v.ServiceRetirement(id)
	if !found {
		return nil, v.Error()
	}
	p, _ := v.ServiceRetirementProgress(id)
	service, registered := v.ServiceInstance(id)
	s := ServiceRetirementStatus{Record: r, Progress: p, Stopped: registered && service.Stop != nil}
	if pending && s.Stopped {
		return nil, errors.New("真实停止的退休仍出现在待处理索引")
	}
	if p.CompletedAt.Index != 0 {
		if pending {
			return nil, errors.New("完成的退休仍出现在待处理索引")
		}
		return &s, v.Error()
	}
	for i, target := range r.Targets {
		if v.tx.Bucket(bucketServiceRetirementProofs).Get(retirementProofKey(id, uint32(i))) == nil {
			s.Missing = append(s.Missing, target)
		}
	}
	if len(s.Missing) == 0 || uint32(len(s.Missing))+p.Proven != uint32(len(r.Targets)) {
		return nil, errors.New("退休准确缺项与已证明数量不符")
	}
	head, found := v.ServiceSession(id.NodeUID)
	if found {
		s.Marker = meta.ServiceClaim{ClusterUID: head.ClusterUID, MetaGroupUID: r.Subject.MetaGroupUID, Instance: head.Instance, PublicKey: head.PublicKey, ActionID: head.ClaimActionID, Position: head.ClaimPosition}
	}
	return &s, v.Error()
}

func validatePendingServiceRetirements(v *boltReadView) error {
	pending := v.tx.Bucket(bucketPendingServiceRetirements)
	count := 0
	if err := v.tx.Bucket(bucketServiceRetirements).ForEach(func(key, raw []byte) error {
		id, err := serviceKeyFromBytes(key)
		if err != nil {
			return err
		}
		// 生命周期全量校验已经核过闭包；这里只核对派生索引对应性。
		var r meta.ServiceRetirementRecord
		if len(raw) > 8<<20 || decodeState(raw, &r) != nil {
			return errors.New("退休队列包含无效原始闭包")
		}
		if len(r.Targets) == 0 {
			return nil
		}
		p, _ := v.ServiceRetirementProgress(id)
		service, found := v.ServiceInstance(id)
		if p.CompletedAt.Index == 0 && (!found || service.Stop == nil) {
			if !bytes.Equal(pending.Get(key), r.Digest[:]) {
				return errors.New("待收敛索引没有绑定准确的原始退休闭包")
			}
			count++
		}
		return nil
	}); err != nil {
		return err
	}
	cursor := pending.Cursor()
	for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
		count--
	}
	if count != 0 {
		return errors.New("待收敛索引包含无效条目")
	}
	return v.Error()
}
