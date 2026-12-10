package meta

import (
	"crypto/sha256"
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// ServiceRetirementRecord是接管时冻结的完整授权闭包，不是Stop或FENCED完成证明。
// 即使Targets为空，也须由真实Meta审计校验其原始空根后才能完成退休。
type ServiceRetirementRecord struct {
	Subject           ServiceClaim
	Successor         ServiceClaim
	LatestGrant       ServiceGrantHead
	LedgerDigest      [32]byte
	ObservedPositions []queue.Position `json:",omitempty"`
	Targets           []queue.ServiceTarget
	Digest            [32]byte
}

func (r ServiceRetirementRecord) Clone() ServiceRetirementRecord {
	r.ObservedPositions = append([]queue.Position(nil), r.ObservedPositions...)
	r.Targets = append([]queue.ServiceTarget(nil), r.Targets...)
	return r
}

func validServiceSuccessor(old ServiceClaim, lastGrant queue.Position, next ServiceClaim) bool {
	return old.Validate() == nil && next.Validate() == nil && old.ClusterUID == next.ClusterUID && old.MetaGroupUID == next.MetaGroupUID && old.Instance.NodeUID == next.Instance.NodeUID && next.Instance.ServiceEpoch > old.Instance.ServiceEpoch && next.Instance.ServiceEpoch-old.Instance.ServiceEpoch == 1 && next.ActionID != old.ActionID && next.Position.Index > old.Position.Index && next.Position.Index > lastGrant.Index
}

func serviceRetirementDigest(r ServiceRetirementRecord) ([32]byte, error) {
	old := ServiceDataLedger{Claim: r.Subject, Latest: r.LatestGrant, Targets: r.Targets, ObservedPositions: r.ObservedPositions, Digest: r.LedgerDigest}
	if old.Validate() != nil || !validServiceSuccessor(r.Subject, r.LatestGrant.Position, r.Successor) || r.Successor.ActionID == r.LatestGrant.ActionID {
		return [32]byte{}, errors.New("服务退休闭包或接管来源无效")
	}
	next, _ := ServiceClaimDigest(r.Successor)
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.retirement.v1")
	writeClaimBytes(h, r.LedgerDigest[:])
	writeClaimBytes(h, next[:])
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func (r ServiceRetirementRecord) Validate() error {
	d, err := serviceRetirementDigest(r)
	if err != nil {
		return err
	}
	if d != r.Digest {
		return errors.New("服务退休摘要不匹配")
	}
	return nil
}

// FreezeServiceDataLedger与新claim必须最终在同一Meta事务保存，当前只实现确定性转换。
// 真实签名、当前view、原Action审计及活动预算仍由后续Reducer/raw接线负责。
func FreezeServiceDataLedger(current ServiceDataLedger, successor ServiceClaim) (ServiceDataLedger, ServiceRetirementRecord, ResultCode, error) {
	if err := current.Validate(); err != nil {
		return ServiceDataLedger{}, ServiceRetirementRecord{}, "", err
	}
	before := current.Clone()
	if !validServiceSuccessor(current.Claim, current.Latest.Position, successor) || successor.ActionID == current.Latest.ActionID {
		return before, ServiceRetirementRecord{}, CodeInvalidState, nil
	}
	if current.FrozenBy != (ServiceClaim{}) && current.FrozenBy != successor {
		return before, ServiceRetirementRecord{}, CodeConflict, nil
	}
	original := current.Clone()
	original.FrozenBy = ServiceClaim{}
	original.Digest, _ = serviceDataLedgerDigest(original)
	record := ServiceRetirementRecord{Subject: current.Claim, Successor: successor, LatestGrant: current.Latest, LedgerDigest: original.Digest, Targets: append([]queue.ServiceTarget(nil), current.Targets...), ObservedPositions: append([]queue.Position(nil), current.ObservedPositions...)}
	record.Digest, _ = serviceRetirementDigest(record)
	if current.FrozenBy == successor {
		return before, record, CodeAlreadyApplied, nil
	}
	before.FrozenBy = successor
	before.Digest, _ = serviceDataLedgerDigest(before)
	return before, record, CodeApplied, nil
}
