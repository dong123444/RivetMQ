package raftplane

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const maxSecurityControlQueues = 1024

// AuthorityRequest 请求一份覆盖完整目标队列集合的单事务安全快照。
type AuthorityRequest struct {
	Claim     meta.ServiceClaim
	Use       meta.AuthorityUse
	Instance  meta.ServiceInstanceID
	PublicKey [32]byte
	QueueUIDs []queue.QueueUID
}

func (r AuthorityRequest) Validate(header Header) error {
	if r.Claim.Validate() != nil || r.Claim.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || r.Claim.MetaGroupUID != meta.MetaGroupUID(header.Scope.MetaGroupUID) || r.Claim.Instance != r.Instance || r.Claim.PublicKey != r.PublicKey || r.Use != meta.AuthorityManagement && r.Use != meta.AuthorityData {
		return errors.New("AUTHORITY完整claim或用途不匹配")
	}
	if header.Scope.Kind != "META" || r.Instance.Validate() != nil || r.Instance.NodeUID != meta.NodeUID(header.FromNode) || r.Instance.BootID != header.BootID || r.PublicKey == ([32]byte{}) || len(r.QueueUIDs) > maxSecurityControlQueues {
		return errors.New("AUTHORITY 身份、scope 或资源数无效")
	}
	for i, uid := range r.QueueUIDs {
		if uid == "" || len(uid) > 128 || i > 0 && r.QueueUIDs[i-1] >= uid {
			return errors.New("AUTHORITY QueueUID 必须规范排序、唯一且有界")
		}
	}
	return nil
}
