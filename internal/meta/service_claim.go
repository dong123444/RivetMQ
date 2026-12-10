package meta

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// ServiceSessionReadSigningBytes为节点读请求摘要使用独立签名域，不授予写入或其他证明用途。
func ServiceSessionReadSigningBytes(digest [32]byte) []byte {
	return append([]byte("rivetmq.service.session-read/v1\x00"), digest[:]...)
}

type AuthorityUse uint8

const (
	AuthorityManagement AuthorityUse = 1
	AuthorityData       AuthorityUse = 2
)

type ServiceClaim struct {
	ClusterUID   ClusterUID
	MetaGroupUID MetaGroupUID
	Instance     ServiceInstanceID
	PublicKey    [32]byte
	ActionID     ActionID
	Position     queue.Position
}

func (c ServiceClaim) Validate() error {
	if err := validateMetaText(string(c.ClusterUID), 1, 128); err != nil {
		return errors.New("ServiceClaim ClusterUID 无效: " + err.Error())
	}
	if err := validateMetaText(string(c.MetaGroupUID), 1, 128); err != nil {
		return errors.New("ServiceClaim MetaGroupUID 无效: " + err.Error())
	}
	if err := c.Instance.Validate(); err != nil {
		return err
	}
	if c.PublicKey == ([32]byte{}) {
		return errors.New("ServiceClaim PublicKey 不能为空")
	}
	if err := validateMetaText(string(c.ActionID), 1, 128); err != nil {
		return errors.New("ServiceClaim ActionID 无效: " + err.Error())
	}
	if c.Position.Index == 0 || c.Position.Ordinal != 0 {
		return errors.New("ServiceClaim Position 无效")
	}
	return nil
}

// serviceClaimIsCurrent 在实际Meta应用顺序中核对来源，不把合法持钥签名当作claim授予。
func serviceClaimIsCurrent(view ReadView, state StateMeta, claim ServiceClaim) bool {
	if nilReadView(view) || claim.Validate() != nil || claim.ClusterUID != state.ClusterUID || claim.MetaGroupUID != state.MetaGroupUID {
		return false
	}
	sessions, ok := view.(ServiceSessionView)
	if !ok {
		return false
	}
	head, found := sessions.ServiceSession(claim.Instance.NodeUID)
	return found && head.Validate() == nil && head.ClusterUID == claim.ClusterUID &&
		head.Instance == claim.Instance && head.PublicKey == claim.PublicKey &&
		head.ClaimActionID == claim.ActionID && head.ClaimPosition == claim.Position &&
		head.ClaimPosition.Compare(state.AppliedPosition) <= 0
}

// registeredServiceClaimMatches读取原始授予身份；冻结账本仍保留旧代的真实来源。
func registeredServiceClaimMatches(view ReadView, state StateMeta, service ServiceInstanceRecord, claim ServiceClaim) (bool, error) {
	lifecycle, ok := view.(ServiceLifecycleView)
	if !ok || nilInterface(lifecycle) {
		return false, invalidView("已登记服务缺少历史授权读取面")
	}
	ledger, found := lifecycle.ServiceGrantLedger(service.ID)
	if !found || ledger.Validate() != nil || service.Validate() != nil || ledger.Claim.Instance != service.ID || ledger.Claim.PublicKey != service.PublicKey || ledger.Claim.ClusterUID != state.ClusterUID || ledger.Claim.MetaGroupUID != state.MetaGroupUID || ledger.Claim.Position.Compare(service.RegisteredPosition) >= 0 || service.RegisteredPosition.Compare(state.AppliedPosition) > 0 {
		return false, invalidView("已登记服务的原始claim账本缺失或损坏")
	}
	return claim == ledger.Claim, nil
}

// ServiceClaimDigest 对文本字段使用长度前缀，对数值字段使用定长大端编码。
func ServiceClaimDigest(c ServiceClaim) ([32]byte, error) {
	if err := c.Validate(); err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.claim.v1")
	writeClaimText(h, string(c.ClusterUID))
	writeClaimText(h, string(c.MetaGroupUID))
	writeClaimText(h, string(c.Instance.NodeUID))
	writeClaimU64(h, c.Instance.ServiceEpoch)
	writeClaimBytes(h, c.Instance.BootID[:])
	writeClaimBytes(h, c.PublicKey[:])
	writeClaimText(h, string(c.ActionID))
	writeClaimU64(h, c.Position.Index)
	writeClaimU32(h, c.Position.Ordinal)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

func writeClaimText(h hash.Hash, value string) { writeClaimBytes(h, []byte(value)) }
func writeClaimBytes(h hash.Hash, value []byte) {
	writeClaimU32(h, uint32(len(value)))
	_, _ = h.Write(value)
}
func writeClaimU32(h hash.Hash, value uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], value)
	_, _ = h.Write(b[:])
}
func writeClaimU64(h hash.Hash, value uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], value)
	_, _ = h.Write(b[:])
}
