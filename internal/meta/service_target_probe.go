package meta

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
)

// ServiceTargetProbe仅是当前报告者的路由提示，不证明fresh quorum或持久授权安装。
// RequestDigest绑定原控制的协调者、完整grant、target、owner及nonce。
type ServiceTargetProbe struct {
	Reporter            ServiceClaim
	RequestDigest       [32]byte
	ReplicaID           uint64
	RunID               [16]byte
	RuntimeEpoch, Term  uint64
	Leader              bool
	ConfigurationDigest [32]byte
	Signature           []byte
}

func (p ServiceTargetProbe) Clone() ServiceTargetProbe {
	p.Signature = append([]byte(nil), p.Signature...)
	return p
}

func ServiceTargetProbeSigningBytes(p ServiceTargetProbe) ([]byte, error) {
	if p.Reporter.Validate() != nil || p.RequestDigest == ([32]byte{}) || p.ReplicaID == 0 || p.RunID == ([16]byte{}) || p.RuntimeEpoch == 0 || p.Term == 0 || p.ConfigurationDigest == ([32]byte{}) || len(p.Signature) != 0 && len(p.Signature) != ed25519.SignatureSize {
		return nil, errors.New("目标路由探测身份或配置不完整")
	}
	h := sha256.New()
	writeClaimText(h, "rivetmq.service.target-probe.v1")
	claim, _ := ServiceClaimDigest(p.Reporter)
	for _, v := range [][]byte{claim[:], p.RequestDigest[:], p.RunID[:], p.ConfigurationDigest[:]} {
		writeClaimBytes(h, v)
	}
	for _, v := range []uint64{p.ReplicaID, p.RuntimeEpoch, p.Term} {
		writeClaimU64(h, v)
	}
	if p.Leader {
		writeClaimU32(h, 1)
	} else {
		writeClaimU32(h, 0)
	}
	return h.Sum(nil), nil
}

func VerifyServiceTargetProbe(p ServiceTargetProbe) error {
	message, err := ServiceTargetProbeSigningBytes(p)
	if err != nil {
		return err
	}
	if len(p.Signature) != ed25519.SignatureSize || !ed25519.Verify(ed25519.PublicKey(p.Reporter.PublicKey[:]), message, p.Signature) {
		return errors.New("目标路由探测签名错误")
	}
	return nil
}
