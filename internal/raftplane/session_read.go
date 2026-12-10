package raftplane

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func IsSessionRead(kind ControlKind) bool {
	return kind == ControlAuthority || kind == ControlOwnDataLayout || kind == ControlServiceDiscovery
}

// SessionReadDigest包括完整真实信封与固定查询载荷，签名自身不进入摘要。
func SessionReadDigest(request SessionRequest) ([32]byte, error) {
	if !IsSessionRead(request.Control.Kind) {
		return [32]byte{}, errors.New("该会话不是受控读取")
	}
	if err := request.validatePayload(); err != nil {
		return [32]byte{}, err
	}
	request.ReadProofSignature = nil
	encoded, err := json.Marshal(request)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(append([]byte("rivetmq.node.session-read-request/v1\x00"), encoded...)), nil
}

func validateSessionReadProof(request SessionRequest) error {
	if !IsSessionRead(request.Control.Kind) {
		if len(request.ReadProofSignature) != 0 {
			return errors.New("非读会话混入读证明")
		}
		return nil
	}
	if len(request.ReadProofSignature) != ed25519.SignatureSize {
		return errors.New("受控读缺少当前服务私钥持有证明")
	}
	var claim meta.ServiceClaim
	switch request.Control.Kind {
	case ControlAuthority:
		claim = request.Control.Authority.Claim
	case ControlOwnDataLayout:
		claim = request.Control.Query.Authority.Claim
	case ControlServiceDiscovery:
		claim = request.Control.Query.ManagementClaim
	}
	digest, err := SessionReadDigest(request)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(claim.PublicKey[:]), meta.ServiceSessionReadSigningBytes(digest), request.ReadProofSignature) {
		return errors.New("受控读证明未绑定当前服务公钥或完整请求")
	}
	return nil
}
