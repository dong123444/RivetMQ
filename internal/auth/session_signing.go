package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
)

// SessionSigner 保存当前 boot 的 Ed25519 私钥，不提供序列化接口。
type SessionSigner struct {
	private ed25519.PrivateKey
	public  [32]byte
}

func (*SessionSigner) String() string   { return "SessionSigner{[REDACTED]}" }
func (*SessionSigner) GoString() string { return "SessionSigner{[REDACTED]}" }

// SignSessionRead只签规范读请求摘要，私钥仍由当前进程持有。
func (s *SessionSigner) SignSessionRead(digest [32]byte) ([]byte, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || digest == ([32]byte{}) {
		return nil, errors.New("读请求摘要或当前签名密钥无效")
	}
	return ed25519.Sign(s.private, meta.ServiceSessionReadSigningBytes(digest)), nil
}

// NewSessionSigner 生成仅存内存的当前 boot 签名密钥。
func NewSessionSigner() (*SessionSigner, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	var key [32]byte
	copy(key[:], public)
	return &SessionSigner{private: private, public: key}, nil
}

// PublicKey 返回服务实例登记公钥。
func (s *SessionSigner) PublicKey() [32]byte {
	if s == nil {
		return [32]byte{}
	}
	return s.public
}

// SignServiceTargetControl只签本进程协调身份，不取得目标授权或重试写入。
func (s *SessionSigner) SignServiceTargetControl(input meta.ServiceTargetControl) (meta.ServiceTargetControl, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Coordinator.PublicKey != s.public {
		return meta.ServiceTargetControl{}, errors.New("协调身份与签名密钥不符")
	}
	message, err := meta.ServiceTargetControlSigningBytes(input)
	if err != nil {
		return meta.ServiceTargetControl{}, err
	}
	input = input.Clone()
	input.Signature = ed25519.Sign(s.private, message)
	return input, meta.VerifyServiceTargetControl(input)
}

// SignServiceRetirementControl 只签当前协调实例提供的退休挑战。
func (s *SessionSigner) SignServiceRetirementControl(input meta.ServiceRetirementControl) (meta.ServiceRetirementControl, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Coordinator.PublicKey != s.public {
		return meta.ServiceRetirementControl{}, errors.New("退休协调身份与签名密钥不符")
	}
	message, err := meta.ServiceRetirementControlSigningBytes(input)
	if err != nil {
		return meta.ServiceRetirementControl{}, err
	}
	input = input.Clone()
	input.Signature = ed25519.Sign(s.private, message)
	return input, input.Verify()
}

// SignServiceTargetObservation签署完整观察；调用者须已核当前Meta身份及实际quorum事实。
func (s *SessionSigner) SignServiceTargetObservation(input meta.ServiceTargetObservation) (meta.ServiceTargetObservation, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Reporter.PublicKey != s.public {
		return meta.ServiceTargetObservation{}, errors.New("报告身份与签名密钥不符")
	}
	message, err := meta.ServiceTargetObservationSigningBytes(input)
	if err != nil {
		return meta.ServiceTargetObservation{}, err
	}
	input = input.Clone()
	input.Signature = ed25519.Sign(s.private, message)
	return input, meta.VerifyServiceTargetObservation(input)
}

// SignServiceRetirementEvidence 只签已完成fresh quorum与Meta来源复核的退休观察。
func (s *SessionSigner) SignServiceRetirementEvidence(input meta.ServiceRetirementEvidence) (meta.ServiceRetirementEvidence, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Reporter.PublicKey != s.public {
		return meta.ServiceRetirementEvidence{}, errors.New("退休报告者与当前签名密钥不符")
	}
	message, err := meta.ServiceRetirementEvidenceSigningBytes(input)
	if err != nil {
		return meta.ServiceRetirementEvidence{}, err
	}
	input = input.Clone()
	input.Signature = ed25519.Sign(s.private, message)
	return input, input.Verify()
}

// SignInstall 对 gate 捕获的安装状态进行 domain-separated 签名。
func (s *SessionSigner) SignInstall(receipt meta.ServiceInstallReceipt) (meta.ServiceInstallReceipt, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || receipt.PublicKey != s.public {
		return meta.ServiceInstallReceipt{}, errors.New("签名密钥与实例公钥不匹配")
	}
	receipt.Signature = ed25519.Sign(s.private, meta.ServiceInstallSigningBytes(receipt))
	return receipt, nil
}

// SignServiceDataGrant仅签署当前claim所属公钥的有界原请求，不自动授予任何目标。
func (s *SessionSigner) SignServiceDataGrant(admin meta.AdminContext, input meta.GrantServiceDataInput) (meta.GrantServiceDataInput, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Claim.PublicKey != s.public {
		return meta.GrantServiceDataInput{}, errors.New("授权请求与当前签名密钥不匹配")
	}
	message, err := meta.ServiceDataGrantSigningBytes(admin, input)
	if err != nil {
		return meta.GrantServiceDataInput{}, err
	}
	input = input.Clone()
	input.Signature = ed25519.Sign(s.private, message)
	if err := meta.VerifyServiceDataGrantRequest(admin, input); err != nil {
		return meta.GrantServiceDataInput{}, err
	}
	return input, nil
}

// SignStop 对 gate 捕获的停服状态进行 domain-separated 签名。
func (s *SessionSigner) SignStop(receipt meta.ServiceStopReceipt) (meta.ServiceStopReceipt, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || receipt.PublicKey != s.public {
		return meta.ServiceStopReceipt{}, errors.New("签名密钥与实例公钥不匹配")
	}
	receipt.Signature = ed25519.Sign(s.private, meta.ServiceStopSigningBytes(receipt))
	return receipt, nil
}

// SignRegistration 证明当前 boot 持有登记公钥；调用方应在重试间复用同一 nonce。
func (s *SessionSigner) SignRegistration(cluster meta.ClusterUID, input meta.RegisterServiceInput) (meta.RegisterServiceInput, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || input.Instance.Validate() != nil || input.ProofNonce == ([16]byte{}) || input.PublicKey != ([32]byte{}) && input.PublicKey != s.public {
		return meta.RegisterServiceInput{}, errors.New("服务登记输入与当前 boot 签名密钥不匹配")
	}
	input.PublicKey = s.public
	input.ProofSignature = ed25519.Sign(s.private, meta.ServiceRegistrationSigningBytes(cluster, input))
	return input, nil
}

// SignPolicyObservation 对数据 owner 的策略观察回执签名。
func (s *SessionSigner) SignPolicyObservation(observation meta.PolicyObservation) (meta.PolicyObservation, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || observation.PublicKey != ([32]byte{}) && observation.PublicKey != s.public {
		return meta.PolicyObservation{}, errors.New("签名密钥与策略观察公钥不匹配")
	}
	observation.PublicKey = s.public
	observation.Signature = ed25519.Sign(s.private, meta.PolicyObservationSigningBytes(observation))
	return observation, nil
}

// SignServiceStart 签署当前进程的冻结启动请求，不复用真实服务登记的签名域。
func (s *SessionSigner) SignServiceStart(cluster meta.ClusterUID, group meta.MetaGroupUID, admin meta.AdminContext, input meta.BeginServiceTakeoverInput) (meta.BeginServiceTakeoverInput, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || s.public == ([32]byte{}) || input.Start.PublicKey != ([32]byte{}) && input.Start.PublicKey != s.public {
		return meta.BeginServiceTakeoverInput{}, errors.New("启动证明与当前签名密钥不匹配")
	}
	// 先限制输入形状与长度，避免对任意长的外部字段执行摘要或复制。
	if len(cluster) == 0 || len(cluster) > 128 || len(group) == 0 || len(group) > 128 || admin.Validate() != nil || input.Start.Identity.Validate() != nil || input.Receipt.Validate() != nil || input.NodeUID != input.Start.Identity.NodeUID || input.NodeUID != input.Receipt.NodeUID || input.Start.Identity.BootID != input.Receipt.BootID || input.Start.Nonce == ([16]byte{}) || (input.ExpectedEpoch == 0) != (input.ExpectedBootID == ([16]byte{})) || len(input.Start.Signature) != 0 && len(input.Start.Signature) != ed25519.SignatureSize {
		return meta.BeginServiceTakeoverInput{}, errors.New("启动证明输入形状无效")
	}
	input = input.Clone()
	input.Start.PublicKey = s.public
	input.Start.Signature = ed25519.Sign(s.private, meta.ServiceStartSigningBytes(cluster, group, admin, input))
	if err := meta.VerifyServiceStartProof(cluster, group, admin, input); err != nil {
		return meta.BeginServiceTakeoverInput{}, err
	}
	return input, nil
}

// SignServiceTargetProbe只能由报告者当前持有的服务私钥签署路由提示。
func (s *SessionSigner) SignServiceTargetProbe(probe meta.ServiceTargetProbe) (meta.ServiceTargetProbe, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || probe.Reporter.PublicKey != s.public {
		return meta.ServiceTargetProbe{}, errors.New("探测报告者与当前签名密钥不符")
	}
	message, err := meta.ServiceTargetProbeSigningBytes(probe)
	if err != nil {
		return meta.ServiceTargetProbe{}, err
	}
	probe = probe.Clone()
	probe.Signature = ed25519.Sign(s.private, message)
	return probe, nil
}

func (s *SessionSigner) SignReplicaFenced(receipt meta.ReplicaFencedReceipt) (meta.ReplicaFencedReceipt, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || receipt.Claim.PublicKey != s.public {
		return meta.ReplicaFencedReceipt{}, errors.New("封口来源与本机签名器不一致")
	}
	b, err := meta.ReplicaFencedSigningBytes(receipt)
	if err != nil {
		return meta.ReplicaFencedReceipt{}, err
	}
	receipt.Signature = ed25519.Sign(s.private, b)
	return receipt, nil
}
