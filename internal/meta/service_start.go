package meta

import (
	"crypto/ed25519"
	"errors"
)

// ServiceBootIdentity 标识一个具体启动实例，不依赖尚未分配的服务 epoch。
type ServiceBootIdentity struct {
	NodeUID NodeUID
	BootID  [16]byte
}

func (id ServiceBootIdentity) Validate() error {
	if err := validateMetaText(string(id.NodeUID), 1, 128); err != nil {
		return errors.New("Service boot NodeUID 无效: " + err.Error())
	}
	if id.BootID == ([16]byte{}) {
		return errors.New("Service boot BootID 不能为空")
	}
	return nil
}

// ServiceStartProof 证明当前启动实例持有对应公钥。
type ServiceStartProof struct {
	Identity  ServiceBootIdentity
	PublicKey [32]byte
	Nonce     [16]byte
	Signature []byte
}

// BeginServiceTakeoverInput 固定接管动作、旧 head 预期和本次启动回执。
type BeginServiceTakeoverInput struct {
	NodeUID        NodeUID
	ExpectedEpoch  uint64
	ExpectedBootID [16]byte
	Start          ServiceStartProof
	Receipt        InitReceipt
}

func (in BeginServiceTakeoverInput) Clone() BeginServiceTakeoverInput {
	in.Start.Signature = append([]byte(nil), in.Start.Signature...)
	return in
}

func (in BeginServiceTakeoverInput) Validate(cluster ClusterUID, group MetaGroupUID, admin AdminContext) error {
	return VerifyServiceStartProof(cluster, group, admin, in)
}

func (in BeginServiceTakeoverInput) validateShape(cluster ClusterUID, group MetaGroupUID, admin AdminContext) error {
	if err := validateMetaText(string(cluster), 1, 128); err != nil {
		return errors.New("Cluster UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(group), 1, 128); err != nil {
		return errors.New("MetaGroup UID 无效: " + err.Error())
	}
	if err := admin.Validate(); err != nil {
		return err
	}
	if err := validateMetaText(string(in.NodeUID), 1, 128); err != nil {
		return errors.New("Node UID 无效: " + err.Error())
	}
	if err := in.Start.Identity.Validate(); err != nil {
		return err
	}
	if in.NodeUID != in.Start.Identity.NodeUID || in.NodeUID != in.Receipt.NodeUID || in.Start.Identity.BootID != in.Receipt.BootID {
		return errors.New("启动证明、初始化回执与输入身份不匹配")
	}
	if in.Start.PublicKey == ([32]byte{}) || in.Start.Nonce == ([16]byte{}) || len(in.Start.Signature) != ed25519.SignatureSize {
		return errors.New("启动证明公钥、nonce 或签名长度无效")
	}
	if (in.ExpectedEpoch == 0) != (in.ExpectedBootID == ([16]byte{})) {
		return errors.New("固定前代 epoch 与 BootID 必须同时为空或非空")
	}
	return in.Receipt.Validate()
}

// ServiceStartSigningBytes 返回绑定完整 scope、审计上下文和启动请求的签名摘要。
func ServiceStartSigningBytes(cluster ClusterUID, group MetaGroupUID, admin AdminContext, in BeginServiceTakeoverInput) []byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.service.start.v1")
	e.text(string(cluster))
	e.text(string(group))
	e.text(string(admin.ActionID))
	e.text(admin.Principal)
	e.text(admin.Reason)
	e.text(admin.RequestID)
	e.text(admin.Source)
	e.text(admin.ObservedWallTime)
	e.text(string(in.NodeUID))
	e.u64(in.ExpectedEpoch)
	serviceStartBytes(e, in.ExpectedBootID[:])
	e.text(string(in.Start.Identity.NodeUID))
	serviceStartBytes(e, in.Start.Identity.BootID[:])
	serviceStartBytes(e, in.Start.PublicKey[:])
	serviceStartBytes(e, in.Start.Nonce[:])
	e.text(string(in.Receipt.NodeUID))
	e.u64(in.Receipt.Revision)
	e.text(in.Receipt.Endpoints.Client)
	e.text(in.Receipt.Endpoints.Admin)
	e.text(in.Receipt.Endpoints.Raft)
	e.text(in.Receipt.Binding.SAN)
	serviceStartBytes(e, in.Receipt.Binding.Fingerprint[:])
	serviceStartBytes(e, in.Receipt.BootID[:])
	serviceStartBytes(e, in.Receipt.Nonce[:])
	e.u64(uint64(in.Receipt.Capacity))
	return e.hash.Sum(nil)
}

func serviceStartBytes(e *fingerprintEncoder, value []byte) {
	e.u64(uint64(len(value)))
	e.bytes(value)
}

func VerifyServiceStartProof(cluster ClusterUID, group MetaGroupUID, admin AdminContext, in BeginServiceTakeoverInput) error {
	if err := in.validateShape(cluster, group, admin); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(in.Start.PublicKey[:]), ServiceStartSigningBytes(cluster, group, admin, in), in.Start.Signature) {
		return errors.New("Service start proof 签名无效")
	}
	return nil
}
