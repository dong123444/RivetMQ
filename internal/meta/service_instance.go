package meta

import (
	"crypto/ed25519"
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type ServiceInstanceID struct {
	NodeUID      NodeUID
	ServiceEpoch uint64
	BootID       [16]byte
}

func (id ServiceInstanceID) Validate() error {
	if err := validateMetaText(string(id.NodeUID), 1, 128); err != nil {
		return errors.New("Service instance NodeUID 无效: " + err.Error())
	}
	if id.BootID == ([16]byte{}) {
		return errors.New("Service instance BootID 不能为空")
	}
	if id.ServiceEpoch == 0 {
		return errors.New("Service instance ServiceEpoch 必须大于零")
	}
	return nil
}

type ServiceInstallReceipt struct {
	Claim          ServiceClaim
	Use            AuthorityUse
	ClusterUID     ClusterUID
	Instance       ServiceInstanceID
	PublicKey      [32]byte
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	ReadIndex      uint64
	AppliedIndex   uint64
	CommitIndex    uint64
	Nonce          [16]byte
	Signature      []byte
}

func (r ServiceInstallReceipt) Clone() ServiceInstallReceipt {
	r.Signature = append([]byte(nil), r.Signature...)
	return r
}
func (r ServiceInstallReceipt) Validate() error {
	if err := r.Claim.Validate(); err != nil {
		return err
	}
	if err := validateMetaText(string(r.ClusterUID), 1, 128); err != nil {
		return err
	}
	if err := r.Instance.Validate(); err != nil {
		return err
	}
	if (r.Use != AuthorityManagement && r.Use != AuthorityData) || r.Claim.ClusterUID != r.ClusterUID || r.Claim.Instance != r.Instance || r.Claim.PublicKey != r.PublicKey {
		return errors.New("ServiceInstallReceipt claim 或用途绑定无效")
	}
	if r.PublicKey == ([32]byte{}) || r.SecurityEpoch == 0 || r.SecurityDigest == ([32]byte{}) || r.Nonce == ([16]byte{}) {
		return errors.New("ServiceInstallReceipt 身份、epoch、digest 或 nonce 无效")
	}
	if r.ReadIndex == 0 || r.AppliedIndex < r.ReadIndex || r.CommitIndex < r.ReadIndex || r.AppliedIndex > r.CommitIndex {
		return errors.New("ServiceInstallReceipt read/applied/commit index 无效")
	}
	if len(r.Signature) != ed25519.SignatureSize {
		return errors.New("ServiceInstallReceipt 签名长度无效")
	}
	return nil
}

type ServiceStopReceipt struct {
	Claim      ServiceClaim
	ClusterUID ClusterUID
	Instance   ServiceInstanceID
	PublicKey  [32]byte
	ReadIndex  uint64
	Nonce      [16]byte
	Signature  []byte
}

func (r ServiceStopReceipt) Clone() ServiceStopReceipt {
	r.Signature = append([]byte(nil), r.Signature...)
	return r
}
func (r ServiceStopReceipt) Validate() error {
	if err := r.Claim.Validate(); err != nil {
		return err
	}
	if err := validateMetaText(string(r.ClusterUID), 1, 128); err != nil {
		return err
	}
	if err := r.Instance.Validate(); err != nil {
		return err
	}
	if r.Claim.ClusterUID != r.ClusterUID || r.Claim.Instance != r.Instance || r.Claim.PublicKey != r.PublicKey {
		return errors.New("ServiceStopReceipt claim 绑定无效")
	}
	if r.PublicKey == ([32]byte{}) || r.ReadIndex == 0 || r.Nonce == ([16]byte{}) {
		return errors.New("ServiceStopReceipt 身份、read index 或 nonce 无效")
	}
	if len(r.Signature) != ed25519.SignatureSize {
		return errors.New("ServiceStopReceipt 签名长度无效")
	}
	return nil
}

type ServiceInstanceRecord struct {
	ClusterUID         ClusterUID
	ID                 ServiceInstanceID
	PublicKey          [32]byte
	RegisteredPosition queue.Position
	ManagementInstall  *ServiceInstallReceipt
	DataInstall        *ServiceInstallReceipt
	Stop               *ServiceStopReceipt
}

func (r ServiceInstanceRecord) Clone() ServiceInstanceRecord {
	if r.ManagementInstall != nil {
		v := r.ManagementInstall.Clone()
		r.ManagementInstall = &v
	}
	if r.DataInstall != nil {
		v := r.DataInstall.Clone()
		r.DataInstall = &v
	}
	if r.Stop != nil {
		v := r.Stop.Clone()
		r.Stop = &v
	}
	return r
}
func (r ServiceInstanceRecord) Validate() error {
	if err := validateMetaText(string(r.ClusterUID), 1, 128); err != nil {
		return err
	}
	if err := r.ID.Validate(); err != nil {
		return err
	}
	if r.PublicKey == ([32]byte{}) || r.RegisteredPosition.Index == 0 || r.RegisteredPosition.Ordinal != 0 {
		return errors.New("ServiceInstanceRecord public key 或登记位置无效")
	}

	for _, use := range []AuthorityUse{AuthorityManagement, AuthorityData} {
		receipt := r.Installation(use)
		if receipt == nil {
			continue
		}
		if receipt.Validate() != nil || receipt.Use != use || receipt.ClusterUID != r.ClusterUID || receipt.Instance != r.ID || receipt.PublicKey != r.PublicKey || receipt.ReadIndex < r.RegisteredPosition.Index || VerifyServiceInstallReceipt(*receipt) != nil {
			return errors.New("用途安装回执与实例登记绑定无效")
		}
	}
	if r.ManagementInstall != nil && r.DataInstall != nil && r.ManagementInstall.Claim != r.DataInstall.Claim {
		return errors.New("两用途安装必须属于同一完整claim")
	}
	if r.Stop != nil {
		if err := r.Stop.Validate(); err != nil {
			return err
		}
		if r.Stop.ClusterUID != r.ClusterUID || r.Stop.Instance != r.ID || r.Stop.PublicKey != r.PublicKey || r.Stop.ReadIndex < r.RegisteredPosition.Index {
			return errors.New("停服回执与实例登记绑定不一致")
		}
		if err := VerifyServiceStopReceipt(*r.Stop); err != nil {
			return err
		}
	}
	return nil
}

// Installation返回指定用途的脱离原记录的收据副本。
func (r ServiceInstanceRecord) Installation(use AuthorityUse) *ServiceInstallReceipt {
	var receipt *ServiceInstallReceipt
	switch use {
	case AuthorityManagement:
		receipt = r.ManagementInstall
	case AuthorityData:
		receipt = r.DataInstall
	}
	if receipt == nil {
		return nil
	}
	copy := receipt.Clone()
	return &copy
}
func ServiceInstallSigningBytes(r ServiceInstallReceipt) []byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.service.install.v2")
	digest, _ := ServiceClaimDigest(r.Claim)
	e.bytes(digest[:])
	e.u8(uint8(r.Use))
	e.text(string(r.ClusterUID))
	e.text(string(r.Instance.NodeUID))
	e.bytes(r.Instance.BootID[:])
	e.bytes(r.PublicKey[:])
	e.u64(r.SecurityEpoch)
	e.bytes(r.SecurityDigest[:])
	e.u64(r.ReadIndex)
	e.u64(r.AppliedIndex)
	e.u64(r.CommitIndex)
	e.bytes(r.Nonce[:])
	return e.hash.Sum(nil)
}

// ServiceRegistrationSigningBytes 绑定首次登记时的 boot 身份与公钥持有证明。
func ServiceRegistrationSigningBytes(cluster ClusterUID, in RegisterServiceInput) []byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.service.register.v2")
	digest, _ := ServiceClaimDigest(in.Claim)
	e.bytes(digest[:])
	e.text(string(cluster))
	e.text(string(in.Instance.NodeUID))
	e.bytes(in.Instance.BootID[:])
	e.bytes(in.PublicKey[:])
	e.bytes(in.ProofNonce[:])
	return e.hash.Sum(nil)
}

func VerifyServiceRegistrationProof(cluster ClusterUID, in RegisterServiceInput) error {
	if err := in.Claim.Validate(); err != nil {
		return err
	}
	if err := in.Instance.Validate(); err != nil {
		return err
	}
	if in.PublicKey == ([32]byte{}) || in.ProofNonce == ([16]byte{}) || len(in.ProofSignature) != ed25519.SignatureSize || in.Claim.ClusterUID != cluster || in.Claim.Instance != in.Instance || in.Claim.PublicKey != in.PublicKey {
		return errors.New("Service registration proof 字段无效")
	}
	if !ed25519.Verify(ed25519.PublicKey(in.PublicKey[:]), ServiceRegistrationSigningBytes(cluster, in), in.ProofSignature) {
		return errors.New("Service registration proof 签名无效")
	}
	return nil
}

func ServiceStopSigningBytes(r ServiceStopReceipt) []byte {
	e := newFingerprintEncoder()
	e.text("rivetmq.service.stop.v2")
	digest, _ := ServiceClaimDigest(r.Claim)
	e.bytes(digest[:])
	e.text(string(r.ClusterUID))
	e.text(string(r.Instance.NodeUID))
	e.bytes(r.Instance.BootID[:])
	e.bytes(r.PublicKey[:])
	e.u64(r.ReadIndex)
	e.bytes(r.Nonce[:])
	return e.hash.Sum(nil)
}
func VerifyServiceInstallReceipt(r ServiceInstallReceipt) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(r.PublicKey[:]), ServiceInstallSigningBytes(r), r.Signature) {
		return errors.New("ServiceInstallReceipt 签名无效")
	}
	return nil
}
func VerifyServiceStopReceipt(r ServiceStopReceipt) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(r.PublicKey[:]), ServiceStopSigningBytes(r), r.Signature) {
		return errors.New("ServiceStopReceipt 签名无效")
	}
	return nil
}

// ServiceSessionPhase 表示会话接管的控制面阶段，不代表数据服务就绪。
type ServiceSessionPhase string

const ServiceSessionClaimed ServiceSessionPhase = "CLAIMED"

type ServiceSessionRecord struct {
	ClusterUID      ClusterUID
	NodeUID         NodeUID
	Epoch           uint64
	Instance        ServiceInstanceID
	PublicKey       [32]byte
	Phase           ServiceSessionPhase
	ClaimActionID   ActionID
	ClaimPosition   queue.Position
	RetiredInstance ServiceInstanceID
	RetiredEpoch    uint64
}

func (r ServiceSessionRecord) Clone() ServiceSessionRecord { return r }
func (r ServiceSessionRecord) Validate() error {
	if validateMetaText(string(r.ClusterUID), 1, 128) != nil || validateMetaText(string(r.NodeUID), 1, 128) != nil || r.Instance.Validate() != nil || r.Instance.NodeUID != r.NodeUID || r.Epoch == 0 || r.PublicKey == ([32]byte{}) || r.Phase != ServiceSessionClaimed || validateMetaText(string(r.ClaimActionID), 1, 128) != nil || r.ClaimPosition.Index == 0 || r.ClaimPosition.Ordinal != 0 {
		return errors.New("服务会话身份、代次或声明位置无效")
	}
	if r.Epoch == 1 {
		if r.RetiredEpoch != 0 || r.RetiredInstance != (ServiceInstanceID{}) {
			return errors.New("首次会话不能携带退役实例")
		}
	} else if r.RetiredEpoch != r.Epoch-1 || r.RetiredInstance.Validate() != nil || r.RetiredInstance.NodeUID != r.NodeUID || r.RetiredInstance.ServiceEpoch != r.RetiredEpoch {
		return errors.New("会话退役链无效")
	}
	if r.Instance.ServiceEpoch != r.Epoch {
		return errors.New("服务会话代次与实例身份不一致")
	}
	return nil
}

// ServiceSessionView 是独立可选读取面，不扩大旧ReadView的必需接口。
type ServiceSessionView interface {
	ServiceSession(NodeUID) (ServiceSessionRecord, bool)
}
