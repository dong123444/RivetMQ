package meta

import (
	"errors"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	EnrollmentPhaseEnrolled         = "ENROLLED"
	EnrollmentPhaseActivated        = "ACTIVATED"
	EnrollmentPhaseManagementActive = "MANAGEMENT_ACTIVE"
)

func EnrollmentBindingDigest(binding CertificateBinding) [32]byte {
	e := newFingerprintEncoder()
	e.text("rivetmq/enrollment-binding/v1")
	e.binding(binding)
	var digest [32]byte
	copy(digest[:], e.hash.Sum(nil))
	return digest
}

// EnrollDataNodeInput 描述新数据节点登记时提交的静态信息。
type EnrollDataNodeInput struct {
	NodeUID     NodeUID
	Endpoints   EndpointSet
	Binding     CertificateBinding
	FaultDomain string
}

func (in EnrollDataNodeInput) Validate() error {
	if err := validateMetaText(string(in.NodeUID), 1, 128); err != nil {
		return errors.New("Node UID 无效: " + err.Error())
	}
	for _, endpoint := range []struct{ name, value string }{
		{"Client", in.Endpoints.Client},
		{"Admin", in.Endpoints.Admin},
		{"Raft", in.Endpoints.Raft},
	} {
		// 内部数据节点可不开放公共入口，Raft通信地址仍为必需。
		if err := validateEndpoint(endpoint.value, endpoint.name == "Raft"); err != nil {
			return errors.New(endpoint.name + " endpoint 无效: " + err.Error())
		}
	}
	if err := in.Binding.Validate(); err != nil {
		return err
	}
	if in.FaultDomain != "" {
		if !utf8.ValidString(in.FaultDomain) || len(in.FaultDomain) > 128 {
			return errors.New("FaultDomain 必须为空或最多 128 字节的 UTF-8 文本")
		}
		if err := validateMetaText(in.FaultDomain, 1, 128); err != nil {
			return errors.New("FaultDomain 无效: " + err.Error())
		}
	}
	return nil
}

// EnrollmentIntent 是不可变的登记请求摘要，不保存可公开返回的绑定材料。
type EnrollmentIntent struct {
	ClusterUID         ClusterUID
	MetaGroupUID       MetaGroupUID
	OperationID        ActionID
	NodeUID            NodeUID
	RequestFingerprint [32]byte
	BindingDigest      [32]byte
	Request            EnrollDataNodeInput
	CommitPosition     queue.Position
}

func (i EnrollmentIntent) Validate() error {
	if err := validateMetaText(string(i.ClusterUID), 1, 128); err != nil {
		return errors.New("EnrollmentIntent ClusterUID 无效")
	}
	if err := validateMetaText(string(i.MetaGroupUID), 1, 128); err != nil {
		return errors.New("EnrollmentIntent MetaGroupUID 无效")
	}
	if err := validateMetaText(string(i.OperationID), 1, 128); err != nil {
		return errors.New("EnrollmentIntent OperationID 无效")
	}
	if err := validateMetaText(string(i.NodeUID), 1, 128); err != nil {
		return errors.New("EnrollmentIntent NodeUID 无效")
	}
	if i.RequestFingerprint == ([32]byte{}) || i.BindingDigest == ([32]byte{}) {
		return errors.New("EnrollmentIntent 摘要不能全零")
	}
	if err := i.Request.Validate(); err != nil || i.Request.NodeUID != i.NodeUID || EnrollmentBindingDigest(i.Request.Binding) != i.BindingDigest {
		return errors.New("EnrollmentIntent 原始 Request 与 UID/binding 摘要不匹配")
	}
	if i.CommitPosition.Index == 0 || i.CommitPosition.Ordinal != 0 {
		return errors.New("EnrollmentIntent CommitPosition 无效")
	}
	return nil
}

// EnrollmentExecution保留原登记位置，并以真实提交来源推进历史加入进度。
type EnrollmentExecution struct {
	OperationID        ActionID
	Revision           uint64
	Phase              string
	Completed          bool
	CommitPosition     queue.Position
	ActivationAction   ActionID
	ActivationPosition queue.Position
	ActivationAudit    uint64
	ActivationReceipt  InitReceipt
	ManagementAction   ActionID
	ManagementPosition queue.Position
	ManagementAudit    uint64
	ManagementClaim    ServiceClaim
}

func (e EnrollmentExecution) Validate() error {
	if err := validateMetaText(string(e.OperationID), 1, 128); err != nil {
		return errors.New("EnrollmentExecution OperationID 无效")
	}
	if e.CommitPosition.Index == 0 || e.CommitPosition.Ordinal != 0 {
		return errors.New("EnrollmentExecution CommitPosition 无效")
	}
	return validateEnrollmentProgressShape(e)
}

// EnrollmentNodeIndex 将保留的 NodeUID 映射到唯一登记操作。
type EnrollmentNodeIndex struct {
	NodeUID     NodeUID
	OperationID ActionID
}

func (i EnrollmentNodeIndex) Validate() error {
	if err := validateMetaText(string(i.NodeUID), 1, 128); err != nil {
		return errors.New("EnrollmentNodeIndex NodeUID 无效")
	}
	if err := validateMetaText(string(i.OperationID), 1, 128); err != nil {
		return errors.New("EnrollmentNodeIndex OperationID 无效")
	}
	return nil
}

// EnrollmentView 暴露可独立核对的登记记录及 UID 活动索引。
type EnrollmentView interface {
	CatalogView
	EnrollmentIntent(ActionID) (EnrollmentIntent, bool)
	EnrollmentExecution(ActionID) (EnrollmentExecution, bool)
	EnrollmentOperationForNode(NodeUID) (ActionID, bool)
	EnrollmentIntents() ([]EnrollmentIntent, error)
	EnrollmentExecutions() ([]EnrollmentExecution, error)
	EnrollmentNodeIndexes() ([]EnrollmentNodeIndex, error)
}
