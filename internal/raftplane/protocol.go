package raftplane

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

const (
	EndpointPath     = "/raft/v1"
	maxRecordHeader  = 4 << 10
	recordFixedBytes = 24
)

var recordMagic = [8]byte{'R', 'V', 'M', 'Q', 'R', 'F', 'T', '1'}

// BootstrapRequest 不携带调用者的 Meta 副本或运行身份。
type BootstrapRequest struct {
	ClusterUID          string
	MetaGroupUID        string
	FromNodeUID         string
	ToNodeUID           string
	ControllerReplicaID uint64
	FromBootID          [16]byte
	Nonce               [16]byte
	MetaBootstrapDigest [32]byte
}

// BootstrapResponse 仅返回调用者自己的线性读取证明。
type BootstrapResponse struct {
	ClusterUID       string
	MetaGroupUID     string
	FromNodeUID      string
	ToNodeUID        string
	ControllerBootID [16]byte
	CallerBootID     [16]byte
	Nonce            [16]byte
	Proof            *metaraft.ReadProof
}

// InitRequest 用一次挑战绑定控制节点及目标节点的当前初始化事实。
type InitRequest struct {
	ClusterUID          string
	MetaGroupUID        string
	FromNodeUID         string
	ToNodeUID           string
	ControllerReplicaID uint64
	FromBootID          [16]byte
	Nonce               [16]byte
	MetaBootstrapDigest [32]byte
	ExpectedRevision    uint64
	ExpectedBootID      [16]byte
	DiscoverBoot        bool // 仅供已登记JOINING DATA节点的首次启动身份发现。
}

// InitResponse 完整回显挑战，并提供本次读取生成的初始化回执。
type InitResponse struct {
	Request          InitRequest
	Receipt          meta.InitReceipt
	ServicePublicKey [32]byte
}

// SessionRequest 只为调用者自身服务实例提供受限安全操作。
type SessionRequest struct {
	Bootstrap          BootstrapRequest
	Control            ControlRequest
	ReadProofSignature []byte `json:",omitempty"`
}

// SessionResponse 回显受限身份信封，不返回其他节点的引导记录。
type SessionResponse struct {
	Bootstrap BootstrapRequest
	Control   ControlResponse
}

// Validate 复用签名载荷校验，不构造或要求调用者的 Meta 副本身份。
func (r SessionRequest) Validate() error {
	if err := r.validatePayload(); err != nil {
		return err
	}
	return validateSessionReadProof(r)
}

func (r SessionRequest) validatePayload() error {
	if err := validateBootstrapRequest(r.Bootstrap); err != nil {
		return err
	}
	if r.Control.Kind == ControlOwnDataLayout {
		return validateOwnDataLayoutRequest(r)
	}
	if r.Control.Kind == ControlServiceDiscovery {
		return validateServiceDiscoveryRequest(r)
	}
	if r.Control.Kind == ControlServiceAction {
		c := r.Control
		if c.Nonce != r.Bootstrap.Nonce || c.ServiceAction == nil || hasLegacyControlFields(c) || c.Authority != nil || c.Registration != nil || c.Install != nil || c.Stop != nil || c.Observation != nil {
			return errors.New("历史服务动作查询包含混合字段或nonce不匹配")
		}
		_, err := ValidateServiceAction(*c.ServiceAction, meta.ClusterUID(r.Bootstrap.ClusterUID), meta.MetaGroupUID(r.Bootstrap.MetaGroupUID), meta.NodeUID(r.Bootstrap.FromNodeUID))
		return err
	}
	switch r.Control.Kind {
	case ControlRegisterService, ControlRecordServiceInstall, ControlRecordServiceStop, ControlRecordPolicyObservation:
	case ControlAuthority:
		if r.Control.Authority == nil {
			return errors.New("受限会话缺少固定authority请求")
		}
	default:
		return errors.New("操作不在受限会话白名单")
	}
	h := Header{Scope: GroupScope{Kind: "META", ClusterUID: r.Bootstrap.ClusterUID, MetaGroupUID: r.Bootstrap.MetaGroupUID}, FromNode: r.Bootstrap.FromNodeUID, BootID: r.Bootstrap.FromBootID, Nonce: r.Bootstrap.Nonce}
	return validateControlRequest(r.Control, h)
}

// ValidateServiceAction 只验证调用者自身的原签名服务命令，不把历史boot替换为当前boot。
func ValidateServiceAction(command meta.Command, cluster meta.ClusterUID, group meta.MetaGroupUID, caller meta.NodeUID) (meta.ServiceInstanceID, error) {
	if err := command.Validate(); err != nil {
		return meta.ServiceInstanceID{}, err
	}
	if command.ClusterUID != cluster || command.MetaGroupUID != group {
		return meta.ServiceInstanceID{}, errors.New("历史服务命令scope不匹配")
	}
	var instance meta.ServiceInstanceID
	var err error
	switch command.Kind {
	case meta.CmdRegisterService:
		instance = command.RegisterService.Instance
		err = meta.VerifyServiceRegistrationProof(cluster, *command.RegisterService)
	case meta.CmdRecordServiceInstall:
		if command.RecordServiceInstall.Receipt.ClusterUID != cluster {
			return meta.ServiceInstanceID{}, errors.New("历史安装回执cluster不匹配")
		}
		instance = command.RecordServiceInstall.Receipt.Instance
		err = meta.VerifyServiceInstallReceipt(command.RecordServiceInstall.Receipt)
	case meta.CmdRecordServiceStop:
		if command.RecordServiceStop.Receipt.ClusterUID != cluster {
			return meta.ServiceInstanceID{}, errors.New("历史停服回执cluster不匹配")
		}
		instance = command.RecordServiceStop.Receipt.Instance
		err = meta.VerifyServiceStopReceipt(command.RecordServiceStop.Receipt)
	case meta.CmdRecordPolicyObservation:
		observation := command.RecordPolicyObservation.Observation
		instance = observation.Claim.Instance
		if observation.ClusterUID != cluster || observation.Claim.MetaGroupUID != group {
			return meta.ServiceInstanceID{}, errors.New("历史策略观察scope不匹配")
		}
		err = meta.VerifyPolicyObservation(observation)
	default:
		return meta.ServiceInstanceID{}, errors.New("历史查询仅允许登记、安装、停服或策略观察服务命令")
	}
	if err != nil {
		return meta.ServiceInstanceID{}, err
	}
	if instance.NodeUID != caller {
		return meta.ServiceInstanceID{}, errors.New("历史服务命令不属于真实调用节点")
	}
	return instance, nil
}

const (
	nodeBootstrapPath           = "/node/bootstrap/v1"
	bootstrapRequestMaxBytes    = 4 << 10
	bootstrapResponseMaxBytes   = 64 << 10
	nodeInitPath                = "/node/init/v1"
	nodeInitMaxBytes            = 4 << 10
	nodeSessionPath             = "/node/session/v1"
	nodeSessionRequestMaxBytes  = 64 << 10
	nodeSessionResponseMaxBytes = 8 << 20
)

func validateSessionResponse(request SessionRequest, response SessionResponse) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if response.Bootstrap != request.Bootstrap || response.Control.Error != "" {
		return errors.New("受限会话响应身份回显或错误字段无效")
	}
	if err := validateControlResponse(request.Control, response.Control); err != nil {
		return err
	}
	if request.Control.Kind == ControlServiceAction {
		return validateServiceActionResponse(request, response)
	}
	if request.Control.Kind == ControlOwnDataLayout {
		return validateOwnDataLayoutResponse(request, response)
	}
	if request.Control.Kind == ControlServiceDiscovery {
		return validateServiceDiscoveryResponse(request, response)
	}
	if request.Control.Kind != ControlAuthority {
		r := response.Control.Result
		if r == nil || !validBootstrapText(string(r.ActionID)) || r.AuditSequence == 0 || r.AppliedPosition.Index == 0 || r.AppliedPosition.Ordinal != 0 {
			return errors.New("受限会话写结果缺少原始动作或审计位置")
		}
		switch r.Code {
		case meta.CodeApplied, meta.CodeAlreadyApplied, meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState, meta.CodeResourceLimit:
		default:
			return errors.New("受限会话写结果代码无效")
		}
		return nil
	}
	b := request.Bootstrap
	p := response.Control.Proof
	if p == nil || p.RequestID != b.Nonce || string(p.ClusterUID) != b.ClusterUID || string(p.MetaGroupUID) != b.MetaGroupUID || p.ReplicaID != b.ControllerReplicaID || p.RunID == ([16]byte{}) || p.ObservedTerm == 0 || p.ReadIndex == 0 || p.CommitIndex < p.ReadIndex || p.AppliedIndex < p.ReadIndex || p.AppliedIndex > p.CommitIndex {
		return errors.New("受限authority线性证明无效")
	}
	v := p.Value
	if !v.Found || v.AuthSnapshot == nil || !reflect.DeepEqual(v, metastore.ReadValue{Found: true, Meta: v.Meta, AuthSnapshot: v.AuthSnapshot}) {
		return errors.New("受限authority包含额外业务载荷")
	}
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != p.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("受限authority元数据范围或位置不匹配")
	}
	s := v.AuthSnapshot
	a := request.Control.Authority
	current := s.ServiceSession
	if current == nil || current.Validate() != nil || current.ClusterUID != s.ClusterUID || current.NodeUID != a.Instance.NodeUID || current.Instance != a.Instance || current.PublicKey != a.PublicKey || current.ClaimPosition.Index > p.ReadIndex {
		return errors.New("受限authority缺少被线性读覆盖的当前服务会话")
	}
	if s.Validate() != nil || s.Claim != a.Claim || s.Use != a.Use || string(s.ClusterUID) != b.ClusterUID || s.Instance.ID != a.Instance || s.Instance.PublicKey != a.PublicKey || s.Instance.Stop != nil || len(s.Resources) != len(a.QueueUIDs) || s.Instance.RegisteredPosition.Index > p.AppliedIndex || s.Instance.ManagementInstall != nil && s.Instance.ManagementInstall.AppliedIndex > p.AppliedIndex || s.Instance.DataInstall != nil && s.Instance.DataInstall.AppliedIndex > p.AppliedIndex {
		return errors.New("受限authority并非当前自身完整用途与资源实例")
	}
	for i, uid := range a.QueueUIDs {
		if s.Resources[i].QueueUID != uid {
			return errors.New("authority资源未逐项覆盖原请求")
		}
	}
	return nil
}

// ValidateServiceActionResult核验原服务命令结果，策略观察另带明确队列/版本。
func ValidateServiceActionResult(command meta.Command, result meta.Result) error {
	if command.Admin == nil || result.ActionID != command.Admin.ActionID || result.AuditSequence == 0 || result.AppliedPosition.Index == 0 || result.AppliedPosition.Ordinal != 0 || result.NodeUID != "" {
		return errors.New("服务操作结果不属于原命令或缺少审计位置")
	}
	if command.Kind == meta.CmdRecordPolicyObservation && command.RecordPolicyObservation != nil {
		o := command.RecordPolicyObservation.Observation
		if result.Code == meta.CodeApplied || result.Code == meta.CodeAlreadyApplied {
			if result.QueueUID != o.QueueUID || result.Revision != o.DefinitionRevision {
				return errors.New("策略观察结果队列/版本不符")
			}
		} else if (result.QueueUID == "") != (result.Revision == 0) || result.QueueUID != "" && !validBootstrapText(string(result.QueueUID)) {
			return errors.New("策略拒绝结果不规范")
		}
	} else if result.QueueUID != "" || result.Revision != 0 {
		return errors.New("服务操作结果混入队列或版本")
	}
	switch result.Code {
	case meta.CodeApplied, meta.CodeAlreadyApplied, meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState, meta.CodeResourceLimit:
		return nil
	}
	return errors.New("服务操作结果代码无效")
}

func validateServiceActionResponse(request SessionRequest, response SessionResponse) error {
	b := request.Bootstrap
	p := response.Control.Proof
	if p == nil || p.RequestID != b.Nonce || string(p.ClusterUID) != b.ClusterUID || string(p.MetaGroupUID) != b.MetaGroupUID || p.ReplicaID != b.ControllerReplicaID || p.RunID == ([16]byte{}) || p.ObservedTerm == 0 || p.ReadIndex == 0 || p.CommitIndex < p.ReadIndex || p.AppliedIndex < p.ReadIndex || p.AppliedIndex > p.CommitIndex {
		return errors.New("历史服务动作线性证明无效")
	}
	v := p.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != p.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("历史服务动作元数据范围或位置不匹配")
	}
	if !reflect.DeepEqual(v, metastore.ReadValue{Found: v.Found, Meta: v.Meta, Action: v.Action}) || !v.Found && v.Action != nil || v.Found && v.Action == nil {
		return errors.New("历史服务动作查询包含额外或不一致的业务载荷")
	}
	if !v.Found {
		// 一次线性查无不能证明原请求尚未提交，调用方必须保留UNKNOWN。
		return nil
	}
	command := request.Control.ServiceAction
	fingerprint, err := meta.AdminFingerprint(*command)
	if err != nil {
		return err
	}
	a := v.Action
	r := a.FirstResult
	if a.ActionID != command.Admin.ActionID || a.Fingerprint != fingerprint || a.AuditSequence == 0 || a.AuditSequence > v.Meta.AuditSequence || r.AuditSequence != a.AuditSequence || r.AppliedPosition.Index > p.AppliedIndex || ValidateServiceActionResult(*command, r) != nil {
		return errors.New("历史服务动作首次回执与原命令或读取位置不匹配")
	}
	switch r.Code {
	case meta.CodeApplied, meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState, meta.CodeResourceLimit:
		return nil
	default:
		return errors.New("历史服务动作首次结果代码无效")
	}
}

func validateInitRequest(request InitRequest) error {
	base := BootstrapRequest{ClusterUID: request.ClusterUID, MetaGroupUID: request.MetaGroupUID, FromNodeUID: request.FromNodeUID, ToNodeUID: request.ToNodeUID, ControllerReplicaID: request.ControllerReplicaID, FromBootID: request.FromBootID, Nonce: request.Nonce, MetaBootstrapDigest: request.MetaBootstrapDigest}
	if err := validateBootstrapRequest(base); err != nil {
		return err
	}
	if request.ExpectedRevision == 0 || request.DiscoverBoot && request.ExpectedBootID != ([16]byte{}) || !request.DiscoverBoot && request.ExpectedBootID == ([16]byte{}) {
		return errors.New("初始化挑战缺少目标版本或启动身份")
	}
	return nil
}

func validateInitResponse(request InitRequest, response InitResponse) error {
	if err := validateInitRequest(request); err != nil {
		return err
	}
	r := response.Receipt
	if response.Request != request || r.Validate() != nil || string(r.NodeUID) != request.ToNodeUID || r.Nonce != request.Nonce || !request.DiscoverBoot && r.BootID != request.ExpectedBootID || r.Revision != request.ExpectedRevision {
		return errors.New("初始化响应挑战、版本或启动身份不匹配")
	}
	if request.DiscoverBoot && response.ServicePublicKey == ([32]byte{}) {
		return errors.New("首次Boot发现缺少实际服务公钥")
	}
	return nil
}

func validBootstrapText(value string) bool {
	return validScopeText(value) && strings.TrimSpace(value) == value
}

func validateBootstrapRequest(request BootstrapRequest) error {
	if !validBootstrapText(request.ClusterUID) || !validBootstrapText(request.MetaGroupUID) || !validBootstrapText(request.FromNodeUID) || !validBootstrapText(request.ToNodeUID) || request.FromNodeUID == request.ToNodeUID || request.ControllerReplicaID == 0 || request.FromBootID == ([16]byte{}) || request.Nonce == ([16]byte{}) || request.MetaBootstrapDigest == ([32]byte{}) {
		return errors.New("引导请求范围或身份不完整")
	}
	return nil
}

func validateBootstrapResponse(request BootstrapRequest, response BootstrapResponse) error {
	if err := validateBootstrapRequest(request); err != nil {
		return err
	}
	if response.ClusterUID != request.ClusterUID || response.MetaGroupUID != request.MetaGroupUID || response.FromNodeUID != request.ToNodeUID || response.ToNodeUID != request.FromNodeUID || response.ControllerBootID == ([16]byte{}) || response.CallerBootID != request.FromBootID || response.Nonce != request.Nonce || response.Proof == nil {
		return errors.New("引导响应回显或启动身份不匹配")
	}
	p := response.Proof
	if p.RequestID != request.Nonce || string(p.ClusterUID) != request.ClusterUID || string(p.MetaGroupUID) != request.MetaGroupUID || p.ReplicaID != request.ControllerReplicaID || p.RunID == ([16]byte{}) || p.ObservedTerm == 0 || p.ReadIndex == 0 || p.CommitIndex < p.ReadIndex || p.AppliedIndex < p.ReadIndex || p.AppliedIndex > p.CommitIndex {
		return errors.New("引导响应线性读取证明无效")
	}
	v := p.Value
	if !v.Found || v.BootstrapNode == nil || !reflect.DeepEqual(v, metastore.ReadValue{Found: v.Found, Meta: v.Meta, BootstrapNode: v.BootstrapNode}) {
		return errors.New("引导响应包含非白名单业务载荷")
	}
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != request.ClusterUID || string(v.Meta.MetaGroupUID) != request.MetaGroupUID || v.Meta.BootstrapDigest != request.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != p.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("引导响应元数据范围或读取位置不匹配")
	}
	b := v.BootstrapNode
	if b.Validate() != nil || string(b.Node.UID) != request.FromNodeUID || string(b.Operation.ClusterUID) != request.ClusterUID || string(b.Operation.MetaGroupUID) != request.MetaGroupUID || b.Operation.FirstResult.AppliedPosition.Index > p.AppliedIndex {
		return errors.New("引导响应自身投影无效")
	}
	return nil
}

func decodeBootstrapJSON(data []byte, max int, destination any) error {
	if len(data) == 0 || len(data) > max {
		return errors.New("引导 JSON 长度无效")
	}
	return decodeCanonical(data, destination)
}

type GroupScope struct {
	Kind          string
	ClusterUID    string
	MetaGroupUID  string
	QueueUID      queue.QueueUID
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
}

type Header struct {
	Scope               GroupScope
	FromNode            string
	ToNode              string
	From                uint64
	To                  uint64
	BootID              [16]byte
	RunID               [16]byte
	Nonce               [16]byte
	Epoch               uint64
	MetaBootstrapDigest [32]byte
}

type ControlKind string

const (
	ControlInitProbe               ControlKind = "INIT_PROBE"
	ControlEnsureReplica           ControlKind = "ENSURE_REPLICA"
	ControlReplicaReady            ControlKind = "REPLICA_READY"
	ControlMetaQuery               ControlKind = "META_QUERY"
	ControlAuthority               ControlKind = "AUTHORITY"
	ControlServiceAction           ControlKind = "SERVICE_ACTION"
	ControlOwnDataLayout           ControlKind = "OWN_DATA_LAYOUT"
	ControlServiceDiscovery        ControlKind = "SERVICE_DISCOVERY"
	ControlRegisterService         ControlKind = "REGISTER_SERVICE"
	ControlRecordServiceInstall    ControlKind = "RECORD_SERVICE_INSTALL"
	ControlRecordServiceStop       ControlKind = "RECORD_SERVICE_STOP"
	ControlRecordPolicyObservation ControlKind = "RECORD_POLICY_OBSERVATION"
)

type ControlRequest struct {
	Kind          ControlKind
	Nonce         [16]byte
	QueueUID      queue.QueueUID
	PartitionUID  queue.PartitionUID
	AttemptID     meta.AttemptID
	Query         *metastore.Query
	Authority     *AuthorityRequest
	Registration  *meta.RegisterServiceInput
	Install       *meta.RecordServiceInstallInput
	Stop          *meta.RecordServiceStopInput
	Observation   *meta.RecordPolicyObservationInput
	ServiceAction *meta.Command
}
type ControlResponse struct {
	Nonce            [16]byte
	BootID           [16]byte
	Init             *meta.InitReceipt
	ServicePublicKey [32]byte
	Readiness        *meta.ReplicaReadiness
	Proof            *metaraft.ReadProof
	Result           *meta.Result
	Error            string
}

type recordKind uint8

const (
	recordMessage       recordKind = 1
	recordControl       recordKind = 2
	recordSnapshotStart recordKind = 3
	recordSnapshotChunk recordKind = 4
	recordSnapshotEnd   recordKind = 5
	recordResponse      recordKind = 6
)

func (s GroupScope) Validate() error {
	if !validScopeText(s.ClusterUID) {
		return errors.New("scope ClusterUID无效")
	}
	switch s.Kind {
	case "META":
		if !validScopeText(s.MetaGroupUID) || s.QueueUID != "" || s.PartitionUID != "" || s.OwnerGroupUID != "" {
			return errors.New("META scope字段不精确")
		}
	case "DATA":
		if s.MetaGroupUID != "" || !validScopeText(string(s.QueueUID)) || !validScopeText(string(s.PartitionUID)) || !validScopeText(string(s.OwnerGroupUID)) {
			return errors.New("DATA scope字段不精确")
		}
	default:
		return errors.New("未知RaftPlane scope种类")
	}
	return nil
}
func validScopeText(v string) bool {
	if v == "" || len(v) > 128 || !utf8.ValidString(v) {
		return false
	}
	for _, r := range v {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func (h Header) Validate() error {
	if err := h.Scope.Validate(); err != nil {
		return err
	}
	if !validScopeText(h.FromNode) || !validScopeText(h.ToNode) || h.From == 0 || h.To == 0 || h.BootID == ([16]byte{}) || h.RunID == ([16]byte{}) || h.Nonce == ([16]byte{}) || h.Epoch == 0 {
		return errors.New("RaftPlane header身份/运行字段无效")
	}
	return nil
}

func validateControlRequest(r ControlRequest, header Header) error {
	if r.ServiceAction != nil {
		return errors.New("历史服务命令只能通过受限会话查询")
	}
	if r.Nonce == ([16]byte{}) || r.Nonce != header.Nonce {
		return errors.New("控制请求nonce不匹配")
	}
	switch r.Kind {
	case ControlInitProbe:
		if r.QueueUID != "" || r.PartitionUID != "" || r.AttemptID != (meta.AttemptID{}) || r.Query != nil || hasSecurityControlPayload(r) {
			return errors.New("INIT_PROBE包含越权字段")
		}
	case ControlEnsureReplica, ControlReplicaReady:
		if header.Scope.Kind != "META" || r.QueueUID == "" || r.PartitionUID == "" || r.AttemptID == (meta.AttemptID{}) || r.Query != nil || hasSecurityControlPayload(r) {
			return errors.New("创建控制字段无效")
		}
	case ControlMetaQuery:
		if header.Scope.Kind != "META" || r.QueueUID != "" || r.PartitionUID != "" || r.AttemptID != (meta.AttemptID{}) || r.Query == nil || hasSecurityControlPayload(r) {
			return errors.New("META_QUERY字段无效")
		}
		if err := r.Query.Validate(); err != nil {
			return err
		}
		claim := r.Query.ManagementClaim
		if claim != (meta.ServiceClaim{}) && (claim.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || claim.MetaGroupUID != meta.MetaGroupUID(header.Scope.MetaGroupUID) || claim.Instance.NodeUID != meta.NodeUID(header.FromNode) || claim.Instance.BootID != header.BootID) {
			return errors.New("META_QUERY来源与受信传输身份不符")
		}
		switch r.Query.Kind {
		case metastore.QueryOwnReplicaReplacement, metastore.QueryOwnReplicaRetirement, metastore.QueryOwnDataControl:
			if r.Query.Kind == metastore.QueryOwnDataControl && r.Query.OwnDataControl.Retirement == nil {
				return errors.New("固定Meta传输的自身控制只接受退休挑战")
			}
			own := r.Query.Authority.Claim
			if own.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || own.MetaGroupUID != meta.MetaGroupUID(header.Scope.MetaGroupUID) || own.Instance.NodeUID != meta.NodeUID(header.FromNode) || own.Instance.BootID != header.BootID {
				return errors.New("自身替换来源与固定Meta传输主体不符")
			}
		case metastore.QueryMeta, metastore.QueryNode, metastore.QueryClusterNodes, metastore.QueryQueue, metastore.QueryPartition, metastore.QueryQueueName, metastore.QueryAction, metastore.QueryAudit, metastore.QueryQueueTopology, metastore.QueryQueueDataRoute, metastore.QueryNodeAssignments, metastore.QueryOperation, metastore.QueryInitialCatalog:
		case metastore.QueryServiceSession, metastore.QueryService:
			if r.Query.ManagementClaim != (meta.ServiceClaim{}) {
				return errors.New("服务身份事实只供固定Meta内部协调查询")
			}
		case metastore.QueryEnforcement, metastore.QueryPolicyRollout:
			if r.Query.Limit == 0 || r.Query.Limit > 128 {
				return errors.New("META_QUERY分页限制无效")
			}
		default:
			return errors.New("META_QUERY类型不在固定只读allowlist")
		}
	case ControlAuthority:
		if r.QueueUID != "" || r.PartitionUID != "" || r.AttemptID != (meta.AttemptID{}) || r.Query != nil || r.Authority == nil || r.Registration != nil || r.Install != nil || r.Stop != nil || r.Observation != nil {
			return errors.New("AUTHORITY 字段不精确")
		}
		return r.Authority.Validate(header)
	case ControlRegisterService:
		in := r.Registration
		if header.Scope.Kind != "META" || r.QueueUID != "" || r.PartitionUID != "" || r.AttemptID != (meta.AttemptID{}) || r.Query != nil || r.Authority != nil || in == nil || r.Install != nil || r.Stop != nil || r.Observation != nil || in.Instance.Validate() != nil || in.Instance.NodeUID != meta.NodeUID(header.FromNode) || in.Instance.BootID != header.BootID || in.PublicKey == ([32]byte{}) || in.ProofNonce == ([16]byte{}) || in.ProofNonce != r.Nonce || len(in.ProofSignature) != 64 {
			return errors.New("REGISTER_SERVICE 身份或字段不精确")
		}
		if err := meta.VerifyServiceRegistrationProof(headerScopeCluster(header), *in); err != nil {
			return err
		}
	case ControlRecordServiceInstall:
		if header.Scope.Kind != "META" || hasLegacyControlFields(r) || r.Authority != nil || r.Registration != nil || r.Install == nil || r.Stop != nil || r.Observation != nil || r.Install.Receipt.Nonce != r.Nonce || r.Install.Receipt.Instance.NodeUID != meta.NodeUID(header.FromNode) || r.Install.Receipt.Instance.BootID != header.BootID || r.Install.Receipt.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || meta.VerifyServiceInstallReceipt(r.Install.Receipt) != nil {
			return errors.New("RECORD_SERVICE_INSTALL 身份或字段无效")
		}
	case ControlRecordServiceStop:
		if header.Scope.Kind != "META" || hasLegacyControlFields(r) || r.Authority != nil || r.Registration != nil || r.Install != nil || r.Stop == nil || r.Observation != nil || r.Stop.Receipt.Nonce != r.Nonce || r.Stop.Receipt.Instance.NodeUID != meta.NodeUID(header.FromNode) || r.Stop.Receipt.Instance.BootID != header.BootID || r.Stop.Receipt.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || meta.VerifyServiceStopReceipt(r.Stop.Receipt) != nil {
			return errors.New("RECORD_SERVICE_STOP 身份或字段无效")
		}
	case ControlRecordPolicyObservation:
		if header.Scope.Kind != "META" || hasLegacyControlFields(r) || r.Authority != nil || r.Registration != nil || r.Install != nil || r.Stop != nil || r.Observation == nil || policyObservationControlNonce(r.Observation.Observation) != r.Nonce || r.Observation.Observation.NodeUID != meta.NodeUID(header.FromNode) || r.Observation.Observation.BootID != header.BootID || r.Observation.Observation.ClusterUID != meta.ClusterUID(header.Scope.ClusterUID) || meta.VerifyPolicyObservation(r.Observation.Observation) != nil {
			return errors.New("RECORD_POLICY_OBSERVATION 身份或字段无效")
		}
	default:
		return errors.New("不支持的控制请求")
	}
	return nil
}

func policyObservationControlNonce(observation meta.PolicyObservation) [16]byte {
	digest := sha256.Sum256(append([]byte("rivetmq.policy.control-nonce/v1"), meta.PolicyObservationSigningBytes(observation)...))
	var nonce [16]byte
	copy(nonce[:], digest[:16])
	if nonce == ([16]byte{}) {
		nonce[15] = 1
	}
	return nonce
}

// Validate对本地直达与网络控制调用执行同一套固定载荷校验。
func (r ControlRequest) Validate(header Header) error {
	if err := header.Validate(); err != nil {
		return err
	}
	return validateControlRequest(r, header)
}

func hasSecurityControlPayload(r ControlRequest) bool {
	return r.Authority != nil || r.Registration != nil || r.Install != nil || r.Stop != nil || r.Observation != nil || r.ServiceAction != nil
}

func hasLegacyControlFields(r ControlRequest) bool {
	return r.QueueUID != "" || r.PartitionUID != "" || r.AttemptID != (meta.AttemptID{}) || r.Query != nil
}

func headerScopeCluster(header Header) meta.ClusterUID {
	return meta.ClusterUID(header.Scope.ClusterUID)
}

type wireRecordHeader struct {
	Kind         recordKind
	Header       Header
	File         storage.SnapshotFileID
	Offset       uint64
	Sequence     uint64
	HeaderBytes  uint32
	PayloadBytes uint64
}

func encodeWireHeader(kind recordKind, h Header, payloadBytes uint64, limits Limits) ([]byte, error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	if kind < recordMessage || kind > recordResponse {
		return nil, errors.New("未知记录类型")
	}
	b, err := json.Marshal(h)
	if err != nil {
		return nil, err
	}
	if len(b) > int(limits.MaxHeaderBytes) || len(b) > maxRecordHeader {
		return nil, errors.New("记录header超过硬上限")
	}
	if payloadBytes > limits.MaxRecordBytes || recordFixedBytes+uint64(len(b))+payloadBytes > limits.MaxRecordBytes {
		return nil, errors.New("记录总长度超过硬上限")
	}
	var fixed [recordFixedBytes]byte
	copy(fixed[:8], recordMagic[:])
	binary.BigEndian.PutUint16(fixed[8:10], 1)
	fixed[10] = byte(kind)
	binary.BigEndian.PutUint32(fixed[12:16], uint32(len(b)))
	binary.BigEndian.PutUint64(fixed[16:24], payloadBytes)
	return append(fixed[:], b...), nil
}

func decodeWireHeader(r io.Reader, limits Limits) (wireRecordHeader, error) {
	var out wireRecordHeader
	var fixed [recordFixedBytes]byte
	if _, err := io.ReadFull(r, fixed[:]); err != nil {
		return out, err
	}
	if !bytes.Equal(fixed[:8], recordMagic[:]) || binary.BigEndian.Uint16(fixed[8:10]) != 1 || fixed[11] != 0 {
		return out, errors.New("记录magic/version/reserved无效")
	}
	out.Kind = recordKind(fixed[10])
	if out.Kind < recordMessage || out.Kind > recordResponse {
		return out, errors.New("未知记录类型")
	}
	out.HeaderBytes = binary.BigEndian.Uint32(fixed[12:16])
	out.PayloadBytes = binary.BigEndian.Uint64(fixed[16:24])
	if out.HeaderBytes == 0 || out.HeaderBytes > limits.MaxHeaderBytes || out.HeaderBytes > maxRecordHeader || out.PayloadBytes > limits.MaxRecordBytes || recordFixedBytes+uint64(out.HeaderBytes)+out.PayloadBytes > limits.MaxRecordBytes {
		return out, errors.New("记录长度超过上限")
	}
	b := make([]byte, int(out.HeaderBytes))
	if _, err := io.ReadFull(r, b); err != nil {
		return out, err
	}
	var err error
	if out.Kind == recordSnapshotChunk || out.Kind == recordSnapshotEnd {
		if out.Kind == recordSnapshotEnd {
			var typed struct {
				Header   Header `json:"header"`
				Sequence uint64 `json:"sequence"`
			}
			if err = decodeCanonical(b, &typed); err != nil {
				return out, err
			}
			out.Header, out.Sequence = typed.Header, typed.Sequence
		} else {
			var typed struct {
				Header   Header                 `json:"header"`
				File     storage.SnapshotFileID `json:"file"`
				Offset   uint64                 `json:"offset"`
				Sequence uint64                 `json:"sequence"`
			}
			if err = decodeCanonical(b, &typed); err != nil {
				return out, err
			}
			out.Header, out.File, out.Offset, out.Sequence = typed.Header, typed.File, typed.Offset, typed.Sequence
		}
		if out.Sequence == 0 || (out.Kind == recordSnapshotChunk && (out.File.Kind == 0 || out.File.ID == ([16]byte{}))) || (out.Kind == recordSnapshotEnd && (out.File != (storage.SnapshotFileID{}) || out.Offset != 0)) {
			return out, errors.New("snapshot typed header无效")
		}
	} else if err = decodeCanonical(b, &out.Header); err != nil {
		return out, err
	}
	if err = out.Header.Validate(); err != nil {
		return out, err
	}
	if out.Kind == recordControl || out.Kind == recordSnapshotStart || out.Kind == recordResponse {
		if out.PayloadBytes > limits.MaxControlBytes {
			return out, errors.New("控制记录payload超过上限")
		}
	}
	if out.Kind == recordSnapshotChunk && out.PayloadBytes > uint64(limits.MaxSnapshotChunk) {
		return out, errors.New("snapshot chunk超过上限")
	}
	if out.Kind == recordSnapshotEnd && out.PayloadBytes != 0 {
		return out, errors.New("snapshot END不得带payload")
	}
	return out, nil
}

func encodeTypedRecord(kind recordKind, h Header, extra any, payloadBytes uint64, l Limits) ([]byte, error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	var raw []byte
	var err error
	switch x := extra.(type) {
	case storage.SnapshotChunk:
		raw, err = json.Marshal(struct {
			Header   Header                 `json:"header"`
			File     storage.SnapshotFileID `json:"file"`
			Offset   uint64                 `json:"offset"`
			Sequence uint64                 `json:"sequence"`
		}{h, x.File, x.Offset, x.Sequence})
	case uint64:
		raw, err = json.Marshal(struct {
			Header   Header `json:"header"`
			Sequence uint64 `json:"sequence"`
		}{h, x})
	default:
		return nil, errors.New("typed record header type unknown")
	}
	if err != nil {
		return nil, err
	}
	if len(raw) > int(l.MaxHeaderBytes) || len(raw) > maxRecordHeader {
		return nil, errors.New("typed record header超限")
	}
	if payloadBytes > l.MaxRecordBytes || recordFixedBytes+uint64(len(raw))+payloadBytes > l.MaxRecordBytes {
		return nil, errors.New("typed record长度超限")
	}
	var fixed [recordFixedBytes]byte
	copy(fixed[:8], recordMagic[:])
	binary.BigEndian.PutUint16(fixed[8:10], 1)
	fixed[10] = byte(kind)
	binary.BigEndian.PutUint32(fixed[12:16], uint32(len(raw)))
	binary.BigEndian.PutUint64(fixed[16:24], payloadBytes)
	return append(fixed[:], raw...), nil
}

func readPayload(r io.Reader, header wireRecordHeader) ([]byte, error) {
	if header.PayloadBytes > uint64(math.MaxInt) {
		return nil, errors.New("payload长度超出本机范围")
	}
	payload := make([]byte, int(header.PayloadBytes))
	_, err := io.ReadFull(r, payload)
	return payload, err
}

func decodeCanonical(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("JSON存在尾随内容")
	}
	canonical, err := json.Marshal(dst)
	if err != nil || !bytes.Equal(canonical, data) {
		return errors.New("JSON不是规范编码")
	}
	return nil
}

func validateControlResponse(request ControlRequest, response ControlResponse) error {
	if response.Nonce != request.Nonce || response.BootID == ([16]byte{}) {
		return errors.New("控制响应nonce或BootID无效")
	}
	count := 0
	if response.Init != nil {
		count++
	}
	if response.Readiness != nil {
		count++
	}
	if response.Proof != nil {
		count++
	}
	if response.Result != nil {
		count++
	}
	if response.Error != "" {
		if count != 0 || len(response.Error) > 1024 || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("错误响应混合数据或超长")
		}
		return nil
	}
	switch request.Kind {
	case ControlInitProbe:
		if count != 1 || response.Init == nil || response.Init.BootID != response.BootID {
			return errors.New("INIT_PROBE响应类型不匹配")
		}
	case ControlReplicaReady:
		if count != 1 || response.Readiness == nil || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("READY响应类型不匹配")
		}
	case ControlMetaQuery, ControlServiceAction, ControlOwnDataLayout, ControlServiceDiscovery:
		if request.Kind == ControlMetaQuery && (request.Query == nil || response.Proof != nil && response.Proof.ManagementClaim != request.Query.ManagementClaim) {
			return errors.New("META_QUERY响应丢失或替换管理来源")
		}
		if count != 1 || response.Proof == nil || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("META_QUERY响应类型不匹配")
		}
	case ControlAuthority:
		if count != 1 || response.Proof == nil || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("AUTHORITY响应类型不匹配")
		}
	case ControlRegisterService, ControlRecordServiceInstall, ControlRecordServiceStop, ControlRecordPolicyObservation:
		if count != 1 || response.Result == nil || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("安全写控制响应类型不匹配")
		}
	case ControlEnsureReplica:
		if count != 0 || response.ServicePublicKey != ([32]byte{}) {
			return errors.New("ENSURE响应包含意外payload")
		}
	}
	return nil
}

var _ = fmt.Sprintf
var _ = strings.TrimSpace
