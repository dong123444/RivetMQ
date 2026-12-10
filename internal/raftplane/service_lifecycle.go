package raftplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const (
	serviceLifecyclePath              = "/node/service-lifecycle/v1"
	serviceLifecycleMaxBytes          = 8 << 20
	ownGrantNotAdmittedText           = "own DATA grant not admitted"
	ServiceLifecycleOwnStart          = "OWN_START"
	ServiceLifecycleOwnClaimResult    = "OWN_CLAIM_RESULT"
	ServiceLifecycleOwnGrant          = "OWN_GRANT"
	ServiceLifecycleOwnGrantResult    = "OWN_GRANT_RESULT"
	ServiceLifecycleReplicaProgress   = "REPLICA_PROGRESS"
	ServiceLifecycleRetireTarget      = "RETIRE_TARGET"
	ServiceLifecycleInstallCapability = meta.ServiceTargetInstall
	ServiceLifecycleObserveTarget     = meta.ServiceTargetObserve
	ServiceLifecycleProbeTarget       = meta.ServiceTargetProbeKind
)

// ErrOwnGrantNotAdmitted 表示这次自身 DATA 授权在 Raft 接纳前已被明确拒绝。
var ErrOwnGrantNotAdmitted = errors.New("自身 DATA 授权未接纳")

// ServiceLifecycleRequest仅承载本节点签名启动/授权及对应原动作查询。
type ServiceLifecycleRequest struct {
	Bootstrap           BootstrapRequest
	Kind                string
	Admin               meta.AdminContext
	Takeover            meta.BeginServiceTakeoverInput
	Grant               *meta.GrantServiceDataInput
	Control             *meta.ServiceTargetControl
	ReplicaProgress     *meta.AdvanceReplicaReplacementInput `json:",omitempty"`
	Retirement          *meta.ServiceRetirementControl       `json:",omitempty"`
	ExpectedFingerprint [32]byte
}

// ServiceLifecycleResponse 回显请求信封，并携带 Meta 线性读取证明。
type ServiceLifecycleResponse struct {
	Bootstrap           BootstrapRequest
	Kind                string
	ActionProof         *metaraft.ReadProof
	ClaimProof          *metaraft.ReadProof
	GrantProof          *metaraft.ReadProof
	CapabilityInstalled *ServiceCapabilityInstallResult
	TargetObservation   *meta.ServiceTargetObservation
	TargetProbe         *meta.ServiceTargetProbe
	RetirementEvidence  *meta.ServiceRetirementEvidence
}

// ServiceCapabilityInstallResult只回报Data应用事实；不能作为DATA可授予资格。
type ServiceCapabilityInstallResult struct {
	Code            queue.ServiceFenceCode
	Record          *queue.ServiceCapabilityRecord
	AppliedPosition queue.Position
}

// Validate 限定为真实签名的自身启动接管或历史动作查询。
func (r ServiceLifecycleRequest) Validate() error {
	b := r.Bootstrap
	// 统一启动允许RF1 controller向自身发起同一协议；原动态bootstrap端点仍禁止自请求。
	if !validBootstrapText(b.ClusterUID) || !validBootstrapText(b.MetaGroupUID) || !validBootstrapText(b.FromNodeUID) || !validBootstrapText(b.ToNodeUID) || b.FromBootID == ([16]byte{}) || b.Nonce == ([16]byte{}) || b.MetaBootstrapDigest == ([32]byte{}) {
		return errors.New("自身启动请求范围或身份不完整")
	}
	if r.Kind == ServiceLifecycleRetireTarget {
		c := r.Retirement
		if c == nil || c.Verify() != nil || string(c.Coordinator.ClusterUID) != b.ClusterUID || string(c.Coordinator.MetaGroupUID) != b.MetaGroupUID || string(c.Coordinator.Instance.NodeUID) != b.FromNodeUID || c.Coordinator.Instance.BootID != b.FromBootID || string(c.Owner) != b.ToNodeUID || c.ReplicaID != b.ControllerReplicaID || c.BootstrapDigest != b.MetaBootstrapDigest || c.Nonce != b.Nonce || r.Control != nil || r.Grant != nil || r.ReplicaProgress != nil || r.Admin != (meta.AdminContext{}) || !reflect.DeepEqual(r.Takeover, meta.BeginServiceTakeoverInput{}) || r.ExpectedFingerprint != ([32]byte{}) {
			return errors.New("退休目标控制与信封或互斥载荷不匹配")
		}
		return nil
	}
	if r.Retirement != nil {
		return errors.New("其他操作不得夹带退休控制")
	}
	if r.Kind == ServiceLifecycleReplicaProgress {
		i := r.ReplicaProgress
		if i == nil || b.ControllerReplicaID == 0 || r.Control != nil || r.Grant != nil || r.ExpectedFingerprint != ([32]byte{}) || r.Admin != (meta.AdminContext{}) || !reflect.DeepEqual(r.Takeover, meta.BeginServiceTakeoverInput{}) {
			return errors.New("替换进度只允许独立签名证据")
		}
		q := i.Request
		claim, nonce := q.Source, q.Nonce
		if i.Fenced != nil {
			claim, nonce = i.Fenced.Claim, i.Fenced.Nonce
		}
		if string(claim.Instance.NodeUID) != b.FromNodeUID || claim.Instance.BootID != b.FromBootID || nonce != b.Nonce || string(claim.MetaGroupUID) != b.MetaGroupUID || string(claim.ClusterUID) != b.ClusterUID {
			return errors.New("替换进度来源与信封不符")
		}
		return (meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, AdvanceReplicaReplacement: i}).Validate()
	}
	if r.ReplicaProgress != nil {
		return errors.New("其他操作不得夹带替换证据")
	}
	if r.Kind == ServiceLifecycleInstallCapability || r.Kind == ServiceLifecycleObserveTarget || r.Kind == ServiceLifecycleProbeTarget {
		c := r.Control
		if c == nil || meta.VerifyServiceTargetControl(*c) != nil || c.Kind != r.Kind || c.Coordinator.ClusterUID != meta.ClusterUID(b.ClusterUID) || c.Coordinator.MetaGroupUID != meta.MetaGroupUID(b.MetaGroupUID) || string(c.Coordinator.Instance.NodeUID) != b.FromNodeUID || c.Coordinator.Instance.BootID != b.FromBootID || string(c.Owner) != b.ToNodeUID || c.BootstrapDigest != b.MetaBootstrapDigest || c.Nonce != b.Nonce || r.Admin != (meta.AdminContext{}) || r.Grant != nil || !reflect.DeepEqual(r.Takeover, meta.BeginServiceTakeoverInput{}) || r.ExpectedFingerprint != ([32]byte{}) {
			return errors.New("目标控制与信封、签名身份或互斥载荷不匹配")
		}
		return nil
	}
	if r.Control != nil {
		return errors.New("自身启动/授权不得混入目标控制载荷")
	}
	if r.Retirement != nil {
		return errors.New("普通生命周期操作不得夹带退休控制")
	}
	if b.ControllerReplicaID == 0 {
		return errors.New("自身启动/授权必须指向固定controller")
	}
	if err := r.Admin.Validate(); err != nil {
		return err
	}
	switch r.Kind {
	case ServiceLifecycleOwnStart, ServiceLifecycleOwnClaimResult:
		if r.Grant != nil || r.Takeover.NodeUID != meta.NodeUID(b.FromNodeUID) {
			return errors.New("自身启动载荷混合或调用节点不匹配")
		}
		if err := meta.VerifyServiceStartProof(meta.ClusterUID(b.ClusterUID), meta.MetaGroupUID(b.MetaGroupUID), r.Admin, r.Takeover); err != nil {
			return err
		}
	case ServiceLifecycleOwnGrant, ServiceLifecycleOwnGrantResult:
		if r.Grant == nil || !reflect.DeepEqual(r.Takeover, meta.BeginServiceTakeoverInput{}) {
			return errors.New("自身授权缺少固定载荷或混合接管请求")
		}
		claim := r.Grant.Claim
		if string(claim.ClusterUID) != b.ClusterUID || string(claim.MetaGroupUID) != b.MetaGroupUID || string(claim.Instance.NodeUID) != b.FromNodeUID {
			return errors.New("自身授权claim与信封范围或节点不匹配")
		}
		if err := meta.VerifyServiceDataGrantRequest(r.Admin, *r.Grant); err != nil {
			return err
		}
		if r.Kind == ServiceLifecycleOwnGrant && (claim.Instance.BootID != b.FromBootID || r.Grant.Nonce != b.Nonce) {
			return errors.New("自身授权写入与当前Boot或nonce不匹配")
		}
	default:
		return errors.New("服务生命周期操作不在固定白名单")
	}
	command := r.signedCommand()
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return err
	}
	if r.ExpectedFingerprint != ([32]byte{}) && r.ExpectedFingerprint != fingerprint {
		return errors.New("服务生命周期预期fingerprint与原签名动作不匹配")
	}
	if r.Kind == ServiceLifecycleOwnStart && (r.Bootstrap.FromBootID != r.Takeover.Start.Identity.BootID || r.Bootstrap.Nonce != r.Takeover.Start.Nonce) {
		return errors.New("自身启动请求与信封BootID或nonce不匹配")
	}
	return nil
}

func (r ServiceLifecycleRequest) signedCommand() meta.Command {
	admin := r.Admin
	if r.Grant != nil {
		grant := r.Grant.Clone()
		return meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: meta.ClusterUID(r.Bootstrap.ClusterUID), MetaGroupUID: meta.MetaGroupUID(r.Bootstrap.MetaGroupUID), Admin: &admin, GrantServiceData: &grant}
	}
	takeover := r.Takeover.Clone()
	return meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: meta.ClusterUID(r.Bootstrap.ClusterUID), MetaGroupUID: meta.MetaGroupUID(r.Bootstrap.MetaGroupUID), Admin: &admin, BeginServiceTakeover: &takeover}
}

// ValidateResponse 拒绝无法绑定到原始签名动作及提交位置的响应。
func (r ServiceLifecycleRequest) ValidateResponse(response ServiceLifecycleResponse) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if r.Kind == ServiceLifecycleReplicaProgress {
		if !reflect.DeepEqual(response, ServiceLifecycleResponse{Bootstrap: r.Bootstrap, Kind: r.Kind}) {
			return errors.New("替换进度响应与请求不符")
		}
		return nil
	}
	if r.Control != nil {
		return r.validateTargetControlResponse(response)
	}
	if r.Kind == ServiceLifecycleRetireTarget {
		if response.Bootstrap != r.Bootstrap || response.Kind != r.Kind || response.ActionProof != nil || response.ClaimProof != nil || response.GrantProof != nil || response.CapabilityInstalled != nil || response.TargetObservation != nil || response.TargetProbe != nil || response.RetirementEvidence == nil || !reflect.DeepEqual(response.RetirementEvidence.Control, *r.Retirement) || response.RetirementEvidence.Verify() != nil {
			return errors.New("退休目标响应未精确回显已签控制及有效证据")
		}
		return nil
	}
	if response.RetirementEvidence != nil {
		return errors.New("其他生命周期响应不得混入退休证据")
	}
	if response.CapabilityInstalled != nil || response.TargetObservation != nil || response.TargetProbe != nil {
		return errors.New("原动作响应不得混入目标控制结果")
	}
	if response.Bootstrap != r.Bootstrap || response.Kind != r.Kind || response.ActionProof == nil {
		return errors.New("服务生命周期响应未回显请求或缺少原动作证明")
	}
	command := r.signedCommand()
	if err := validateServiceLifecycleActionProof(r, command, *response.ActionProof); err != nil {
		return err
	}
	if r.Grant != nil {
		if response.ClaimProof != nil || response.ActionProof.Value.Found != (response.GrantProof != nil) || r.Kind == ServiceLifecycleOwnGrant && !response.ActionProof.Value.Found {
			return errors.New("自身授权缺少原审计或混入接管证明")
		}
		if response.GrantProof != nil {
			return validateServiceLifecycleGrantProof(r, command, *response.ActionProof, *response.GrantProof)
		}
		return nil
	}
	if response.GrantProof != nil {
		return errors.New("接管响应不能携带授权审计")
	}
	if response.ClaimProof != nil {
		if response.ActionProof.Value.Action == nil {
			return errors.New("没有原始动作时不得返回审计claim证明")
		}
		if err := validateServiceLifecycleClaimProof(r, command, *response.ActionProof, *response.ClaimProof); err != nil {
			return err
		}
	}
	if response.ActionProof.Value.Found && response.ClaimProof == nil {
		return errors.New("原始接管动作缺少其审计证明")
	}
	return nil
}

func (r ServiceLifecycleRequest) validateTargetControlResponse(response ServiceLifecycleResponse) error {
	if response.Bootstrap != r.Bootstrap || response.Kind != r.Kind || response.ActionProof != nil || response.ClaimProof != nil || response.GrantProof != nil {
		return errors.New("目标控制响应信封或互斥载荷不匹配")
	}
	c := r.Control
	if r.Kind == ServiceLifecycleProbeTarget {
		probe := response.TargetProbe
		digest, err := meta.ServiceTargetControlSigningBytes(*c)
		if err != nil || probe == nil || response.CapabilityInstalled != nil || response.TargetObservation != nil || meta.VerifyServiceTargetProbe(*probe) != nil || probe.Reporter.ClusterUID != c.Coordinator.ClusterUID || probe.Reporter.MetaGroupUID != c.Coordinator.MetaGroupUID || probe.Reporter.Instance.NodeUID != c.Owner || probe.ReplicaID != c.OwnerReplicaID || !bytes.Equal(probe.RequestDigest[:], digest) {
			return errors.New("目标路由提示未绑定原请求或真实owner")
		}
		return nil
	}
	if response.TargetProbe != nil {
		return errors.New("资格观察或安装不能混入路由提示")
	}
	if r.Kind == ServiceLifecycleInstallCapability {
		got := response.CapabilityInstalled
		if got == nil || response.TargetObservation != nil || got.AppliedPosition.Index == 0 || got.AppliedPosition.Ordinal != 0 {
			return errors.New("目标安装缺少确定应用事实")
		}
		switch got.Code {
		case queue.ServiceFenceApplied, queue.ServiceFenceAlreadyApplied:
			if got.Record == nil || got.Record.Validate() != nil || got.Record.Input.Fence.Token.ClusterUID != string(c.Grant.Claim.ClusterUID) || got.Record.Input.Fence.Token.MetaGroupUID != string(c.Grant.Claim.MetaGroupUID) || got.Record.Input.Fence.Token.NodeUID != string(c.Grant.Claim.Instance.NodeUID) || got.Record.Input.Fence.Token.Epoch != c.Grant.Claim.Instance.ServiceEpoch || got.Record.Input.Fence.Token.BootID != c.Grant.Claim.Instance.BootID || got.Record.Input.Fence.Token.PublicKey != c.Grant.Claim.PublicKey || got.Record.Input.Fence.ClaimActionID != string(c.Grant.Claim.ActionID) || got.Record.Input.Fence.ClaimPosition != c.Grant.Claim.Position || got.Record.Input.GrantActionID != string(c.Grant.ActionID) || got.Record.Input.GrantPosition != c.Grant.Position || got.Record.Input.Target != c.Target || got.Record.InstalledPosition.Index > got.AppliedPosition.Index {
				return errors.New("目标安装结果未绑定完整原grant")
			}
		case queue.ServiceFenceStale, queue.ServiceFenceConflict, queue.ServiceFenceInvalidCommand, queue.ServiceFenceResourceLimit:
			if got.Record != nil && (got.Record.Validate() != nil || got.Record.InstalledPosition.Index > got.AppliedPosition.Index) {
				return errors.New("拒绝安装返回无效head")
			}
		default:
			return errors.New("目标安装结果代码无效")
		}
		return nil
	}
	o := response.TargetObservation
	digest, err := meta.ServiceTargetControlSigningBytes(*c)
	if err != nil || o == nil || response.CapabilityInstalled != nil || meta.VerifyServiceTargetObservation(*o) != nil || o.Subject != c.Grant.Claim || o.GrantActionID != c.Grant.ActionID || o.GrantPosition != c.Grant.Position || o.GrantDigest != c.Grant.Digest || o.Target != c.Target || o.Reporter.Instance.NodeUID != c.Owner || o.ReplicaID != c.OwnerReplicaID || o.Nonce != c.Nonce || !bytes.Equal(o.RequestDigest[:], digest) {
		return errors.New("目标观察未绑定请求、目标owner或完整授权")
	}
	return nil
}

func validateServiceLifecycleActionProof(request ServiceLifecycleRequest, command meta.Command, proof metaraft.ReadProof) error {
	b := request.Bootstrap
	if proof.RequestID != b.Nonce || string(proof.ClusterUID) != b.ClusterUID || string(proof.MetaGroupUID) != b.MetaGroupUID || proof.ReplicaID != b.ControllerReplicaID || proof.RunID == ([16]byte{}) || proof.ObservedTerm == 0 || proof.ReadIndex == 0 || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex {
		return errors.New("服务生命周期Action线性证明无效")
	}
	v := proof.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != proof.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 {
		return errors.New("服务生命周期Action证明元数据范围或位置无效")
	}
	if !reflect.DeepEqual(v, metastore.ReadValue{Found: v.Found, Meta: v.Meta, Action: v.Action}) || !v.Found && v.Action != nil || v.Found && v.Action == nil {
		return errors.New("服务生命周期Action证明包含额外或不一致的载荷")
	}
	if !v.Found {
		return nil
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return err
	}
	a := v.Action
	r := a.FirstResult
	subject := request.Takeover.NodeUID
	if request.Grant != nil {
		subject = request.Grant.Claim.Instance.NodeUID
		if r.Revision != request.Grant.Claim.Instance.ServiceEpoch {
			return errors.New("授权原结果代次不匹配签名claim")
		}
	}
	if a.ActionID != request.Admin.ActionID || a.Fingerprint != fingerprint || a.AuditSequence == 0 || a.AuditSequence > v.Meta.AuditSequence || r.ActionID != a.ActionID || r.AuditSequence != a.AuditSequence || r.AppliedPosition.Index == 0 || r.AppliedPosition.Ordinal != 0 || r.AppliedPosition.Index > proof.AppliedIndex || r.QueueUID != "" || r.NodeUID != subject {
		return errors.New("服务生命周期Action首次结果未绑定原签名动作或读取位置")
	}
	switch r.Code {
	case meta.CodeApplied, meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState, meta.CodeResourceLimit:
		return nil
	default:
		return errors.New("服务生命周期Action首次结果代码无效")
	}
}

func validateServiceLifecycleGrantProof(request ServiceLifecycleRequest, command meta.Command, action, proof metaraft.ReadProof) error {
	b := request.Bootstrap
	if proof.RequestID == ([16]byte{}) || proof.RequestID == action.RequestID || string(proof.ClusterUID) != b.ClusterUID || string(proof.MetaGroupUID) != b.MetaGroupUID || proof.ReplicaID != b.ControllerReplicaID || proof.RunID != action.RunID || proof.ObservedTerm == 0 || proof.ReadIndex < action.ReadIndex || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex {
		return errors.New("自身授权审计线性证明无效")
	}
	v := proof.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition != (queue.Position{Index: proof.AppliedIndex}) || !v.Found || v.Audit == nil || !reflect.DeepEqual(v, metastore.ReadValue{Found: v.Found, Meta: v.Meta, Audit: v.Audit}) {
		return errors.New("自身授权审计范围、位置或载荷无效")
	}
	audit := v.Audit
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || audit.Validate() != nil || audit.Kind != meta.CmdGrantServiceData || audit.GrantRequest == nil || !reflect.DeepEqual(*audit.GrantRequest, *request.Grant) || audit.Context != request.Admin || audit.Fingerprint != fingerprint || audit.Sequence != action.Value.Action.AuditSequence || audit.Sequence > v.Meta.AuditSequence || audit.Position != action.Value.Action.FirstResult.AppliedPosition || audit.Position.Index > proof.AppliedIndex || audit.Result != action.Value.Action.FirstResult {
		return errors.New("自身授权审计未证明原始签名请求和首次结果")
	}
	if audit.Result.Code == meta.CodeApplied {
		if _, err := meta.ServiceDataGrantFromRequest(audit.Context, *audit.GrantRequest, audit.Position); err != nil {
			return err
		}
	}
	return nil
}

func validateServiceLifecycleClaimProof(request ServiceLifecycleRequest, command meta.Command, action, proof metaraft.ReadProof) error {
	b := request.Bootstrap
	if proof.RequestID == ([16]byte{}) || proof.RequestID == action.RequestID || string(proof.ClusterUID) != b.ClusterUID || string(proof.MetaGroupUID) != b.MetaGroupUID || proof.ReplicaID != b.ControllerReplicaID || proof.RunID == ([16]byte{}) || proof.ObservedTerm == 0 || proof.ReadIndex == 0 || proof.CommitIndex < proof.ReadIndex || proof.AppliedIndex < proof.ReadIndex || proof.AppliedIndex > proof.CommitIndex {
		return errors.New("服务生命周期审计claim线性证明无效")
	}
	v := proof.Value
	if v.Meta.Validate() != nil || string(v.Meta.ClusterUID) != b.ClusterUID || string(v.Meta.MetaGroupUID) != b.MetaGroupUID || v.Meta.BootstrapDigest != b.MetaBootstrapDigest || v.Meta.AppliedPosition.Index != proof.AppliedIndex || v.Meta.AppliedPosition.Ordinal != 0 || !v.Found || v.Audit == nil || !reflect.DeepEqual(v, metastore.ReadValue{Found: v.Found, Meta: v.Meta, Audit: v.Audit}) {
		return errors.New("服务生命周期审计claim证明载荷或读取位置无效")
	}
	audit := v.Audit
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return err
	}
	if audit.Validate() != nil || audit.Sequence == 0 || audit.Sequence > v.Meta.AuditSequence || audit.Position.Index > proof.AppliedIndex || audit.Sequence != action.Value.Action.AuditSequence || audit.Context != request.Admin || audit.Kind != meta.CmdBeginServiceTakeover || audit.Fingerprint != fingerprint || audit.ServiceSessionRequest == nil || !reflect.DeepEqual(*audit.ServiceSessionRequest, request.Takeover) || audit.Position.Index != action.Value.Action.FirstResult.AppliedPosition.Index || audit.Position.Ordinal != 0 || !reflect.DeepEqual(audit.Result, action.Value.Action.FirstResult) {
		return errors.New("服务生命周期审计未证明原始接管结果")
	}
	if audit.Result.Code == meta.CodeApplied {
		session := audit.AfterServiceSession
		if session == nil || session.Validate() != nil || string(session.ClusterUID) != b.ClusterUID || string(session.NodeUID) != b.FromNodeUID || session.ClaimActionID != request.Admin.ActionID || session.ClaimPosition != audit.Position || session.Instance.NodeUID != request.Takeover.NodeUID || session.Instance.BootID != request.Takeover.Start.Identity.BootID || session.PublicKey != request.Takeover.Start.PublicKey {
			return errors.New("原接管审计中的claim与签名启动请求不匹配")
		}
	} else if audit.AfterServiceSession != nil {
		return errors.New("未应用的原接管动作不能携带claim")
	}
	return nil
}

// ServiceLifecycle 只向 envelope 指定且固定清单内的 controller 发起窄协议请求。
func (c *Client) ServiceLifecycle(ctx context.Context, request ServiceLifecycleRequest) (ServiceLifecycleResponse, error) {
	peer, fixed := c.identity.peer(request.Bootstrap.ToNodeUID)
	if !fixed {
		return ServiceLifecycleResponse{}, errors.New("服务生命周期目标不是固定controller")
	}
	return c.serviceLifecycleForPeer(ctx, peer, request)
}

// ServiceLifecycleTarget只允许固定类型的目标控制，peer由节点层的受信Meta读取提供。
func (c *Client) ServiceLifecycleTarget(ctx context.Context, peer Peer, request ServiceLifecycleRequest) (ServiceLifecycleResponse, error) {
	if request.Control == nil && request.Retirement == nil {
		return ServiceLifecycleResponse{}, errors.New("动态目标只允许签名target或退休控制")
	}
	return c.serviceLifecycleForPeer(ctx, peer, request)
}

func (c *Client) serviceLifecycleForPeer(ctx context.Context, peer Peer, request ServiceLifecycleRequest) (ServiceLifecycleResponse, error) {
	if ctx == nil {
		return ServiceLifecycleResponse{}, errors.New("context不能为空")
	}
	if err := request.Validate(); err != nil {
		return ServiceLifecycleResponse{}, err
	}
	b := request.Bootstrap
	if peer.NodeUID != b.ToNodeUID || b.FromNodeUID != c.identity.NodeUID || b.ClusterUID != c.identity.ClusterUID || b.MetaBootstrapDigest != c.identity.MetaBootstrapDigest {
		return ServiceLifecycleResponse{}, errors.New("服务生命周期身份或固定controller目标不匹配")
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) > min(serviceLifecycleMaxBytes, int(c.limits.MaxControlBytes)) {
		return ServiceLifecycleResponse{}, errors.New("服务生命周期请求超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return ServiceLifecycleResponse{}, err
	}
	defer done()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+serviceLifecyclePath, bytes.NewReader(payload))
	if err != nil {
		return ServiceLifecycleResponse{}, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doForBoundPeer(peer, req)
	if err != nil {
		return ServiceLifecycleResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err := responseError(resp)
		var rejected *HTTPError
		if request.Kind == ServiceLifecycleOwnGrant && errors.As(err, &rejected) && rejected.StatusCode == http.StatusConflict && rejected.message == ownGrantNotAdmittedText {
			return ServiceLifecycleResponse{}, ErrOwnGrantNotAdmitted
		}
		return ServiceLifecycleResponse{}, err
	}
	maxBytes := min(serviceLifecycleMaxBytes, int(c.limits.MaxControlBytes))
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return ServiceLifecycleResponse{}, err
	}
	var response ServiceLifecycleResponse
	if err := decodeBootstrapJSON(body, maxBytes, &response); err != nil {
		return ServiceLifecycleResponse{}, err
	}
	if err := request.ValidateResponse(response); err != nil {
		return ServiceLifecycleResponse{}, err
	}
	if err := requestCtx.Err(); err != nil {
		return ServiceLifecycleResponse{}, err
	}
	return response, nil
}

// NodeServiceLifecycleHandler 实现自身启动动作与历史动作证明读取。
type NodeServiceLifecycleHandler interface {
	HandleServiceLifecycle(context.Context, Peer, ServiceLifecycleRequest) (ServiceLifecycleResponse, error)
}

func (s *Server) serveServiceLifecycle(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != serviceLifecyclePath || r.URL.EscapedPath() != serviceLifecyclePath || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "invalid service lifecycle endpoint", http.StatusNotFound)
		return
	}
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	peer, err := s.identity.authenticatedBootstrapPeer(ctx, *r.TLS)
	if err != nil {
		http.Error(w, "service lifecycle authentication failed", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(NodeServiceLifecycleHandler)
	if !ok {
		http.Error(w, "service lifecycle unavailable", http.StatusNotFound)
		return
	}
	maxBytes := min(serviceLifecycleMaxBytes, int(s.limits.MaxControlBytes))
	if r.ContentLength > int64(maxBytes) {
		http.Error(w, "service lifecycle request too large", http.StatusRequestEntityTooLarge)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+1))
	var request ServiceLifecycleRequest
	if err != nil || len(body) > maxBytes || decodeBootstrapJSON(body, maxBytes, &request) != nil || request.Validate() != nil || request.Bootstrap.ClusterUID != s.identity.ClusterUID || request.Bootstrap.MetaBootstrapDigest != s.identity.MetaBootstrapDigest || request.Bootstrap.FromNodeUID != peer.NodeUID || request.Bootstrap.ToNodeUID != s.identity.NodeUID {
		http.Error(w, "service lifecycle request rejected", http.StatusBadRequest)
		return
	}
	response, err := handler.HandleServiceLifecycle(ctx, peer, request)
	if request.Kind == ServiceLifecycleOwnGrant && errors.Is(err, ErrOwnGrantNotAdmitted) && !errors.Is(err, metaraft.ErrUnknown) {
		http.Error(w, ownGrantNotAdmittedText, http.StatusConflict)
		return
	}
	if err != nil || ctx.Err() != nil {
		http.Error(w, "service lifecycle unavailable", http.StatusServiceUnavailable)
		return
	}
	if request.ValidateResponse(response) != nil {
		http.Error(w, "service lifecycle response rejected", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil || len(encoded) > maxBytes {
		http.Error(w, "service lifecycle response too large", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}
