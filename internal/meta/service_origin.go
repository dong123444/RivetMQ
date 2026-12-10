package meta

import (
	"errors"
	"reflect"
)

// ServiceControlRequest 保留服务控制命令的固定类型原始请求。
type ServiceControlRequest struct {
	ClusterUID        ClusterUID                    `json:",omitempty"`
	MetaGroupUID      MetaGroupUID                  `json:",omitempty"`
	Registration      *RegisterServiceInput         `json:",omitempty"`
	Install           *RecordServiceInstallInput    `json:",omitempty"`
	Stop              *RecordServiceStopInput       `json:",omitempty"`
	PolicyObservation *RecordPolicyObservationInput `json:",omitempty"`
}

// Clone 深复制请求中所有签名等可变字段。
func (r ServiceControlRequest) Clone() ServiceControlRequest {
	clone := r
	if r.Registration != nil {
		x := *r.Registration
		x.ProofSignature = append([]byte(nil), r.Registration.ProofSignature...)
		clone.Registration = &x
	}
	if r.Install != nil {
		x := *r.Install
		x.Receipt = r.Install.Receipt.Clone()
		clone.Install = &x
	}
	if r.Stop != nil {
		x := *r.Stop
		x.Receipt = r.Stop.Receipt.Clone()
		clone.Stop = &x
	}
	if r.PolicyObservation != nil {
		x := *r.PolicyObservation
		x.Observation = r.PolicyObservation.Observation.Clone()
		clone.PolicyObservation = &x
	}
	return clone
}

// ServiceControlRequestFromCommand 仅投影四种已约定的服务控制请求。
func ServiceControlRequestFromCommand(cmd Command) *ServiceControlRequest {
	r := &ServiceControlRequest{}
	switch cmd.Kind {
	case CmdRegisterService:
		if cmd.RegisterService != nil {
			x := *cmd.RegisterService
			x.ProofSignature = append([]byte(nil), x.ProofSignature...)
			r.Registration = &x
		}
	case CmdRecordServiceInstall:
		if cmd.RecordServiceInstall != nil {
			x := *cmd.RecordServiceInstall
			x.Receipt = x.Receipt.Clone()
			r.Install = &x
		}
	case CmdRecordServiceStop:
		if cmd.RecordServiceStop != nil {
			x := *cmd.RecordServiceStop
			x.Receipt = x.Receipt.Clone()
			r.Stop = &x
		}
	case CmdRecordPolicyObservation:
		if cmd.RecordPolicyObservation != nil {
			x := *cmd.RecordPolicyObservation
			x.Observation = x.Observation.Clone()
			r.PolicyObservation = &x
		}
	default:
		return nil
	}
	r.ClusterUID, r.MetaGroupUID = cmd.ClusterUID, cmd.MetaGroupUID
	return r
}

// ServiceControlCommand 从固定类型请求重建原始命令并校验其业务指纹。
func (a AuditRecord) ServiceControlCommand(cluster ClusterUID, group MetaGroupUID) (Command, error) {
	if a.ServiceRequest == nil {
		return Command{}, ErrInvalidCommand
	}
	if a.ServiceRequest.ClusterUID != cluster || a.ServiceRequest.MetaGroupUID != group {
		return Command{}, ErrInvalidCommand
	}
	c := Command{Kind: a.Kind, ClusterUID: cluster, MetaGroupUID: group, Admin: &a.Context, ExecutionOrigin: a.ExecutionOrigin.Clone()}
	switch a.Kind {
	case CmdRegisterService:
		if a.ServiceRequest.Registration == nil {
			return Command{}, ErrInvalidCommand
		}
		x := *a.ServiceRequest.Registration
		x.ProofSignature = append([]byte(nil), x.ProofSignature...)
		c.RegisterService = &x
	case CmdRecordServiceInstall:
		if a.ServiceRequest.Install == nil {
			return Command{}, ErrInvalidCommand
		}
		x := *a.ServiceRequest.Install
		x.Receipt = x.Receipt.Clone()
		c.RecordServiceInstall = &x
	case CmdRecordServiceStop:
		if a.ServiceRequest.Stop == nil {
			return Command{}, ErrInvalidCommand
		}
		x := *a.ServiceRequest.Stop
		x.Receipt = x.Receipt.Clone()
		c.RecordServiceStop = &x
	case CmdRecordPolicyObservation:
		if a.ServiceRequest.PolicyObservation == nil {
			return Command{}, ErrInvalidCommand
		}
		x := *a.ServiceRequest.PolicyObservation
		x.Observation = x.Observation.Clone()
		c.RecordPolicyObservation = &x
	default:
		return Command{}, ErrInvalidCommand
	}
	count := 0
	for _, present := range []bool{a.ServiceRequest.Registration != nil, a.ServiceRequest.Install != nil, a.ServiceRequest.Stop != nil, a.ServiceRequest.PolicyObservation != nil} {
		if present {
			count++
		}
	}
	if count != 1 {
		return Command{}, ErrInvalidCommand
	}
	if err := c.Validate(); err != nil {
		return Command{}, errors.Join(ErrInvalidCommand, err)
	}
	fp, err := AdminFingerprint(c)
	if err != nil || fp != a.Fingerprint {
		return Command{}, errors.Join(ErrInvalidCommand, err)
	}
	return c, nil
}

// validateServiceControlAudit 绑定原请求的字节、签名和成功后的确切对象；拒绝仍保留坏签名输入。
func validateServiceControlAudit(a AuditRecord) error {
	controlled := a.Kind == CmdRegisterService || a.Kind == CmdRecordServiceInstall || a.Kind == CmdRecordServiceStop || a.Kind == CmdRecordPolicyObservation
	if !controlled {
		if a.ServiceRequest != nil {
			return errors.New("非服务控制审计混入服务原请求")
		}
		return nil
	}
	if a.ServiceRequest == nil {
		return errors.New("服务控制审计缺少原请求")
	}
	cmd, err := a.ServiceControlCommand(a.ServiceRequest.ClusterUID, a.ServiceRequest.MetaGroupUID)
	if err != nil {
		return errors.New("服务控制原请求或fingerprint无效")
	}
	if a.Result.Code != CodeApplied {
		return nil
	}
	switch a.Kind {
	case CmdRegisterService:
		in := cmd.RegisterService
		if VerifyServiceRegistrationProof(cmd.ClusterUID, *in) != nil || in.Claim.MetaGroupUID != cmd.MetaGroupUID || in.Claim.Position.Compare(a.Position) >= 0 {
			return errors.New("成功登记审计原签名或claim域无效")
		}
		want := ServiceInstanceRecord{ClusterUID: cmd.ClusterUID, ID: in.Instance, PublicKey: in.PublicKey, RegisteredPosition: a.Position}
		if a.BeforeService != nil || a.AfterService == nil || !reflect.DeepEqual(*a.AfterService, want) {
			return errors.New("成功登记审计不是原请求的确切初始实例")
		}
	case CmdRecordServiceInstall:
		r := cmd.RecordServiceInstall.Receipt
		if VerifyServiceInstallReceipt(r) != nil || r.ClusterUID != cmd.ClusterUID || r.Claim.MetaGroupUID != cmd.MetaGroupUID || a.BeforeService == nil || a.AfterService == nil || r.ReadIndex > a.Position.Index || r.AppliedIndex > a.Position.Index || r.CommitIndex > a.Position.Index {
			return errors.New("成功安装审计原签名、scope或位置无效")
		}
		want := a.BeforeService.Clone()
		if r.Use == AuthorityManagement {
			want.ManagementInstall = ptrInstall(r)
		} else {
			want.DataInstall = ptrInstall(r)
		}
		if want.ID != r.Instance || want.PublicKey != r.PublicKey || want.ClusterUID != cmd.ClusterUID || !reflect.DeepEqual(want, *a.AfterService) {
			return errors.New("成功安装审计改变了原请求之外的实例事实")
		}
	case CmdRecordServiceStop:
		r := cmd.RecordServiceStop.Receipt
		if VerifyServiceStopReceipt(r) != nil || r.ClusterUID != cmd.ClusterUID || r.Claim.MetaGroupUID != cmd.MetaGroupUID || a.BeforeService == nil || a.AfterService == nil || r.ReadIndex > a.Position.Index {
			return errors.New("成功停服审计原签名、scope或位置无效")
		}
		want := a.BeforeService.Clone()
		want.Stop = ptrStop(r)
		if want.ID != r.Instance || want.PublicKey != r.PublicKey || want.ClusterUID != cmd.ClusterUID || !reflect.DeepEqual(want, *a.AfterService) {
			return errors.New("成功停服审计改变了原请求之外的实例事实")
		}
	case CmdRecordPolicyObservation:
		in := cmd.RecordPolicyObservation
		obs := in.Observation
		if VerifyPolicyObservation(obs) != nil || obs.ClusterUID != cmd.ClusterUID || obs.Claim.MetaGroupUID != cmd.MetaGroupUID || obs.MetaReadIndex > a.Position.Index || a.AfterPolicyRollout == nil || a.AfterPolicyRollout.ActionID != in.ActionID || a.Result.QueueUID != obs.QueueUID || a.Result.Revision != obs.DefinitionRevision {
			return errors.New("成功策略观察审计原签名、scope或rollout绑定无效")
		}
		matches := 0
		for _, target := range a.AfterPolicyRollout.Targets {
			if target.PartitionUID == obs.PartitionUID && target.OwnerGroupUID == obs.OwnerGroupUID && target.Observation != nil && reflect.DeepEqual(*target.Observation, obs) {
				matches++
			}
		}
		if matches != 1 {
			return errors.New("成功策略观察审计未保存原请求的确切观察")
		}
	}
	return nil
}

// ExecutionOrigin与业务指纹独立，保留实际执行服务，不改变同Action的业务意图。
type ExecutionClass uint8

const (
	ExecutionPublic         ExecutionClass = 1
	ExecutionCoordinator    ExecutionClass = 2
	ExecutionServiceControl ExecutionClass = 3
)

type ExecutionOrigin struct {
	Class           ExecutionClass
	Claim           *ServiceClaim
	SystemOperation string
}

func (o *ExecutionOrigin) Clone() *ExecutionOrigin {
	if o == nil {
		return nil
	}
	copy := *o
	if o.Claim != nil {
		claim := *o.Claim
		copy.Claim = &claim
	}
	return &copy
}

// ValidateExecutionOrigin用于分类正常拒绝；实际归约还会保留损坏视图错误。
func ValidateExecutionOrigin(view ReadView, command Command) ResultCode {
	code, _ := validateExecutionOrigin(view, command)
	return code
}
func validateExecutionOrigin(view ReadView, command Command) (ResultCode, error) {
	if nilReadView(view) {
		return CodeInvalidState, nil
	}
	o := command.ExecutionOrigin
	if o == nil {
		return CodeInvalidState, nil
	}
	if o.Class == ExecutionPublic {
		if !publicExecutionKind(command.Kind) || o.SystemOperation != "" || o.Claim == nil || o.Claim.Validate() != nil || o.Claim.ClusterUID != command.ClusterUID || o.Claim.MetaGroupUID != command.MetaGroupUID {
			return CodeInvalidState, nil
		}
		state := view.Meta()
		if !serviceClaimIsCurrent(view, state, *o.Claim) {
			return CodeStaleFence, nil
		}
		services, ok := view.(SecurityView)
		if !ok {
			return "", invalidView("公开来源缺登记读取面")
		}
		service, found := services.ServiceInstance(o.Claim.Instance)
		if !found || service.Stop != nil {
			return CodeStaleFence, nil
		}
		matches, err := registeredServiceClaimMatches(view, state, service, *o.Claim)
		if err != nil {
			return "", err
		}
		if !matches {
			return CodeStaleFence, nil
		}
		return CodeApplied, nil
	}
	if o.Claim != nil {
		return CodeInvalidState, nil
	}
	if o.Class == ExecutionCoordinator {
		switch command.Kind {
		case CmdGenesis, CmdRegisterNode, CmdUpdateNodeEndpoints, CmdActivateNode, CmdBeginQueueCreation, CmdRecordReplicaReady, CmdActivateQueueCreation, CmdEnableControlCatalog, CmdBootstrapSecurity:
			if o.SystemOperation == string(command.Kind) {
				return CodeApplied, nil
			}
		}
	}
	if o.Class == ExecutionServiceControl {
		switch command.Kind {
		case CmdBeginServiceTakeover, CmdRegisterService, CmdRecordServiceInstall, CmdRecordServiceStop, CmdRecordPolicyObservation, CmdGrantServiceData, CmdRecordServiceTarget:
			if o.SystemOperation == string(command.Kind) {
				return CodeApplied, nil
			}
		}
	}
	return CodeInvalidState, nil
}
func publicExecutionKind(kind CommandKind) bool {
	switch kind {
	case CmdCreateQueue, CmdUpdateQueuePolicy, CmdUpdateQueuePolicyRollout, CmdCreateCredential, CmdRevokeCredential, CmdReplaceCredentialRoles, CmdUpsertRole, CmdBeginReplicaReplacement, CmdEnrollDataNode:
		return true
	}
	return false
}
