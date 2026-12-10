package queue

import "errors"

// ServiceTarget将数据能力绑定到确定的组、生命周期和placement，不包含调用者凭据。
type ServiceTarget struct {
	ClusterUID, MetaGroupUID       string
	QueueUID                       QueueUID
	PartitionUID                   PartitionUID
	OwnerGroupUID                  OwnerGroupUID
	LifecycleEpoch, PlacementEpoch uint64
	PlacementDigest                [32]byte
}

func (t ServiceTarget) Validate() error {
	for _, value := range []string{t.ClusterUID, t.MetaGroupUID, string(t.QueueUID), string(t.PartitionUID), string(t.OwnerGroupUID)} {
		if !serviceFenceTextValid(value) {
			return errors.New("服务目标scope无效")
		}
	}
	if t.LifecycleEpoch == 0 || t.PlacementEpoch == 0 || t.PlacementDigest == ([32]byte{}) {
		return errors.New("服务目标代次或placement摘要无效")
	}
	return nil
}

type ServiceCapabilityInput struct {
	Fence         ServiceFenceInput
	GrantActionID string
	GrantPosition Position
	Target        ServiceTarget
}

func (in ServiceCapabilityInput) Validate() error {
	if err := in.Fence.Validate(); err != nil {
		return err
	}
	if err := in.Target.Validate(); err != nil {
		return err
	}
	if !serviceFenceTextValid(in.GrantActionID) || in.GrantPosition.Ordinal != 0 || in.GrantPosition.Index <= in.Fence.ClaimPosition.Index {
		return errors.New("服务授权来源无效或未晚于claim")
	}
	if in.Target.ClusterUID != in.Fence.Token.ClusterUID || in.Target.MetaGroupUID != in.Fence.Token.MetaGroupUID {
		return errors.New("服务授权权威域不匹配")
	}
	return nil
}

type ServiceCapabilityRecord struct {
	Input             ServiceCapabilityInput
	InstalledPosition Position
}

func (r ServiceCapabilityRecord) Validate() error {
	if err := r.Input.Validate(); err != nil {
		return err
	}
	if r.InstalledPosition.Index == 0 || r.InstalledPosition.Ordinal != 0 {
		return errors.New("服务授权Data安装位置无效")
	}
	return nil
}

type ServiceExecution struct {
	Token         ServiceToken
	ClaimActionID string
	ClaimPosition Position
	GrantActionID string
	GrantPosition Position
	Target        ServiceTarget
}

func (e ServiceExecution) Validate() error {
	return (ServiceCapabilityInput{Fence: ServiceFenceInput{Token: e.Token, ClaimActionID: e.ClaimActionID, ClaimPosition: e.ClaimPosition}, GrantActionID: e.GrantActionID, GrantPosition: e.GrantPosition, Target: e.Target}).Validate()
}

type DataExecutionSource struct {
	Service         *ServiceExecution
	SystemOperation CommandKind
}

// Validate只检查固定来源形状；实际接纳和apply仍需核对持久marker与能力head。
func (s DataExecutionSource) Validate(kind CommandKind) error {
	if s.Service != nil {
		if s.SystemOperation != "" {
			return errors.New("数据执行来源混合")
		}
		if err := s.Service.Validate(); err != nil {
			return err
		}
		switch kind {
		case CmdPublish, CmdPublishBatch, CmdClaim, CmdACK, CmdACKBatch, CmdRenew, CmdRenewBatch, CmdRetryableNACK, CmdPermanentNACK, CmdNACKBatch, CmdRedrive, CmdForceRedrive, CmdDiscard:
			return nil
		default:
			return errors.New("内部动作不能使用业务来源")
		}
	}
	if s.SystemOperation != kind {
		return errors.New("内部来源与命令不匹配")
	}
	switch kind {
	case CmdExpire, CmdRetryReady, CmdQueueFence, CmdMarkRedriveEligible, CmdPruneTerminalReceipts, CmdPruneAuditRecords, CmdPruneAdminActions:
		return nil
	default:
		return errors.New("业务命令缺少服务授权来源")
	}
}

func sameServiceTargetScope(a, b ServiceTarget) bool {
	return a.ClusterUID == b.ClusterUID && a.MetaGroupUID == b.MetaGroupUID && a.QueueUID == b.QueueUID && a.PartitionUID == b.PartitionUID && a.OwnerGroupUID == b.OwnerGroupUID
}

// ReduceServiceCapability只比较各自Raft域内的位置，不读取壁钟或访问Meta。
func ReduceServiceCapability(old *ServiceCapabilityRecord, in ServiceCapabilityInput, at Position) (ServiceCapabilityRecord, ServiceFenceCode, error) {
	var before ServiceCapabilityRecord
	if old != nil {
		before = *old
		if err := old.Validate(); err != nil {
			return before, "", err
		}
	}
	if at.Index == 0 || at.Ordinal != 0 || old != nil && at.Index <= old.InstalledPosition.Index {
		return before, "", errors.New("服务授权Data位置未前进")
	}
	if err := in.Validate(); err != nil {
		return before, ServiceFenceInvalidCommand, nil
	}
	if old != nil {
		prev := old.Input
		if !sameServiceTargetScope(prev.Target, in.Target) || prev.Fence.Token.NodeUID != in.Fence.Token.NodeUID {
			return before, ServiceFenceConflict, nil
		}
		if in.Fence.Token.Epoch < prev.Fence.Token.Epoch {
			return before, ServiceFenceStale, nil
		}
		if in.Fence.Token.Epoch == prev.Fence.Token.Epoch {
			if in.Fence != prev.Fence {
				return before, ServiceFenceConflict, nil
			}
			if in.GrantPosition.Index < prev.GrantPosition.Index {
				return before, ServiceFenceStale, nil
			}
			if in.GrantPosition == prev.GrantPosition {
				if in == prev {
					return before, ServiceFenceAlreadyApplied, nil
				}
				return before, ServiceFenceConflict, nil
			}
		} else if in.Fence.ClaimPosition.Index <= prev.Fence.ClaimPosition.Index || in.GrantPosition.Index <= prev.GrantPosition.Index {
			return before, ServiceFenceConflict, nil
		}
		if in.Target.LifecycleEpoch < prev.Target.LifecycleEpoch || in.Target.PlacementEpoch < prev.Target.PlacementEpoch {
			return before, ServiceFenceStale, nil
		}
	}
	return ServiceCapabilityRecord{Input: in, InstalledPosition: at}, ServiceFenceApplied, nil
}

// ValidateServiceExecution要求身份高水位与当前授权完整相等，未来token不能自行抬升head。
func ValidateServiceExecution(fence *ServiceFenceRecord, capability *ServiceCapabilityRecord, in ServiceExecution) bool {
	if !ServiceTokenMatches(fence, in.Token) || capability == nil || capability.Validate() != nil || in.Validate() != nil {
		return false
	}
	if fence.ClaimActionID != in.ClaimActionID || fence.ClaimPosition != in.ClaimPosition {
		return false
	}
	if capability.InstalledPosition.Index < fence.InstalledPosition.Index {
		return false
	}
	want := ServiceCapabilityInput{Fence: ServiceFenceInput{Token: in.Token, ClaimActionID: in.ClaimActionID, ClaimPosition: in.ClaimPosition}, GrantActionID: in.GrantActionID, GrantPosition: in.GrantPosition, Target: in.Target}
	return capability.Input == want
}
