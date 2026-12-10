package queue

import (
	"errors"
	"strings"
	"unicode/utf8"
)

// ServiceToken 是Meta权威域分配的服务身份，不包含调用者API Key。
type ServiceToken struct {
	ClusterUID, MetaGroupUID, NodeUID string
	Epoch                             uint64
	BootID                            [16]byte
	PublicKey                         [32]byte
}

type ServiceFenceInput struct {
	Token         ServiceToken
	ClaimActionID string
	ClaimPosition Position
}

// ClaimPosition来自Meta日志；InstalledPosition来自当前Data日志，二者不比较。
type ServiceFenceRecord struct {
	Token                            ServiceToken
	ClaimActionID                    string
	ClaimPosition, InstalledPosition Position
}

type ServiceFenceCode string

const (
	ServiceFenceApplied        ServiceFenceCode = "APPLIED"
	ServiceFenceAlreadyApplied ServiceFenceCode = "ALREADY_APPLIED"
	ServiceFenceStale          ServiceFenceCode = "STALE_FENCE"
	ServiceFenceConflict       ServiceFenceCode = "CONFLICT"
	ServiceFenceInvalidCommand ServiceFenceCode = "INVALID_COMMAND"
	ServiceFenceResourceLimit  ServiceFenceCode = "RESOURCE_LIMIT"
)

func serviceFenceTextValid(v string) bool {
	return len(v) >= 1 && len(v) <= 128 && utf8.ValidString(v) && strings.TrimSpace(v) == v
}

func (t ServiceToken) Validate() error {
	if !serviceFenceTextValid(t.ClusterUID) || !serviceFenceTextValid(t.MetaGroupUID) || !serviceFenceTextValid(t.NodeUID) || t.Epoch == 0 || t.BootID == ([16]byte{}) || t.PublicKey == ([32]byte{}) {
		return errors.New("服务token身份、代次或密钥无效")
	}
	return nil
}

func (in ServiceFenceInput) Validate() error {
	if err := in.Token.Validate(); err != nil {
		return err
	}
	if !serviceFenceTextValid(in.ClaimActionID) || in.ClaimPosition.Index == 0 || in.ClaimPosition.Ordinal != 0 {
		return errors.New("服务围栏claim来源无效")
	}
	return nil
}

func (r ServiceFenceRecord) Validate() error {
	if err := (ServiceFenceInput{Token: r.Token, ClaimActionID: r.ClaimActionID, ClaimPosition: r.ClaimPosition}).Validate(); err != nil {
		return err
	}
	if r.InstalledPosition.Index == 0 || r.InstalledPosition.Ordinal != 0 {
		return errors.New("服务围栏Data安装位置无效")
	}
	return nil
}

// ReduceServiceFence 不读取壁钟或外部状态，拒绝输入不改变当前head。
func ReduceServiceFence(current *ServiceFenceRecord, input ServiceFenceInput, installed Position) (ServiceFenceRecord, ServiceFenceCode, error) {
	var previous ServiceFenceRecord
	if current != nil {
		previous = *current
		if err := current.Validate(); err != nil {
			return previous, "", err
		}
	}
	if installed.Index == 0 || installed.Ordinal != 0 || current != nil && installed.Index <= current.InstalledPosition.Index {
		return previous, "", errors.New("服务围栏应用位置无效或未前进")
	}
	if input.Validate() != nil {
		return previous, ServiceFenceInvalidCommand, nil
	}
	if current != nil {
		old, next := current.Token, input.Token
		if old.ClusterUID != next.ClusterUID || old.MetaGroupUID != next.MetaGroupUID || old.NodeUID != next.NodeUID {
			return previous, ServiceFenceConflict, nil
		}
		if next.Epoch < old.Epoch {
			return previous, ServiceFenceStale, nil
		}
		if next.Epoch == old.Epoch {
			if old == next && current.ClaimActionID == input.ClaimActionID && current.ClaimPosition == input.ClaimPosition {
				return previous, ServiceFenceAlreadyApplied, nil
			}
			return previous, ServiceFenceConflict, nil
		}
		if input.ClaimPosition.Index <= current.ClaimPosition.Index {
			return previous, ServiceFenceConflict, nil
		}
	}
	return ServiceFenceRecord{Token: input.Token, ClaimActionID: input.ClaimActionID, ClaimPosition: input.ClaimPosition, InstalledPosition: installed}, ServiceFenceApplied, nil
}

// ServiceTokenMatches 只比较有效的当前身份，不允许未来token自行安装。
func ServiceTokenMatches(current *ServiceFenceRecord, token ServiceToken) bool {
	return current != nil && current.Validate() == nil && token.Validate() == nil && current.Token == token
}
