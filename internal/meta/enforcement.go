package meta

import (
	"errors"
	"sort"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type EnforcementTarget struct {
	Instance       ServiceInstanceID
	RequiredUse    uint8
	GrantSetDigest [32]byte
	InstalledByUse []ServiceInstallReceipt
	Stopped        *ServiceStopReceipt
	Fenced         *ServiceRetirementCompletion `json:",omitempty"`
}

// ServiceRetirementCompletion 指向原冻结闭包及最后一个权威提交位置。
type ServiceRetirementCompletion struct {
	Digest   [32]byte
	Position queue.Position
}

// EnforcementView 供确认 reducer 原子推进完整、有限的未完成覆盖集。
type EnforcementView interface {
	PendingEnforcements() ([]EnforcementRecord, error)
}

func (t EnforcementTarget) Clone() EnforcementTarget {
	t.InstalledByUse = append([]ServiceInstallReceipt(nil), t.InstalledByUse...)
	for i := range t.InstalledByUse {
		t.InstalledByUse[i] = t.InstalledByUse[i].Clone()
	}
	if t.Stopped != nil {
		v := t.Stopped.Clone()
		t.Stopped = &v
	}
	if t.Fenced != nil {
		v := *t.Fenced
		t.Fenced = &v
	}
	return t
}

// Installation 返回指定用途的回执副本，调用方不能修改目标内部状态。
func (t EnforcementTarget) Installation(use AuthorityUse) *ServiceInstallReceipt {
	i := sort.Search(len(t.InstalledByUse), func(i int) bool { return t.InstalledByUse[i].Use >= use })
	if i == len(t.InstalledByUse) || t.InstalledByUse[i].Use != use {
		return nil
	}
	receipt := t.InstalledByUse[i].Clone()
	return &receipt
}

func (t EnforcementTarget) InstallationComplete() bool {
	if t.RequiredUse != uint8(AuthorityManagement) && t.RequiredUse != uint8(AuthorityManagement|AuthorityData) {
		return false
	}
	if t.Stopped != nil || t.Fenced != nil {
		return true
	}
	for _, use := range []AuthorityUse{AuthorityManagement, AuthorityData} {
		if t.Requires(use) && t.Installation(use) == nil {
			return false
		}
	}
	return true
}

func (t EnforcementTarget) Requires(use AuthorityUse) bool {
	if use != AuthorityManagement && use != AuthorityData {
		return false
	}
	return t.RequiredUse&uint8(use) != 0
}

func (t EnforcementTarget) Validate() error {
	if err := t.Instance.Validate(); err != nil {
		return err
	}
	if t.RequiredUse != uint8(AuthorityManagement) && t.RequiredUse != uint8(AuthorityManagement|AuthorityData) {
		return errors.New("enforcement target RequiredUse 无效")
	}
	if t.GrantSetDigest == ([32]byte{}) {
		return errors.New("enforcement target GrantSetDigest 不能为空")
	}
	if len(t.InstalledByUse) > 2 {
		return errors.New("enforcement target 安装用途数量超限")
	}
	if t.Stopped != nil && len(t.InstalledByUse) != 0 {
		return errors.New("enforcement target 不能同时携带安装和停服回执")
	}
	if t.Fenced != nil && (t.Stopped != nil || t.Fenced.Digest == ([32]byte{}) || t.Fenced.Position.Index == 0 || t.Fenced.Position.Ordinal != 0) {
		return errors.New("enforcement target 退休完成引用无效")
	}
	var first *ServiceInstallReceipt
	for i := range t.InstalledByUse {
		receipt := &t.InstalledByUse[i]
		if i > 0 && t.InstalledByUse[i-1].Use >= receipt.Use {
			return errors.New("enforcement target 安装回执必须按Use严格递增")
		}
		if !t.Requires(receipt.Use) {
			return errors.New("enforcement target 包含未要求用途的安装回执")
		}
		if err := VerifyServiceInstallReceipt(*receipt); err != nil {
			return err
		}
		if receipt.Instance != t.Instance || receipt.Claim.Instance != t.Instance || receipt.Claim.PublicKey != receipt.PublicKey || receipt.Claim.ClusterUID != receipt.ClusterUID {
			return errors.New("安装回执目标实例或Claim不匹配")
		}
		if first == nil {
			first = receipt
		} else if receipt.Claim != first.Claim || receipt.Instance != first.Instance || receipt.PublicKey != first.PublicKey || receipt.ClusterUID != first.ClusterUID {
			return errors.New("跨用途安装回执的Claim或身份不一致")
		}
	}
	if t.Stopped != nil {
		if err := VerifyServiceStopReceipt(*t.Stopped); err != nil {
			return err
		}
		if t.Stopped.Instance != t.Instance || t.Stopped.Claim.Instance != t.Instance || t.Stopped.Claim.PublicKey != t.Stopped.PublicKey || t.Stopped.Claim.ClusterUID != t.Stopped.ClusterUID {
			return errors.New("停服回执目标实例或Claim不匹配")
		}
		if first != nil && (t.Stopped.Claim != first.Claim || t.Stopped.PublicKey != first.PublicKey || t.Stopped.ClusterUID != first.ClusterUID) {
			return errors.New("停服回执与安装回执的Claim或身份不一致")
		}
	}
	return nil
}

type EnforcementRecord struct {
	ActionID       ActionID
	Revision       uint64
	SecurityEpoch  uint64
	SecurityDigest [32]byte
	CommitPosition queue.Position
	Targets        []EnforcementTarget
}

func (r EnforcementRecord) Clone() EnforcementRecord {
	r.Targets = append([]EnforcementTarget(nil), r.Targets...)
	for i := range r.Targets {
		r.Targets[i] = r.Targets[i].Clone()
	}
	return r
}
func (r EnforcementRecord) Validate() error {
	if err := validateMetaText(string(r.ActionID), 1, 128); err != nil {
		return err
	}
	if r.Revision == 0 || r.SecurityEpoch == 0 || r.SecurityDigest == ([32]byte{}) || r.CommitPosition.Index == 0 || r.CommitPosition.Ordinal != 0 || len(r.Targets) > maxWorkflowTargets {
		return errors.New("EnforcementRecord 字段或 target 数量无效")
	}
	for i, t := range r.Targets {
		if err := t.Validate(); err != nil {
			return err
		}
		if i > 0 && !serviceInstanceLess(r.Targets[i-1].Instance, t.Instance) {
			return errors.New("enforcement targets 必须严格排序且去重")
		}
		for _, use := range []AuthorityUse{AuthorityManagement, AuthorityData} {
			installed := t.Installation(use)
			if installed == nil {
				continue
			}
			if installed.SecurityEpoch < r.SecurityEpoch || installed.ReadIndex < r.CommitPosition.Index {
				return errors.New("安装确认早于 enforcement target epoch 或 commit position")
			}
			if installed.SecurityEpoch == r.SecurityEpoch && installed.SecurityDigest != r.SecurityDigest {
				return errors.New("同 target epoch 的安装 digest 不匹配")
			}
		}
	}
	return nil
}
func serviceInstanceLess(a, b ServiceInstanceID) bool {
	if a.NodeUID != b.NodeUID {
		return a.NodeUID < b.NodeUID
	}
	if a.ServiceEpoch != b.ServiceEpoch {
		return a.ServiceEpoch < b.ServiceEpoch
	}
	for i := range a.BootID {
		if a.BootID[i] != b.BootID[i] {
			return a.BootID[i] < b.BootID[i]
		}
	}
	return false
}
func canonicalInstances(in []ServiceInstanceID) ([]ServiceInstanceID, error) {
	out := append([]ServiceInstanceID(nil), in...)
	sort.Slice(out, func(i, j int) bool { return serviceInstanceLess(out[i], out[j]) })
	for i, id := range out {
		if err := id.Validate(); err != nil {
			return nil, err
		}
		if i > 0 && out[i-1] == id {
			return nil, errors.New("重复 service instance")
		}
	}
	return out, nil
}

type WorkflowStatus string

const (
	WorkflowCommitted WorkflowStatus = "COMMITTED"
	WorkflowEnforced  WorkflowStatus = "ENFORCED"
	WorkflowPending   WorkflowStatus = "PENDING"
	WorkflowConverged WorkflowStatus = "CONVERGED"
)

type EnforcementResult struct {
	Status  WorkflowStatus
	Record  EnforcementRecord
	Missing []ServiceInstanceID
}

func (r EnforcementRecord) Status() WorkflowStatus {
	for _, t := range r.Targets {
		if !t.InstallationComplete() {
			return WorkflowPending
		}
	}
	return WorkflowEnforced
}
func (r EnforcementRecord) MissingInstances() []ServiceInstanceID {
	out := make([]ServiceInstanceID, 0)
	for _, t := range r.Targets {
		if !t.InstallationComplete() {
			out = append(out, t.Instance)
		}
	}
	return out
}
