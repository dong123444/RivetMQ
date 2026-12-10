package meta

import (
	"errors"
	"sort"
)

const maxPendingEnforcements = 64

// advanceEnforcements 将已验证的 boot 回执并入所有命中的旧覆盖集。
func advanceEnforcements(view SecurityView, instance ServiceInstanceID, install *ServiceInstallReceipt, stop *ServiceStopReceipt) ([]EnforcementRecord, error) {
	return advanceEnforcementReceipts(view, instance, install, stop, nil)
}

func advanceRetirementEnforcements(view ReadView, instance ServiceInstanceID, completed ServiceRetirementCompletion) ([]EnforcementRecord, error) {
	if _, ok := view.(EnforcementView); !ok {
		return nil, errors.New("服务退休确认需要完整 EnforcementView")
	}
	return advanceEnforcementReceipts(view, instance, nil, nil, &completed)
}

func advanceEnforcementReceipts(view ReadView, instance ServiceInstanceID, install *ServiceInstallReceipt, stop *ServiceStopReceipt, fenced *ServiceRetirementCompletion) ([]EnforcementRecord, error) {
	eview, ok := view.(EnforcementView)
	if !ok {
		return nil, errors.New("安全确认要求完整 EnforcementView")
	}
	records, err := eview.PendingEnforcements()
	if err != nil {
		return nil, err
	}
	if len(records) > maxPendingEnforcements {
		return nil, errors.New("pending enforcement 超出数量上限")
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ActionID < records[j].ActionID })
	for i := range records {
		if records[i].Status() != WorkflowPending {
			return nil, errors.New("PendingEnforcements 包含已完成记录")
		}
		if i > 0 && records[i-1].ActionID == records[i].ActionID {
			return nil, errors.New("PendingEnforcements 包含重复 ActionID")
		}
	}
	updated := make([]EnforcementRecord, 0)
	for i := range records {
		r := records[i].Clone()
		if err := r.Validate(); err != nil {
			return nil, err
		}
		changed := false
		for j := range r.Targets {
			t := &r.Targets[j]
			if t.Instance != instance || t.Fenced != nil {
				continue
			}
			if fenced != nil {
				if !t.InstallationComplete() && r.CommitPosition.Compare(fenced.Position) < 0 {
					t.Fenced = fenced
					changed = true
				}
				continue
			}
			if stop != nil {
				if t.Stopped == nil {
					t.Stopped = ptrStop(*stop)
					t.InstalledByUse = nil
					if err := t.Validate(); err != nil {
						return nil, err
					}
					changed = true
				}
				continue
			}
			if install == nil || t.Stopped != nil || !t.Requires(install.Use) {
				continue
			}
			if err := VerifyServiceInstallReceipt(*install); err != nil {
				return nil, err
			}
			if install.SecurityEpoch < r.SecurityEpoch || install.ReadIndex < r.CommitPosition.Index {
				continue
			}
			if install.SecurityEpoch == r.SecurityEpoch && install.SecurityDigest != r.SecurityDigest {
				return nil, errors.New("同 epoch 安装 digest 与 enforcement 目标冲突")
			}
			current := t.Installation(install.Use)
			if current != nil && (current.SecurityEpoch > install.SecurityEpoch || current.SecurityEpoch == install.SecurityEpoch && current.ReadIndex >= install.ReadIndex) {
				continue
			}
			security := view.(SecurityView)
			epoch, ok := security.Epoch(install.SecurityEpoch)
			if !ok || epoch.Digest != install.SecurityDigest || epoch.Position.Index > install.ReadIndex {
				return nil, errors.New("较新安装确认的 epoch history 不完整")
			}
			replacement := install.Clone()
			updatedSlot := false
			for k := range t.InstalledByUse {
				if t.InstalledByUse[k].Use == install.Use {
					t.InstalledByUse[k] = replacement
					updatedSlot = true
					break
				}
			}
			if !updatedSlot {
				t.InstalledByUse = append(t.InstalledByUse, replacement)
				sort.Slice(t.InstalledByUse, func(a, b int) bool { return t.InstalledByUse[a].Use < t.InstalledByUse[b].Use })
			}
			if err := t.Validate(); err != nil {
				return nil, err
			}
			changed = true
		}
		if changed {
			if r.Revision == ^uint64(0) {
				return nil, errors.New("enforcement revision 溢出")
			}
			r.Revision++
			if err := r.Validate(); err != nil {
				return nil, err
			}
			updated = append(updated, r)
		}
	}
	if len(updated) > maxPendingEnforcements {
		return nil, errors.New("待推进 enforcement 数量超出上限")
	}
	return updated, nil
}
