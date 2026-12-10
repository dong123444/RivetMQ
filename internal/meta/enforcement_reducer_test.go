package meta

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestPendingEnforcementEnumerationErrorIsNotIgnored(t *testing.T) {
	r := EnforcementRecord{ActionID: "action-a", Revision: 1, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, CommitPosition: queue.Position{Index: 2}, Targets: []EnforcementTarget{{Instance: ServiceInstanceID{NodeUID: "node-a", ServiceEpoch: 1, BootID: [16]byte{1}}, RequiredUse: uint8(AuthorityManagement), GrantSetDigest: [32]byte{1}}}}
	if err := validatePendingEnforcements([]EnforcementRecord{r, r}); err == nil {
		t.Fatal("重复 pending ActionID 必须拒绝")
	}
}

func TestAdvanceEnforcementUpdatesIndependentUseSlots(t *testing.T) {
	management, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	for _, first := range []ServiceInstallReceipt{management, data} {
		view := newSecurityReplayView(t)
		view.epochs[5] = EpochRecord{Epoch: 5, Digest: [32]byte{8}, Position: queue.Position{Index: 18}}
		target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}}
		record := enforcementRecordForTest(target)
		view.enforcements[record.ActionID] = record
		updated, err := advanceEnforcements(view, instance, &first, nil)
		if err != nil || len(updated) != 1 {
			t.Fatalf("首次用途安装未推进对应slot: use=%d updated=%+v err=%v", first.Use, updated, err)
		}
		firstRows := updated[0].Targets[0].InstalledByUse
		if len(firstRows) != 1 || firstRows[0].Use != first.Use || updated[0].Status() != WorkflowPending {
			t.Fatalf("单用途安装覆盖了其他用途或完成状态错误: use=%d slots=%v status=%s", first.Use, firstRows, updated[0].Status())
		}
		view.enforcements[record.ActionID] = updated[0]
		second := data
		if first.Use == AuthorityData {
			second = management
		}
		updated, err = advanceEnforcements(view, instance, &second, nil)
		if err != nil || len(updated) != 1 || updated[0].Status() != WorkflowEnforced {
			t.Fatalf("第二用途安装未独立完成enforcement: first=%d second=%d updated=%+v err=%v", first.Use, second.Use, updated, err)
		}
		if updated[0].Targets[0].RequiredUse != uint8(AuthorityManagement|AuthorityData) || updated[0].Targets[0].GrantSetDigest != [32]byte{9} {
			t.Fatalf("安装推进改写了冻结授权目标: target=%+v", updated[0].Targets[0])
		}
		rows := updated[0].Targets[0].InstalledByUse
		if len(rows) != 2 || rows[0].Use != AuthorityManagement || rows[1].Use != AuthorityData {
			t.Fatalf("安装回执必须按Use排序且保留两种用途: %v", rows)
		}
	}
}

func TestAdvanceEnforcementDoesNotRegressSatisfiedUse(t *testing.T) {
	management, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	newerManagement := signInstallForEnforcementTest(t, AuthorityManagement, management.Claim, enforcementTestPrivateKey(), 6, [32]byte{6}, 26)
	view := newSecurityReplayView(t)
	view.epochs[5] = EpochRecord{Epoch: 5, Digest: [32]byte{8}, Position: queue.Position{Index: 18}}
	view.epochs[6] = EpochRecord{Epoch: 6, Digest: [32]byte{6}, Position: queue.Position{Index: 24}}
	target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{newerManagement}}
	record := enforcementRecordForTest(target)
	view.enforcements[record.ActionID] = record
	updated, err := advanceEnforcements(view, instance, &management, nil)
	if err != nil || len(updated) != 0 {
		t.Fatalf("较旧管理安装回退了已有高水位槽: updated=%+v err=%v", updated, err)
	}
	updated, err = advanceEnforcements(view, instance, &data, nil)
	if err != nil || len(updated) != 1 {
		t.Fatalf("无关DATA槽未能独立更新: updated=%+v err=%v", updated, err)
	}
	if got := updated[0].Targets[0].Installation(AuthorityManagement); got == nil || got.SecurityEpoch != newerManagement.SecurityEpoch || got.ReadIndex != newerManagement.ReadIndex {
		t.Fatalf("更新DATA槽时降低了管理安装高水位: got=%+v", got)
	}
}

func TestAdvanceEnforcementStopClearsUseInstallations(t *testing.T) {
	management, _, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	view := newSecurityReplayView(t)
	view.epochs[5] = EpochRecord{Epoch: 5, Digest: [32]byte{8}, Position: queue.Position{Index: 18}}
	target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement | AuthorityData), GrantSetDigest: [32]byte{9}, InstalledByUse: []ServiceInstallReceipt{management}}
	record := enforcementRecordForTest(target)
	view.enforcements[record.ActionID] = record
	stop := signedStopForEnforcementTest(t, management.Claim, enforcementTestPrivateKey(), 22)
	updated, err := advanceEnforcements(view, instance, nil, &stop)
	if err != nil || len(updated) != 1 || updated[0].Status() != WorkflowEnforced {
		t.Fatalf("Stop未完成整个多用途实例: updated=%+v err=%v", updated, err)
	}
	if len(updated[0].Targets[0].InstalledByUse) != 0 || updated[0].Targets[0].Stopped == nil {
		t.Fatalf("Stop后仍残留逐用途安装回执: target=%+v", updated[0].Targets[0])
	}
}

func TestAdvanceEnforcementIgnoresUnrequiredUse(t *testing.T) {
	_, data, instance := signedInstallPairForTest(t, 5, [32]byte{8}, 20)
	view := newSecurityReplayView(t)
	view.epochs[5] = EpochRecord{Epoch: 5, Digest: [32]byte{8}, Position: queue.Position{Index: 18}}
	target := EnforcementTarget{Instance: instance, RequiredUse: uint8(AuthorityManagement), GrantSetDigest: [32]byte{9}}
	record := enforcementRecordForTest(target)
	view.enforcements[record.ActionID] = record
	updated, err := advanceEnforcements(view, instance, &data, nil)
	if err != nil || len(updated) != 0 {
		t.Fatalf("不在RequiredUse中的DATA安装不得推进MGMT-only目标: updated=%+v err=%v", updated, err)
	}
}
