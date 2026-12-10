package metastore

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func historyRecord(id meta.ServiceInstanceID, index uint64) meta.ServiceInstanceRecord {
	return meta.ServiceInstanceRecord{ClusterUID: "cluster", ID: id, PublicKey: [32]byte{1}, RegisteredPosition: queue.Position{Index: index}}
}

func historyStore(t *testing.T, ids []meta.ServiceInstanceID) *StateStore {
	t.Helper()
	store, index, _ := serviceSessionStoreFixture(t)
	err := store.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketServices)
		for _, id := range ids {
			if err := putStateValue(b, serviceKey(id), historyRecord(id, index)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestReadServiceHistoryOrdersLogicalIdentityAndUsesExclusiveCursor(t *testing.T) {
	ids := []meta.ServiceInstanceID{
		{NodeUID: "aa", ServiceEpoch: 1, BootID: [16]byte{1}},
		{NodeUID: "b", ServiceEpoch: ^uint64(0), BootID: [16]byte{1}},
		{NodeUID: "a", ServiceEpoch: 2, BootID: [16]byte{2}},
		{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{2}},
		{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}},
		{NodeUID: "長い-node", ServiceEpoch: 1, BootID: [16]byte{1}},
		{NodeUID: "é", ServiceEpoch: 1, BootID: [16]byte{1}},
	}
	store := historyStore(t, ids)
	defer store.Close()
	want := []meta.ServiceInstanceID{ids[4], ids[3], ids[2], ids[0], ids[1], ids[6], ids[5]}
	var cursor *ServiceHistoryCursor
	for i, id := range want {
		page, err := store.ReadServiceHistory(context.Background(), cursor, 1)
		if err != nil || len(page.Records) != 1 || page.Records[0].ID != id {
			t.Fatalf("第%d条逻辑顺序错误: %+v %v", i, page, err)
		}
		if i < len(want)-1 {
			if page.Next == nil || page.Next.NodeUID != id.NodeUID || page.Next.Epoch != id.ServiceEpoch || page.Next.BootID != id.BootID {
				t.Fatalf("续游标不等于最后返回身份: %+v", page.Next)
			}
		} else if page.Next != nil {
			t.Fatalf("末页不应有游标: %+v", page.Next)
		}
		cursor = page.Next
	}
	// 游标不必对应现存行；它仍按完整逻辑身份作严格排他定位。
	missing := &ServiceHistoryCursor{NodeUID: "a", Epoch: 1, BootID: [16]byte{1, 1}}
	page, err := store.ReadServiceHistory(context.Background(), missing, 2)
	if err != nil || len(page.Records) != 2 || page.Records[0].ID != ids[3] || page.Records[1].ID != ids[2] {
		t.Fatalf("稀疏游标定位错误: %+v %v", page, err)
	}
}

func TestReadServiceHistoryLimitsAndRejectsIncompleteCursor(t *testing.T) {
	store := historyStore(t, []meta.ServiceInstanceID{{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}})
	defer store.Close()
	for _, limit := range []uint32{0, 257} {
		_, err := store.ReadServiceHistory(context.Background(), nil, limit)
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultApply {
			t.Fatalf("limit %d 未按参数错误拒绝: %v", limit, err)
		}
	}
	for _, cursor := range []*ServiceHistoryCursor{{NodeUID: "a", Epoch: 1}, {NodeUID: "a", BootID: [16]byte{1}}, {Epoch: 1, BootID: [16]byte{1}}, {NodeUID: "a", Epoch: 1, BootID: [16]byte{}}} {
		_, err := store.ReadServiceHistory(context.Background(), cursor, 1)
		var fault *Fault
		if !errors.As(err, &fault) || fault.Code != FaultApply {
			t.Fatalf("无效游标未按参数错误拒绝 %+v: %v", cursor, err)
		}
	}
}

func TestReadServiceHistoryHasNoLegacy4096RecordLimit(t *testing.T) {
	ids := make([]meta.ServiceInstanceID, 4097)
	for i := range ids {
		ids[i] = meta.ServiceInstanceID{NodeUID: meta.NodeUID(fmt.Sprintf("node-%04d", i)), ServiceEpoch: 1, BootID: [16]byte{1}}
	}
	store := historyStore(t, ids)
	defer store.Close()
	var cursor *ServiceHistoryCursor
	seen := 0
	for {
		page, err := store.ReadServiceHistory(context.Background(), cursor, 256)
		if err != nil {
			t.Fatalf("第%d条后分页失败: %v", seen, err)
		}
		seen += len(page.Records)
		if page.Next == nil {
			break
		}
		cursor = page.Next
	}
	if seen != len(ids) {
		t.Fatalf("历史跨页不完整: got %d want %d", seen, len(ids))
	}
}

func TestReadServiceHistoryRejectsMalformedInventoryAndOversizeValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		key, value []byte
	}{{"坏键", []byte{1, 0, 0}, []byte(`{}`)}, {"嵌套桶", serviceKey(meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}), nil}, {"损坏内容", serviceKey(meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}), []byte("{")}, {"超大值", serviceKey(meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}), make([]byte, (1<<20)+1)}} {
		t.Run(tc.name, func(t *testing.T) {
			store, _, _ := serviceSessionStoreFixture(t)
			defer store.Close()
			err := store.db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(bucketServices)
				if tc.value == nil {
					_, e := b.CreateBucket(tc.key)
					return e
				}
				return b.Put(tc.key, tc.value)
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = store.ReadServiceHistory(context.Background(), nil, 1)
			var fault *Fault
			if !errors.As(err, &fault) || (fault.Code != FaultCorrupt && fault.Code != FaultResource) {
				t.Fatalf("库存异常未分层报告: %v", err)
			}
		})
	}
}

func TestReadServiceHistoryRejectsWrongScopeAndFutureRegistration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record meta.ServiceInstanceRecord
	}{{"错scope", meta.ServiceInstanceRecord{ClusterUID: "elsewhere", ID: meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: [32]byte{1}, RegisteredPosition: queue.Position{Index: 1}}}, {"未来位置", historyRecord(meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}, ^uint64(0))}} {
		t.Run(tc.name, func(t *testing.T) {
			store, _, _ := serviceSessionStoreFixture(t)
			defer store.Close()
			if e := store.db.Update(func(tx *bolt.Tx) error {
				return putStateValue(tx.Bucket(bucketServices), serviceKey(tc.record.ID), tc.record)
			}); e != nil {
				t.Fatal(e)
			}
			_, e := store.ReadServiceHistory(context.Background(), nil, 1)
			var fault *Fault
			if !errors.As(e, &fault) || fault.Code != FaultCorrupt {
				t.Fatalf("scope或applied不一致未分类为CORRUPT: %v", e)
			}
		})
	}
}

func TestReadServiceHistoryContextClosedStoreAndDetachedValues(t *testing.T) {
	id := meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}
	store := historyStore(t, []meta.ServiceInstanceID{id})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.ReadServiceHistory(canceled, nil, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消错误未保留: %v", err)
	}
	page, err := store.ReadServiceHistory(context.Background(), nil, 1)
	if err != nil || len(page.Records) != 1 {
		t.Fatalf("分页读取失败: %+v %v", page, err)
	}
	page.Records[0].PublicKey[0] = 9
	page.Records[0].ManagementInstall = &meta.ServiceInstallReceipt{Signature: []byte{9}}
	page.Records[0].ID.NodeUID = "mutated"
	page.Next = nil
	check, err := store.ReadServiceHistory(context.Background(), nil, 1)
	if err != nil || check.Records[0].PublicKey[0] != 1 || check.Records[0].ManagementInstall != nil || check.Records[0].ID != id {
		t.Fatalf("返回值别名存储: %+v %v", check, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = store.ReadServiceHistory(context.Background(), nil, 1)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultStopped {
		t.Fatalf("关闭store未返回STOPPED: %v", err)
	}
}

func TestReadServiceHistoryPageJSONBudgetBoundary(t *testing.T) {
	ids := []meta.ServiceInstanceID{{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}, {NodeUID: "b", ServiceEpoch: 1, BootID: [16]byte{1}}}
	store := historyStore(t, ids)
	defer store.Close()
	// 内部预算helper允许用精确JSON编码长度验证包含Records与Next的边界。
	full, err := store.readServiceHistory(context.Background(), nil, 2, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	one, err := json.Marshal(ServiceHistoryPage{Records: full.Records[:1], Next: &ServiceHistoryCursor{NodeUID: ids[0].NodeUID, Epoch: ids[0].ServiceEpoch, BootID: ids[0].BootID}})
	if err != nil {
		t.Fatal(err)
	}
	page, err := store.readServiceHistory(context.Background(), nil, 2, uint32(len(one)))
	if err != nil || len(page.Records) != 1 || page.Next == nil {
		t.Fatalf("精确预算未收敛到最后完整对象: %+v %v", page, err)
	}
	_, err = store.readServiceHistory(context.Background(), nil, 1, 1)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultResource {
		t.Fatalf("单条对象超预算未报告RESOURCE: %v", err)
	}
}

func TestValidateExecutionOriginAtAuditRawClassifiesMalformedOriginAsNormalRejection(t *testing.T) {
	store, _, _ := serviceSessionStoreFixture(t)
	defer store.Close()
	err := store.db.View(func(tx *bolt.Tx) error {
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		audit := meta.AuditRecord{
			Kind:            meta.CmdCreateQueue,
			Position:        queue.Position{Index: logical.AppliedPosition.Index + 1},
			ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionPublic},
		}
		code, err := validateExecutionOriginAtAuditRaw(tx, logical, audit)
		if err != nil || code != meta.CodeInvalidState {
			return fmt.Errorf("格式无效的公开来源应分类为正常INVALID_STATE拒绝，得到 %q: %w", code, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestExecutionOriginHistoryStreamsClaimsRegistrationStopAndTakeover(t *testing.T) {
	store, index, registration, key := serviceControlStoreFixture(t)
	defer store.Close()
	claim := registration.RegisterService.Claim
	index++
	if result, err := store.ApplyCommand(index, 1, registration); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实登记失败: %+v %v", result, err)
	}
	stream := newExecutionOriginHistoryState(meta.StateMeta{ClusterUID: "cluster", MetaGroupUID: "meta"})
	claimAudit := serviceHistoryAuditForAction(t, store, claim.ActionID)
	registerAudit := serviceHistoryAuditForAction(t, store, registration.Admin.ActionID)
	if code, err := stream.Step(claimAudit); err != nil || code != meta.CodeApplied {
		t.Fatalf("真实claim历史未接受: %q %v", code, err)
	}
	if code, err := stream.Step(registerAudit); err != nil || code != meta.CodeApplied {
		t.Fatalf("真实登记历史未接受: %q %v", code, err)
	}
	public := meta.AuditRecord{Kind: meta.CmdCreateQueue, Position: queue.Position{Index: index + 1}, ExecutionOrigin: &meta.ExecutionOrigin{Class: meta.ExecutionPublic, Claim: &claim}}
	if code, err := stream.Step(public); err != nil || code != meta.CodeApplied {
		t.Fatalf("登记后、接管前的来源应有效: %q %v", code, err)
	}

	_, nodeValue, err := store.Query(Query{Kind: QueryNode, NodeUID: claim.Instance.NodeUID})
	if err != nil || nodeValue.Node == nil {
		t.Fatal("读取claim节点失败", err)
	}
	if err := store.Advance(index+1, 1, nil); err != nil {
		t.Fatalf("填充公共操作逻辑位置失败: %v", err)
	}
	index += 2 // public逻辑位置位于登记与接管之间。
	newClaimCommand := serviceSessionStoreCommand(t, *nodeValue.Node, "history-new-claim", 1, 81, 87)
	if result, err := store.ApplyCommand(index, 1, newClaimCommand); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实后继接管失败: %+v %v", result, err)
	}
	newClaimAudit := serviceHistoryAuditForAction(t, store, newClaimCommand.Admin.ActionID)
	if code, err := stream.Step(newClaimAudit); err != nil || code != meta.CodeApplied {
		t.Fatalf("后继接管审计自身不应被旧来源否定: %q %v", code, err)
	}
	newSession := newClaimAudit.AfterServiceSession
	newClaim := meta.ServiceClaim{ClusterUID: newSession.ClusterUID, MetaGroupUID: "meta", Instance: newSession.Instance, PublicKey: newSession.PublicKey, ActionID: newSession.ClaimActionID, Position: newSession.ClaimPosition}
	public.Position.Index = index + 1
	if code, err := stream.Step(public); err != nil || code != meta.CodeStaleFence {
		t.Fatalf("后继接管后的旧来源应STALE_FENCE: %q %v", code, err)
	}

	stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: index, Nonce: [16]byte{91}}
	stop.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(stop))
	stopCommand := meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "history-old-stop", Principal: "operator", Reason: "history test"}, RecordServiceStop: &meta.RecordServiceStopInput{Receipt: stop}}
	index++
	if result, err := store.ApplyCommand(index, 1, stopCommand); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实旧代Stop失败: %+v %v", result, err)
	}
	stopAudit := serviceHistoryAuditForAction(t, store, stopCommand.Admin.ActionID)
	if stop.ReadIndex >= stopAudit.Position.Index {
		t.Fatalf("测试需要Stop receipt.ReadIndex早于原Stop审计位置: read=%d audit=%d", stop.ReadIndex, stopAudit.Position.Index)
	}
	stopStream := newExecutionOriginHistoryState(meta.StateMeta{ClusterUID: "cluster", MetaGroupUID: "meta"})
	for _, prior := range []meta.AuditRecord{claimAudit, registerAudit} {
		if code, err := stopStream.Step(prior); err != nil || code != meta.CodeApplied {
			t.Fatalf("Stop时间边界前置历史失败: %q %v", code, err)
		}
	}
	public.Position.Index = stopAudit.Position.Index - 1
	if code, err := stopStream.Step(public); err != nil || code != meta.CodeApplied {
		t.Fatalf("Stop审计提交位置之前旧来源仍应有效: %q %v", code, err)
	}
	if code, err := stopStream.Step(stopAudit); err != nil || code != meta.CodeApplied {
		t.Fatalf("Stop审计本身不应被自身撤销: %q %v", code, err)
	}
	if node := stream.nodes[newClaim.Instance.NodeUID]; node.claim != newClaim || node.stopped {
		t.Fatalf("旧代Stop不应修改后继代次事实: %+v", node)
	}
	_, newAdmin, newKey := serviceSessionStoreStart(*nodeValue.Node, "history-new-register", 1, 81, 87)
	newRegistrationClaim := newClaim
	newRegistration := meta.RegisterServiceInput{Claim: newRegistrationClaim, Instance: newRegistrationClaim.Instance, PublicKey: newRegistrationClaim.PublicKey, ProofNonce: [16]byte{92}}
	newRegistration.ProofSignature = ed25519.Sign(newKey, meta.ServiceRegistrationSigningBytes("cluster", newRegistration))
	newRegistrationCommand := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: newAdmin, RegisterService: &newRegistration}
	index++
	if result, err := store.ApplyCommand(index, 1, newRegistrationCommand); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实后继代登记失败: %+v %v", result, err)
	}
	newRegistrationAudit := serviceHistoryAuditForAction(t, store, newAdmin.ActionID)
	if code, err := stream.Step(newRegistrationAudit); err != nil || code != meta.CodeApplied {
		t.Fatalf("后继代登记审计失败: %q %v", code, err)
	}
	public.ExecutionOrigin.Claim = &newClaim
	public.Position.Index = index + 1
	if code, err := stream.Step(public); err != nil || code != meta.CodeApplied {
		t.Fatalf("旧代Stop后仍应允许后继代合法来源: %q %v", code, err)
	}
	public.Position.Index = index + 1
	if code, err := stopStream.Step(public); err != nil || code != meta.CodeStaleFence {
		t.Fatalf("原Stop审计之后旧来源应STALE_FENCE: %q %v", code, err)
	}
}

func TestExecutionOriginHistoryRejectsInvalidClassKindAndShape(t *testing.T) {
	stream := newExecutionOriginHistoryState(meta.StateMeta{ClusterUID: "cluster", MetaGroupUID: "meta"})
	for _, origin := range []*meta.ExecutionOrigin{
		{Class: meta.ExecutionClass(99)},
		{Class: meta.ExecutionCoordinator, SystemOperation: string(meta.CmdCreateQueue)},
		{Class: meta.ExecutionServiceControl, SystemOperation: string(meta.CmdCreateQueue)},
	} {
		audit := meta.AuditRecord{Kind: meta.CmdCreateQueue, Position: queue.Position{Index: 1}, ExecutionOrigin: origin}
		if code, err := stream.Step(audit); err != nil || code != meta.CodeInvalidState {
			t.Errorf("非法来源分类应正常INVALID_STATE: origin=%+v code=%q err=%v", origin, code, err)
		}
	}
}

func serviceHistoryAuditForAction(t *testing.T, store *StateStore, action meta.ActionID) meta.AuditRecord {
	t.Helper()
	var audit meta.AuditRecord
	err := store.db.View(func(tx *bolt.Tx) error {
		var receipt meta.ActionReceipt
		found, err := readStateValue(tx.Bucket(bucketActions), []byte(action), &receipt)
		if err != nil || !found {
			return fmt.Errorf("action %q缺失: %w", action, err)
		}
		found, err = readStateValue(tx.Bucket(bucketAudits), encodeSequence(receipt.AuditSequence), &audit)
		if err != nil || !found {
			return fmt.Errorf("action %q审计缺失: %w", action, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return audit
}
