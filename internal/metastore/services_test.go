package metastore

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestServiceHistoryPaginationMatchesIndependentLogicalOrder(t *testing.T) {
	var ids []meta.ServiceInstanceID
	for length := 1; length <= 128; length++ {
		for _, epoch := range []uint64{1, 2, ^uint64(0)} {
			for _, boot := range [][16]byte{{1}, {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255}} {
				ids = append(ids, meta.ServiceInstanceID{NodeUID: meta.NodeUID(strings.Repeat(string(rune('a'+length%26)), length)), ServiceEpoch: epoch, BootID: boot})
			}
		}
	}
	less := func(a, b meta.ServiceInstanceID) bool {
		if a.NodeUID != b.NodeUID {
			return a.NodeUID < b.NodeUID
		}
		if a.ServiceEpoch != b.ServiceEpoch {
			return a.ServiceEpoch < b.ServiceEpoch
		}
		return bytes.Compare(a.BootID[:], b.BootID[:]) < 0
	}
	// 测试参考直接排序；生产归并不能借用全历史数组。
	sort.Slice(ids, func(i, j int) bool { return less(ids[i], ids[j]) })
	store := historyStore(t, ids)
	defer store.Close()
	for i := 0; i < len(ids); i += 7 {
		after := ids[i]
		for _, limit := range []uint32{1, 7, 256} {
			page, err := store.ReadServiceHistory(context.Background(), &ServiceHistoryCursor{NodeUID: after.NodeUID, Epoch: after.ServiceEpoch, BootID: after.BootID}, limit)
			if err != nil {
				t.Fatalf("cursor=%d limit=%d: %v", i, limit, err)
			}
			end := i + 1 + int(limit)
			if end > len(ids) {
				end = len(ids)
			}
			if len(page.Records) != end-i-1 {
				t.Fatalf("条数边界cursor=%d limit=%d got=%d want=%d", i, limit, len(page.Records), end-i-1)
			}
			for j, record := range page.Records {
				if record.ID != ids[i+1+j] {
					t.Fatalf("独立逻辑顺序对照不一致cursor=%d row=%d got=%v want=%v", i, j, record.ID, ids[i+1+j])
				}
			}
			if (page.Next != nil) != (end < len(ids)) {
				t.Fatalf("续页存在性错误cursor=%d limit=%d next=%v", i, limit, page.Next)
			}
		}
	}
}

func TestServiceHistoryPublicByteLimitPrecedesCountLimit(t *testing.T) {
	store, index, _ := serviceSessionStoreFixture(t)
	defer store.Close()
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 73
	key := ed25519.NewKeyFromSeed(seed)
	var public [32]byte
	copy(public[:], key.Public().(ed25519.PublicKey))
	var records []meta.ServiceInstanceRecord
	for epoch := uint64(1); epoch <= 256; epoch++ {
		// 最大长度的HTML转义文本揭示实际JSON预算，不能只统计原始文本长度。
		id := meta.ServiceInstanceID{NodeUID: meta.NodeUID(strings.Repeat("<", 128)), ServiceEpoch: epoch, BootID: [16]byte{1}}
		claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: id, PublicKey: public, ActionID: meta.ActionID(strings.Repeat("<", 128)), Position: queue.Position{Index: 1}}
		install := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityData, ClusterUID: "cluster", Instance: id, PublicKey: public, SecurityEpoch: 1, SecurityDigest: [32]byte{1}, ReadIndex: index, AppliedIndex: index, CommitIndex: index, Nonce: [16]byte{2}}
		install.Signature = ed25519.Sign(key, meta.ServiceInstallSigningBytes(install))
		stop := meta.ServiceStopReceipt{Claim: claim, ClusterUID: "cluster", Instance: id, PublicKey: public, ReadIndex: index, Nonce: [16]byte{3}}
		stop.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(stop))
		record := meta.ServiceInstanceRecord{ClusterUID: "cluster", ID: id, PublicKey: public, RegisteredPosition: queue.Position{Index: index}, DataInstall: &install, Stop: &stop}
		if err := record.Validate(); err != nil {
			t.Fatal("预算夹具必须具有合法完整结构及真实签名", err)
		}
		records = append(records, record)
	}
	encoded, err := json.Marshal(ServiceHistoryPage{Records: records})
	if err != nil || len(encoded) <= 1<<20 {
		t.Fatal("预算夹具未真正超出公开1MiB整页上限", len(encoded), err)
	}
	// 此处只构造分页库存，不把合成记录当成已提交的真实授权历史。
	if err := store.db.Update(func(tx *bolt.Tx) error {
		for _, record := range records {
			if err := putStateValue(tx.Bucket(bucketServices), serviceKey(record.ID), record); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var cursor *ServiceHistoryCursor
	seen := 0
	for {
		page, err := store.ReadServiceHistory(context.Background(), cursor, 256)
		if err != nil || len(page.Records) == 0 {
			t.Fatal("字节预算不能产生空续页或跳过未返回记录", page, err)
		}
		body, err := json.Marshal(page)
		if err != nil || len(body) > 1<<20 || len(page.Records) > 256 {
			t.Fatal("公开整页编码或条数超预算", len(body), len(page.Records), err)
		}
		if seen == 0 && (len(page.Records) == 256 || page.Next == nil) {
			t.Fatal("字节预算没有先于条数上限截页")
		}
		for _, row := range page.Records {
			if seen >= len(records) || row.ID != records[seen].ID {
				t.Fatal("字节截页造成重复或遗漏", seen, row.ID)
			}
			seen++
		}
		if cursor == nil {
			original := records[0].DataInstall.Signature[0]
			page.Records[0].DataInstall.Signature[0] ^= 1
			check, err := store.ReadServiceHistory(context.Background(), nil, 1)
			if err != nil || len(check.Records) != 1 || check.Records[0].DataInstall.Signature[0] != original {
				t.Fatal("可变签名别名污染了持久库存", err)
			}
		}
		if page.Next == nil {
			break
		}
		cursor = page.Next
	}
	if seen != len(records) {
		t.Fatal("字节分页后历史不完整", seen)
	}
}

func TestServiceHistoryPreservesCommittedEpochsAndOriginalActions(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	var ids []meta.ServiceInstanceID
	var firstClaimAction meta.ActionID
	for epoch := uint64(1); epoch <= 3; epoch++ {
		// 故意复用Boot；完整服务身份仍须按正代次分别保存。
		action := meta.ActionID("history-claim-" + string(rune('0'+epoch)))
		previousBoot := byte(41)
		if epoch == 1 {
			previousBoot = 0
			firstClaimAction = action
		}
		claimCommand := serviceSessionStoreCommand(t, node, action, epoch-1, previousBoot, 41)
		index++
		result, err := store.ApplyCommand(index, 1, claimCommand)
		if err != nil || result.Code != meta.CodeApplied || result.Revision != epoch {
			t.Fatalf("历史claim提交失败: %+v %v", result, err)
		}
		claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: epoch, BootID: [16]byte{41}}, PublicKey: claimCommand.BeginServiceTakeover.Start.PublicKey, ActionID: action, Position: queue.Position{Index: index}}
		_, admin, key := serviceSessionStoreStart(node, meta.ActionID("history-register-"+string(rune('0'+epoch))), 0, 0, 41)
		registration := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: [16]byte{byte(epoch)}}
		registration.ProofSignature = ed25519.Sign(key, meta.ServiceRegistrationSigningBytes("cluster", registration))
		index++
		result, err = store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, RegisterService: &registration})
		if err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("历史实例登记失败: %+v %v", result, err)
		}
		ids = append(ids, claim.Instance)
	}
	check := func(s *StateStore) {
		t.Helper()
		var cursor *ServiceHistoryCursor
		for i, id := range ids {
			page, err := s.ReadServiceHistory(context.Background(), cursor, 1)
			if err != nil || len(page.Records) != 1 || page.Records[0].ID != id {
				t.Fatalf("真实历史分页%d: %+v %v", i, page, err)
			}
			if i+1 < len(ids) {
				if page.Next == nil || page.Next.NodeUID != id.NodeUID || page.Next.Epoch != id.ServiceEpoch || page.Next.BootID != id.BootID {
					t.Fatalf("分页游标未绑定完整返回身份: %+v", page.Next)
				}
			} else if page.Next != nil {
				t.Fatal("最后一页不应产生空续页")
			}
			cursor = page.Next
		}
		_, value, err := s.Query(Query{Kind: QueryAction, ActionID: firstClaimAction})
		if err != nil || value.Action == nil || value.Action.FirstResult.Revision != 1 {
			t.Fatal("分页或新代接管丢失首次Action", value, err)
		}
	}
	check(store)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(store.path, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// 原生只读重开验证磁盘历史；不为已存在路径调用OpenFreshState。
	reopened := &StateStore{path: store.path, db: db, identity: store.identity.Clone()}
	check(reopened)
}

func TestServiceHistoryCancellationAfterReadHookReturnsNoPartialPage(t *testing.T) {
	store := historyStore(t, []meta.ServiceInstanceID{{NodeUID: "history-cancel", ServiceEpoch: 1, BootID: [16]byte{1}}})
	defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.hook = func(point Point) error {
		if point == BeforeReadQuery {
			cancel()
		}
		return nil
	}
	page, err := store.ReadServiceHistory(ctx, nil, 1)
	if !errors.Is(err, context.Canceled) || len(page.Records) != 0 || page.Next != nil {
		t.Fatalf("取消返回了部分历史或丢失取消原因: %+v %v", page, err)
	}
	var fault *Fault
	if errors.As(err, &fault) {
		t.Fatalf("正常查询取消不能标记为存储故障: %v", fault.Code)
	}
	store.hook = nil
	page, err = store.ReadServiceHistory(context.Background(), nil, 1)
	if err != nil || len(page.Records) != 1 {
		t.Fatal("取消污染了后续只读查询", page, err)
	}
}

func TestServiceKeyRoundTripAndRejectsMalformed(t *testing.T) {
	id := meta.ServiceInstanceID{NodeUID: "node", ServiceEpoch: 1, BootID: [16]byte{1}}
	got, err := serviceKeyFromBytes(serviceKey(id))
	if err != nil || got != id {
		t.Fatalf("round trip: %v %v", got, err)
	}
	if _, err := serviceKeyFromBytes([]byte("bad")); err == nil {
		t.Fatal("malformed service key accepted")
	}
}

func TestServiceKeyKeepsSameBootEpochsIndependent(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "services.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ids := []meta.ServiceInstanceID{{NodeUID: "n", ServiceEpoch: 1, BootID: [16]byte{1}}, {NodeUID: "n", ServiceEpoch: 2, BootID: [16]byte{1}}, {NodeUID: "n", ServiceEpoch: ^uint64(0), BootID: [16]byte{1}}}
	if err := db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucket(bucketServices)
		if err != nil {
			return err
		}
		for _, id := range ids {
			decoded, err := serviceKeyFromBytes(serviceKey(id))
			if err != nil || decoded != id {
				return errors.New("持久键丢失完整身份")
			}
			record := meta.ServiceInstanceRecord{ClusterUID: "cluster", ID: id, PublicKey: [32]byte{1}, RegisteredPosition: queue.Position{Index: 1}}
			if err := record.Validate(); err != nil {
				return err
			}
			if err := putStateValue(bucket, serviceKey(id), record); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *bolt.Tx) error {
		rows, err := readServices(tx)
		if err != nil {
			return err
		}
		if len(rows) != len(ids) {
			return errors.New("同Boot不同代次被覆盖")
		}
		for i, row := range rows {
			if row.ID != ids[i] {
				return errors.New("历史服务没有按Node/epoch/Boot逻辑排序")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	key := serviceKey(ids[0])
	for n := 0; n < len(key); n++ {
		if _, err := serviceKeyFromBytes(key[:n]); err == nil {
			t.Fatalf("截断键被接受: %d", n)
		}
	}
	zero := append([]byte(nil), key...)
	for i := 4; i < 12; i++ {
		zero[i] = 0
	}
	if _, err := serviceKeyFromBytes(zero); err == nil {
		t.Fatal("零代次键被接受")
	}
}

func TestServiceSessionStoreSameBootAcrossEpochs(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	first := serviceSessionStoreCommand(t, node, "same-boot-first", 0, 0, 2)
	second := serviceSessionStoreCommand(t, node, "same-boot-second", 1, 2, 2)
	for _, cmd := range []meta.Command{first, second} {
		index++
		out, err := store.ApplyCommand(index, 1, cmd)
		if err != nil || out.Code != meta.CodeApplied {
			t.Fatal("同Boot跨代持久接管失败", out, err)
		}
	}
	_, out, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID})
	if err != nil || out.ServiceSession == nil || out.ServiceSession.Instance.ServiceEpoch != 2 || out.ServiceSession.RetiredInstance.ServiceEpoch != 1 || out.ServiceSession.Instance.BootID != out.ServiceSession.RetiredInstance.BootID {
		t.Fatal("代次或历史链绑定丢失", out, err)
	}
	result, err := store.ApplyCommand(index+1, 1, first)
	if err != nil || result.Code != meta.CodeAlreadyApplied || result.Revision != 1 {
		t.Fatal("旧原动作不能被改写成新代接管", result, err)
	}
}

func serviceSessionStoreFixture(t *testing.T, bootstrap ...[32]byte) (*StateStore, uint64, meta.NodeRecord) {
	t.Helper()
	store, index, controller := catalogTestStore(t, nil, bootstrap...)
	for _, command := range []meta.Command{catalogTestEnableCommand(controller), enrollmentStoreCommand("session-enroll", "node-d")} {
		index++
		result, err := store.ApplyCommand(index, 1, command)
		if err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("准备会话目录失败: %+v %v", result, err)
		}
	}
	_, value, err := store.Query(Query{Kind: QueryNode, NodeUID: "node-d"})
	if err != nil || value.Node == nil {
		t.Fatal("缺少已登记D", err)
	}
	node := *value.Node
	receipt := meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: [16]byte{1}, Nonce: [16]byte{1}, Capacity: 1}
	index++
	result, err := store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdActivateNode, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &meta.AdminContext{ActionID: "session-activate", Principal: "operator", Reason: "test"}, ActivateNode: &meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: node.Revision, Receipt: receipt}})
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("激活D失败: %+v %v", result, err)
	}
	_, value, err = store.Query(Query{Kind: QueryNode, NodeUID: node.UID})
	if err != nil {
		t.Fatal(err)
	}
	return store, index, *value.Node
}
func serviceSessionStoreCommand(t *testing.T, node meta.NodeRecord, action meta.ActionID, epoch uint64, old, boot byte) meta.Command {
	t.Helper()
	input, admin, priv := serviceSessionStoreStart(node, action, epoch, old, boot)
	input.Start.Signature = ed25519.Sign(priv, meta.ServiceStartSigningBytes("cluster", "meta", *admin, input))
	return meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, BeginServiceTakeover: &input}
}

func serviceSessionStoreStart(node meta.NodeRecord, action meta.ActionID, epoch uint64, old, boot byte) (meta.BeginServiceTakeoverInput, *meta.AdminContext, ed25519.PrivateKey) {
	// 固定seed使每个Boot的签名可重复，并允许授权快照测试用同一身份
	// 重新签署真正的RegisterService请求。
	seed := make([]byte, ed25519.SeedSize)
	seed[0], seed[1] = 0x53, boot
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	var key [32]byte
	copy(key[:], pub)
	identity := meta.ServiceBootIdentity{NodeUID: node.UID, BootID: [16]byte{boot}}
	admin := &meta.AdminContext{ActionID: action, Principal: "operator", Reason: "test"}
	input := meta.BeginServiceTakeoverInput{NodeUID: node.UID, ExpectedEpoch: epoch, ExpectedBootID: [16]byte{old},
		Start:   meta.ServiceStartProof{Identity: identity, PublicKey: key, Nonce: [16]byte{boot}},
		Receipt: meta.InitReceipt{NodeUID: node.UID, Revision: node.Revision, Endpoints: node.Endpoints, Binding: node.Binding, BootID: identity.BootID, Nonce: [16]byte{boot}, Capacity: 1}}
	return input, admin, priv
}
func TestServiceSessionStoreCASRetirementReplayAndIntegrity(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	first := serviceSessionStoreCommand(t, node, "claim-first", 0, 0, 2)
	second := serviceSessionStoreCommand(t, node, "claim-second", 1, 2, 3)
	loser := serviceSessionStoreCommand(t, node, "claim-loser", 1, 2, 4)
	for _, test := range []struct {
		command meta.Command
		code    meta.ResultCode
	}{{first, meta.CodeApplied}, {second, meta.CodeApplied}, {loser, meta.CodeConflict}, {first, meta.CodeAlreadyApplied}} {
		index++
		result, err := store.ApplyCommand(index, 1, test.command)
		if err != nil || result.Code != test.code {
			t.Fatalf("CAS/重放失败 %+v %v want=%s cause=%v", result, err, test.code, errors.Unwrap(err))
		}
	}
	_, value, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID})
	if err != nil || value.ServiceSession == nil || value.ServiceSession.Epoch != 2 || value.ServiceSession.Instance.BootID != ([16]byte{3}) || value.ServiceSession.RetiredEpoch != 1 {
		t.Fatalf("当前会话错误 %+v %v", value.ServiceSession, err)
	}
	current := *value.ServiceSession
	// 把head回滚为本身有效的旧审计After，也必须由完整历史检测拒绝。
	err = store.db.Update(func(tx *bolt.Tx) error {
		var receipt meta.ActionReceipt
		_, err := readStateValue(tx.Bucket(bucketActions), []byte(first.Admin.ActionID), &receipt)
		if err != nil {
			return err
		}
		key, _ := encodeAuditSequence(receipt.AuditSequence)
		var audit meta.AuditRecord
		_, err = readStateValue(tx.Bucket(bucketAudits), key, &audit)
		if err != nil {
			return err
		}
		return putStateValue(tx.Bucket(bucketServiceSessions), []byte(node.UID), audit.AfterServiceSession)
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID}); err == nil {
		t.Fatal("合法旧head回滚未被拒绝")
	}
	if err := store.db.Update(func(tx *bolt.Tx) error {
		return putStateValue(tx.Bucket(bucketServiceSessions), []byte(node.UID), current)
	}); err != nil {
		t.Fatal(err)
	}
	_, value, err = store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID})
	if err != nil || !reflect.DeepEqual(current, *value.ServiceSession) {
		t.Fatal("恢复原head后事实不一致", err)
	}

	// B1b 的审计游标复用不能把另一条合法接管的审计接受为当前动作的首次结果。
	rollback := errors.New("恢复原始回执")
	err = store.db.Update(func(tx *bolt.Tx) error {
		actions := tx.Bucket(bucketActions)
		var other meta.ActionReceipt
		found, err := readStateValue(actions, []byte(first.Admin.ActionID), &other)
		if err != nil || !found {
			return errors.Join(errors.New("缺少第一代的真实回执"), err)
		}
		other.ActionID = second.Admin.ActionID
		if err := putStateValue(actions, []byte(other.ActionID), other); err != nil {
			return err
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return err
		}
		if err := validateServiceLifecycleStorage(tx, logical); err == nil {
			return errors.New("历史校验接受跨代回执指向的有效旧审计")
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
}

func TestServiceTakeoverStoreAcceptsActiveControllerRole(t *testing.T) {
	for _, test := range []struct {
		name  string
		roles meta.NodeRole
	}{{"controller", meta.NodeRoleController}, {"controller-data", meta.NodeRoleController | meta.NodeRoleData}} {
		t.Run(test.name, func(t *testing.T) {
			store, index, controller := catalogTestStore(t, nil)
			enable := catalogTestEnableCommand(controller)
			enable.EnableControlCatalog.Attributes[0].Roles = test.roles
			index++
			if result, err := store.ApplyCommand(index, 1, enable); err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("准备有效控制目录失败: %+v %v", result, err)
			}
			command := serviceSessionStoreCommand(t, controller, "controller-claim", 0, 0, 8)
			index++
			result, err := store.ApplyCommand(index, 1, command)
			if err != nil || result.Code != meta.CodeApplied {
				t.Fatalf("合法ACTIVE controller接管应提交: result=%+v err=%v", result, err)
			}
			_, value, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: controller.UID})
			if err != nil || value.ServiceSession == nil || value.ServiceSession.Epoch != 1 {
				t.Fatalf("controller接管head未建立: record=%+v err=%v", value.ServiceSession, err)
			}
		})
	}
}
func TestServiceSessionRawBatchRejectsForgeryWithoutPartialWrites(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	command := serviceSessionStoreCommand(t, node, "raw-claim", 0, 0, 7)
	err := store.db.Update(func(tx *bolt.Tx) error {
		view := newBoltReadView(tx, store.identity)
		batch, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: "cluster", MetaGroupUID: "meta", Position: queue.Position{Index: index + 1}})
		if err != nil {
			return err
		}
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		if err := validateMutationState(tx, view, batch, header, index+1, 1); err != nil {
			return err
		}
		forged := batch.Clone()
		forged.ServiceSessionWrites[0].PublicKey[0]++
		if err := validateMutationState(tx, view, forged, header, index+1, 1); err == nil {
			return errors.New("伪造会话候选被接受")
		}
		// 同时伪造自洽的before/after/原请求/摘要，静态校验不能代替真实CAS前态。
		coherent := batch.Clone()
		prior := coherent.ServiceSessionWrites[0]
		prior.Instance.BootID = [16]byte{6}
		prior.ClaimActionID = "absent-prior"
		prior.ClaimPosition.Index = index - 1
		coherent.AuditWrites[0].BeforeServiceSession = &prior
		coherent.AuditWrites[0].ServiceSessionRequest.ExpectedEpoch = 1
		coherent.AuditWrites[0].ServiceSessionRequest.ExpectedBootID = prior.Instance.BootID
		candidate := coherent.ServiceSessionWrites[0]
		candidate.Epoch = 2
		candidate.Instance.ServiceEpoch = 2
		candidate.RetiredEpoch = 1
		candidate.RetiredInstance = prior.Instance
		coherent.ServiceSessionWrites[0] = candidate
		coherent.AuditWrites[0].AfterServiceSession = &candidate
		coherent.AuditWrites[0].Result.Revision = 2
		forgedCommand := command.Clone()
		forgedCommand.BeginServiceTakeover = coherent.AuditWrites[0].ServiceSessionRequest
		// 伪造候选要先有合法原签名，才能验证存储真正的CAS前态，而非只测静态验签。
		_, _, private := serviceSessionStoreStart(node, command.Admin.ActionID, 0, 0, 7)
		forgedCommand.BeginServiceTakeover.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes("cluster", "meta", *forgedCommand.Admin, *forgedCommand.BeginServiceTakeover))
		fingerprint, err := meta.AdminFingerprint(forgedCommand)
		if err != nil {
			return err
		}
		coherent.AuditWrites[0].Fingerprint = fingerprint
		coherent.ActionWrites[0].Fingerprint = fingerprint
		coherent.ActionWrites[0].FirstResult = coherent.AuditWrites[0].Result
		priorClaim := meta.ServiceClaim{ClusterUID: prior.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Instance: prior.Instance, PublicKey: prior.PublicKey, ActionID: prior.ClaimActionID, Position: prior.ClaimPosition}
		successorClaim := meta.ServiceClaim{ClusterUID: candidate.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Instance: candidate.Instance, PublicKey: candidate.PublicKey, ActionID: candidate.ClaimActionID, Position: candidate.ClaimPosition}
		priorLedger, err := meta.NewServiceDataLedger(priorClaim)
		if err != nil {
			return err
		}
		frozen, retirement, code, err := meta.FreezeServiceDataLedger(priorLedger, successorClaim)
		if err != nil || code != meta.CodeApplied {
			return errors.New("伪造闭包夹具无效")
		}
		newRoot, err := meta.NewServiceDataLedger(successorClaim)
		if err != nil {
			return err
		}
		coherent.ServiceLifecycle = &meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{frozen, newRoot}, Retirement: &retirement}
		digest, err := meta.ServiceLifecycleMutationDigest(*coherent.ServiceLifecycle)
		if err != nil {
			return err
		}
		coherent.AuditWrites[0].ServiceLifecycleDigest = digest
		if err := coherent.Validate(); err != nil {
			return errors.Join(errors.New("自洽raw夹具应先通过静态校验"), err)
		}
		if err := validateMutationState(tx, view, coherent, header, index+1, 1); err == nil {
			return errors.New("不存在的旧会话CAS前态被raw写绕过")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, value, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID})
	if err != nil || value.Found {
		t.Fatal("raw校验产生部分会话写入", err)
	}
}

func TestServiceSessionCommitFailureRollsBackAndNativeReopen(t *testing.T) {
	store, index, node := serviceSessionStoreFixture(t)
	command := serviceSessionStoreCommand(t, node, "session-atomic", 0, 0, 9)
	store.hook = func(point Point) error {
		if point == BeforeDBCommit {
			return errors.New("会话事务提交前注入故障")
		}
		return nil
	}
	if _, err := store.ApplyCommand(index+1, 1, command); err == nil {
		t.Fatal("故障未阻止提交")
	}
	store.hook = nil
	state, value, err := store.Query(Query{Kind: QueryServiceSession, NodeUID: node.UID})
	if err != nil || value.Found || state.AppliedIndex != index {
		t.Fatalf("会话故障产生部分状态: %+v %v", state, err)
	}
	_, action, err := store.Query(Query{Kind: QueryAction, ActionID: command.Admin.ActionID})
	if err != nil || action.Found {
		t.Fatal("失败事务留下Action", err)
	}
	if result, err := store.ApplyCommand(index+1, 1, command); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("同原动作重试失败 %+v %v", result, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(store.path, 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		header, err := loadStoreHeader(tx)
		if err != nil {
			return err
		}
		if err := validateLogicalAndStore(header, tx, store.identity.InitialPeers); err != nil {
			return err
		}
		view := newBoltReadView(tx, store.identity)
		record, found := view.ServiceSession(node.UID)
		if view.Error() != nil {
			return view.Error()
		}
		if !found || record.Epoch != 1 {
			return errors.New("重开后当前会话缺失")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestManagementReadClaimSharesActualStateTransaction(t *testing.T) {
	for _, mode := range []string{"takeover", "stop"} {
		t.Run(mode, func(t *testing.T) {
			store, index, registration, key := serviceControlStoreFixture(t)
			defer store.Close()
			claim := registration.RegisterService.Claim
			checkDenied := func(c meta.ServiceClaim) {
				t.Helper()
				_, v, e := store.Query(Query{Kind: QueryMeta, ManagementClaim: c})
				var fault *Fault
				if !errors.Is(e, ErrManagementReadStale) || errors.As(e, &fault) || !reflect.DeepEqual(v, ReadValue{}) {
					t.Fatal("失效来源不是空结果的正常拒绝", e, v)
				}
			}
			checkDenied(claim)
			index++
			if result, e := store.ApplyCommand(index, 1, registration); e != nil || result.Code != meta.CodeApplied {
				t.Fatal(result, e)
			}
			for _, change := range []func(*meta.ServiceClaim){func(c *meta.ServiceClaim) { c.ActionID = "unissued" }, func(c *meta.ServiceClaim) { c.Position.Index++ }, func(c *meta.ServiceClaim) { c.PublicKey[0] ^= 1 }, func(c *meta.ServiceClaim) { c.ClusterUID = "foreign" }, func(c *meta.ServiceClaim) { c.Instance.ServiceEpoch++ }} {
				forged := claim
				change(&forged)
				checkDenied(forged)
			}
			state, v, e := store.Query(Query{Kind: QueryMeta, ManagementClaim: claim})
			if e != nil || !v.Found || state.AppliedIndex != index {
				t.Fatal("真实来源读取失败", e, state)
			}
			// 损坏原始根必须报告CORRUPT，不能伪装成正常撤权；事务主动回滚以保留正例状态。
			rollback := errors.New("rollback-read-corruption")
			e = store.db.Update(func(tx *bolt.Tx) error {
				if e := tx.Bucket(bucketServiceLedgers).Delete(serviceLedgerKey(claim.Instance)); e != nil {
					return e
				}
				view := newBoltReadView(tx, store.identity)
				view.meta = v.Meta
				err := validateManagementReadClaim(view, claim)
				var fault *Fault
				if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
					return errors.New("原根丢失未识别为损坏")
				}
				return rollback
			})
			if !errors.Is(e, rollback) {
				t.Fatal(e)
			}
			if mode == "takeover" {
				_, n, e := store.Query(Query{Kind: QueryNode, NodeUID: claim.Instance.NodeUID})
				if e != nil || n.Node == nil {
					t.Fatal(e)
				}
				index++
				c := serviceSessionStoreCommand(t, *n.Node, "management-read-successor", 1, 81, 91)
				if result, e := store.ApplyCommand(index, 1, c); e != nil || result.Code != meta.CodeApplied {
					t.Fatal(result, e)
				}
			} else {
				receipt := meta.ServiceStopReceipt{Claim: claim, ClusterUID: claim.ClusterUID, Instance: claim.Instance, PublicKey: claim.PublicKey, ReadIndex: index, Nonce: [16]byte{99}}
				receipt.Signature = ed25519.Sign(key, meta.ServiceStopSigningBytes(receipt))
				index++
				c := meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "management-read-stop", Principal: "operator", Reason: "test"}, RecordServiceStop: &meta.RecordServiceStopInput{Receipt: receipt}}
				if result, e := store.ApplyCommand(index, 1, c); e != nil || result.Code != meta.CodeApplied {
					t.Fatal(result, e)
				}
			}
			checkDenied(claim)
			if _, v, e := store.Query(Query{Kind: QueryMeta}); e != nil || !v.Found {
				t.Fatal("正常拒绝污染后续查询", e)
			}
		})
	}
}
