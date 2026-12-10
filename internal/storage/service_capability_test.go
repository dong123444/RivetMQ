package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

// 未取得目标授权的业务不能先写正文或任务；正常拒绝仍推进日志位置。
func TestServiceCapabilityAtomicObservation(t *testing.T) {
	s, _ := stateFixture(t)
	reader, ok := any(s).(interface {
		ReadServiceCapability(string) (ReplicaState, *queue.ServiceFenceRecord, *queue.ServiceCapabilityRecord, error)
	})
	if !ok {
		t.Fatal("缺少同事务marker/capability观察入口")
	}
	in := storageCapabilityInput()
	if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	state, fence, capability, err := reader.ReadServiceCapability(in.Fence.Token.NodeUID)
	if err != nil || state.Meta.AppliedIndex != 2 || fence == nil || capability == nil || capability.Input != in || capability.InstalledPosition.Index != 2 || fence.InstalledPosition.Index != 2 || state.Queue.OwnerGroupUID != in.Target.OwnerGroupUID {
		t.Fatal("原子事实缺失或水位不匹配", err)
	}
	capability.Input.Fence.Token.PublicKey[0]++
	_, _, again, err := reader.ReadServiceCapability(in.Fence.Token.NodeUID)
	if err != nil || again == nil || again.Input != in {
		t.Fatal("返回结果共享可变能力", err)
	}
	state, fence, capability, err = reader.ReadServiceCapability("absent")
	if err != nil || state.Meta.AppliedIndex != 2 || fence != nil || capability != nil {
		t.Fatal("查无不能伪造head或丢失观察水位", err)
	}
}

func TestServiceExecutionGuardBeforeBodyAppend(t *testing.T) {
	s, body := stateFixture(t)
	got, err := s.ApplyCommand(raftpb.Entry{Index: 2, Term: 1}, statePublish(), body, queue.DataExecutionSource{})
	if err != nil {
		t.Fatalf("无授权应正常拒绝而非存储故障: %v", err)
	}
	if got.Result.Code != queue.CodeStaleFence {
		t.Fatalf("缺少服务身份和目标授权仍执行业务: code=%s", got.Result.Code)
	}
	meta, err := s.Meta()
	if err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("拒绝未推进实际日志位置: %+v %v", meta, err)
	}
	if err := s.db.View(func(tx *bbolt.Tx) error {
		for _, bucket := range []string{BucketTasks, BucketBodyRefs} {
			if n := tx.Bucket([]byte(bucket)).Stats().KeyN; n != 0 {
				t.Errorf("未授权业务写入%s: %d行", bucket, n)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func storageCapabilityInput() queue.ServiceCapabilityInput {
	scope := validIdentity().Scope
	return queue.ServiceCapabilityInput{
		Fence:         queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: scope.ClusterUID, MetaGroupUID: "meta-a", NodeUID: "node-a", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}}, ClaimActionID: "claim-1", ClaimPosition: queue.Position{Index: 1000}},
		GrantActionID: "grant-1", GrantPosition: queue.Position{Index: 1001},
		Target: queue.ServiceTarget{ClusterUID: scope.ClusterUID, MetaGroupUID: "meta-a", QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, OwnerGroupUID: scope.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{3}},
	}
}

func storageExecution(input queue.ServiceCapabilityInput) queue.DataExecutionSource {
	return queue.DataExecutionSource{Service: &queue.ServiceExecution{Token: input.Fence.Token, ClaimActionID: input.Fence.ClaimActionID, ClaimPosition: input.Fence.ClaimPosition, GrantActionID: input.GrantActionID, GrantPosition: input.GrantPosition, Target: input.Target}}
}

func TestServiceExecutionCurrentReadsExactHeadWithoutWriting(t *testing.T) {
	s, _ := stateFixture(t)
	in := storageCapabilityInput()
	if result, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatal(result, err)
	}
	execution := *storageExecution(in).Service
	before, err := s.Meta()
	if err != nil {
		t.Fatal(err)
	}
	if current, err := s.ServiceExecutionCurrent(execution); err != nil || !current {
		t.Fatal("持久当前能力应可读", current, err)
	}
	forged := execution
	forged.GrantActionID = "forged"
	if current, err := s.ServiceExecutionCurrent(forged); err != nil || current {
		t.Fatal("自签或伪造grant不能获得资格", current, err)
	}
	after, err := s.Meta()
	if err != nil || !reflect.DeepEqual(after, before) {
		t.Fatal("来源检查不能推进或改写存储", err)
	}
	newer := in
	newer.GrantActionID = "read-new-grant"
	newer.GrantPosition.Index++
	if result, err := s.ApplyServiceCapability(raftpb.Entry{Index: 3, Term: 1}, newer); err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatal(result, err)
	}
	if current, err := s.ServiceExecutionCurrent(execution); err != nil || current {
		t.Fatal("历史grant不能当当前资格", current, err)
	}
	if current, err := s.ServiceExecutionCurrent(*storageExecution(newer).Service); err != nil || !current {
		t.Fatal("新grant应独立可用", current, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = s.ServiceExecutionCurrent(execution)
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultIO {
		t.Fatal("原生读取失败不能伪装成正常授权未命中", err)
	}
}

func TestServiceCapabilityPersistsAndGuardsRealApply(t *testing.T) {
	s, body := stateFixture(t)
	in := storageCapabilityInput()
	installed, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in)
	if err != nil || installed.Code != queue.ServiceFenceApplied || installed.Record == nil || installed.Record.InstalledPosition.Index != 2 {
		t.Fatalf("安装: %+v %v", installed, err)
	}
	duplicate, err := s.ApplyServiceCapability(raftpb.Entry{Index: 3, Term: 1}, in)
	if err != nil || duplicate.Code != queue.ServiceFenceAlreadyApplied || duplicate.Record == nil || duplicate.Record.InstalledPosition.Index != 2 {
		t.Fatalf("幂等改首次位置: %+v %v", duplicate, err)
	}
	source := storageExecution(in)
	out, err := s.ApplyCommand(raftpb.Entry{Index: 4, Term: 1}, statePublish(), body, source)
	if err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatalf("已授权真实Publish: %+v %v", out, err)
	}
	newer := in
	newer.GrantActionID = "grant-2"
	newer.GrantPosition.Index++
	if result, err := s.ApplyServiceCapability(raftpb.Entry{Index: 5, Term: 1}, newer); err != nil || result.Code != queue.ServiceFenceApplied {
		t.Fatal(result, err)
	}
	denied, err := s.ApplyCommand(raftpb.Entry{Index: 6, Term: 1}, statePublish(), body, source)
	if err != nil || denied.Result.Code != queue.CodeStaleFence {
		t.Fatal("旧grant未失效", denied, err)
	}
	second := statePublish()
	second.Publish.Envelope.Metadata.MessageID = "second"
	if out, err := s.ApplyCommand(raftpb.Entry{Index: 7, Term: 1}, second, body, storageExecution(newer)); err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("新授权不可用", out, err)
	}
	higher := newer.Fence
	higher.Token.Epoch = 2
	higher.Token.BootID[0] = 4
	higher.ClaimActionID = "claim-2"
	higher.ClaimPosition.Index = 2000
	if out, err := s.ApplyServiceFence(raftpb.Entry{Index: 8, Term: 1}, higher); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	if out, err := s.ApplyCommand(raftpb.Entry{Index: 9, Term: 1}, second, body, storageExecution(newer)); err != nil || out.Result.Code != queue.CodeStaleFence {
		t.Fatal("高代marker未拒旧身份", out, err)
	}
	if records, err := s.ServiceCapabilities(); err != nil || len(records) != 1 || records[0].Input != newer {
		t.Fatal("失效授权历史head无法校验", records, err)
	}
	newer.Fence = higher
	newer.GrantPosition.Index = 2001
	newer.GrantActionID = "grant-3"
	if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 10, Term: 1}, newer); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal("更高身份授权安装失败", out, err)
	}
	third := statePublish()
	third.Publish.Envelope.Metadata.MessageID = "third"
	if out, err := s.ApplyCommand(raftpb.Entry{Index: 11, Term: 1}, third, body, storageExecution(newer)); err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("更高身份授权不可用", out, err)
	}
}

func TestServiceCapabilityBatchAndClaimUseRealGuard(t *testing.T) {
	s, body := stateFixture(t)
	in := storageCapabilityInput()
	source := storageExecution(in)
	if r, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || r.Code != queue.ServiceFenceApplied {
		t.Fatal(r, err)
	}
	first := statePublish().Publish.Envelope
	first.Metadata.MessageID = "first"
	second := statePublish().Publish.Envelope
	second.Metadata.MessageID = "second"
	batch := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: in.Target.QueueUID, PartitionUID: in.Target.PartitionUID, Publish: &queue.PublishBatchInput{Envelopes: []queue.MessageEnvelope{first, second}, Policy: queue.DefaultTaskPolicy(1)}}
	published, err := s.ApplyBatchCommand(raftpb.Entry{Index: 3, Term: 1}, batch, body, source)
	if err != nil || len(published.Result.Items) != 2 {
		t.Fatal(published, err)
	}
	claim := queue.ClaimBatchCommand{QueueUID: in.Target.QueueUID, PartitionUID: in.Target.PartitionUID, LifecycleEpoch: 1}
	for i, item := range published.Result.Items {
		if item.Code != queue.CodeApplied {
			t.Fatal(item)
		}
		var task queue.TaskRecord
		if err := s.Read(func(view queue.ReadView) error {
			var found bool
			task, found = view.Task(item.EntryID)
			if !found {
				return errors.New("授权批量发布后任务缺失")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		claim.Items = append(claim.Items, queue.ClaimBatchItem{EntryID: task.ID, Generation: task.Generation, Input: queue.ClaimInput{ExpectedReadySequence: task.ReadySequence, TokenHash: queue.TokenHash{byte(i + 1)}, LeaseDuration: task.Policy.LeaseDuration}})
	}
	claimed, err := s.ApplyClaimBatchCommand(raftpb.Entry{Index: 4, Term: 1}, claim, body, source)
	if err != nil || len(claimed.Result.Items) != 2 {
		t.Fatal(claimed, err)
	}
	for _, item := range claimed.Result.Items {
		if item.Code != queue.CodeApplied {
			t.Fatal(item)
		}
	}
	if rejected, err := s.ApplyBatchCommand(raftpb.Entry{Index: 5, Term: 1}, batch, body, queue.DataExecutionSource{}); err != nil || len(rejected.Result.Items) != 2 || rejected.Result.Items[1].Code != queue.CodeStaleFence || rejected.Result.Items[1].AppliedPosition != (queue.Position{Index: 5, Ordinal: 1}) {
		t.Fatal("批拒绝结果形状错误", rejected, err)
	}
	if rejected, err := s.ApplyClaimBatchCommand(raftpb.Entry{Index: 6, Term: 1}, claim, body, queue.DataExecutionSource{}); err != nil || len(rejected.Result.Items) != 2 || rejected.Result.Items[0].Code != queue.CodeStaleFence {
		t.Fatal("Claim拒绝结果形状错误", rejected, err)
	}
}

func TestServiceCapabilityWrongScopeAndCorruptRow(t *testing.T) {
	s, body := stateFixture(t)
	in := storageCapabilityInput()
	wrong := in
	wrong.Target.PartitionUID = "other"
	if r, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, wrong); err != nil || r.Code != queue.ServiceFenceInvalidCommand {
		t.Fatal("跨scope安装未正常拒绝", r, err)
	}
	if caps, err := s.ServiceCapabilities(); err != nil || len(caps) != 0 {
		t.Fatal(caps, err)
	}
	if fences, err := s.ServiceFences(); err != nil || len(fences) != 0 {
		t.Fatal("拒绝仍写marker", fences, err)
	}
	if r, err := s.ApplyServiceCapability(raftpb.Entry{Index: 3, Term: 1}, in); err != nil || r.Code != queue.ServiceFenceApplied {
		t.Fatal(r, err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(BucketServiceCapabilities))
		v := append([]byte(nil), b.Get([]byte(in.Fence.Token.NodeUID))...)
		v[len(v)-2] ^= 1
		return b.Put([]byte(in.Fence.Token.NodeUID), v)
	}); err != nil {
		t.Fatal(err)
	}
	_, err := s.ApplyCommand(raftpb.Entry{Index: 4, Term: 1}, statePublish(), body, storageExecution(in))
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
		t.Fatalf("损坏授权被吞没: %v", err)
	}
	if meta, err := s.Meta(); err != nil || meta.AppliedIndex != 3 {
		t.Fatal("损坏状态仍推进applied", meta, err)
	}
}

func TestServiceRejectedPublishDoesNotAppendLiveBody(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	writes := 0
	stores.Body.writeFn = func(f *os.File, p []byte) (int, error) { writes++; return f.Write(p) }
	out, err := stores.State.ApplyCommand(raftpb.Entry{Index: 2, Term: 1}, statePublish(), stores.Body, queue.DataExecutionSource{})
	if err != nil || out.Result.Code != queue.CodeStaleFence || writes != 0 {
		t.Fatalf("未授权触及正文I/O或根收敛: result=%+v writes=%d err=%v", out, writes, err)
	}
}

func TestServiceCapabilitySnapshotRoundTripAndFloor(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.ApplyConfState(raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}, raftpb.ConfState{Voters: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	in := storageCapabilityInput()
	if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 3, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	rows := sfRows(t, s)
	if len(rows.Buckets) != 16 || rows.Info.Meta.ServiceCapabilities.Count != 1 {
		t.Fatal("快照遗漏授权桶/摘要")
	}
	path := filepath.Join(t.TempDir(), "state.db")
	if _, err := WriteStateSnapshotFile(context.Background(), path, s.identity, rows, DefaultStateSnapshotFileLimits()); err != nil {
		t.Fatal(err)
	}
	if got := sfIndependentRows(t, path, s.identity); !reflect.DeepEqual(got, rows) {
		t.Fatal("真实文件重开后授权记录漂移")
	}
	before, err := s.ServiceCapabilities()
	if err != nil {
		t.Fatal(err)
	}
	fences, err := s.ServiceFences()
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateServiceCapabilityFloor(before, before, fences); err != nil {
		t.Fatal(err)
	}
	if err := ValidateServiceCapabilityFloor(before, nil, fences); err == nil {
		t.Fatal("同身份快照丢失授权floor被接受")
	}
	changed := append([]queue.ServiceCapabilityRecord(nil), before...)
	changed[0].Input.Target.PlacementDigest[0]++
	if err := ValidateServiceCapabilityFloor(before, changed, fences); err == nil {
		t.Fatal("同版本授权改写被接受")
	}
	higher := in.Fence
	higher.Token.Epoch++
	higher.ClaimActionID = "claim-2"
	higher.ClaimPosition.Index = 2000
	if out, err := s.ApplyServiceFence(raftpb.Entry{Index: 4, Term: 1}, higher); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	highFences, err := s.ServiceFences()
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateServiceCapabilityFloor(before, nil, highFences); err != nil {
		t.Fatal("高代身份已使旧授权失效，不应永久保存每个旧Grant", err)
	}
}

func TestServiceCapabilityFloorRejectsUnboundCandidate(t *testing.T) {
	s, _ := stateFixture(t)
	in := storageCapabilityInput()
	if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	caps, err := s.ServiceCapabilities()
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateServiceCapabilityFloor(nil, caps, nil); err == nil {
		t.Fatal("候选授权没有任何身份围栏仍被接受")
	}
}

func TestServiceCapabilityRowBudgetRejectsBothWrites(t *testing.T) {
	s, _ := stateFixture(t)
	in := storageCapabilityInput()
	large := strings.Repeat("<", 128)
	in.Fence.Token.NodeUID = large
	in.Fence.Token.MetaGroupUID = large
	in.Target.MetaGroupUID = large
	in.Fence.ClaimActionID = large
	in.GrantActionID = large
	if err := in.Validate(); err != nil {
		t.Fatal("预算夹具必须先满足领域形状", err)
	}
	out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in)
	if err != nil || out.Code != queue.ServiceFenceResourceLimit {
		t.Fatal("超长规范JSON未正常拒绝", out, err)
	}
	if caps, err := s.ServiceCapabilities(); err != nil || len(caps) != 0 {
		t.Fatal("授权预算拒绝仍写head", caps, err)
	}
	if fences, err := s.ServiceFences(); err != nil || len(fences) != 0 {
		t.Fatal("授权预算拒绝仍写marker", fences, err)
	}
}

func TestServiceCapabilityHeadLimitPreservesBothTables(t *testing.T) {
	s, _ := stateFixture(t)
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		meta, err := stateMeta(tx)
		if err != nil {
			return err
		}
		for i := 0; i < maxServiceCapabilityHeads; i++ {
			in := storageCapabilityInput()
			in.Fence.Token.NodeUID = fmt.Sprintf("n-%04d", i)
			in.Fence.ClaimActionID = fmt.Sprintf("claim-%d", i)
			in.GrantActionID = fmt.Sprintf("grant-%d", i)
			in.Fence.ClaimPosition.Index = 1000 + uint64(i)*2
			in.GrantPosition.Index = in.Fence.ClaimPosition.Index + 1
			at := queue.Position{Index: uint64(i + 2)}
			capability := queue.ServiceCapabilityRecord{Input: in, InstalledPosition: at}
			fence := queue.ServiceFenceRecord{Token: in.Fence.Token, ClaimActionID: in.Fence.ClaimActionID, ClaimPosition: in.Fence.ClaimPosition, InstalledPosition: at}
			key := []byte(in.Fence.Token.NodeUID)
			if err := statePut(tx, BucketServiceCapabilities, key, capability); err != nil {
				return err
			}
			if err := statePut(tx, BucketServiceFences, key, fence); err != nil {
				return err
			}
		}
		meta.AppliedIndex = maxServiceCapabilityHeads + 1
		meta.ServiceFences.Count = maxServiceCapabilityHeads
		meta.ServiceCapabilities.Count = maxServiceCapabilityHeads
		_, fs, _, err := serviceFenceRowsInTx(tx, meta, s.identity.Scope.ClusterUID, false)
		if err != nil {
			return err
		}
		meta.ServiceFences = fs
		_, cs, _, err := serviceCapabilityRowsInTx(tx, meta, s.identity, false)
		if err != nil {
			return err
		}
		meta.ServiceCapabilities = cs
		return statePut(tx, BucketMeta, metaKeyApplied, meta)
	}); err != nil {
		t.Fatal(err)
	}
	in := storageCapabilityInput()
	in.Fence.Token.NodeUID = "extra"
	if err := s.RebuildCommittedView(); err != nil {
		t.Fatal(err)
	}
	in.Fence.ClaimPosition.Index = 100000
	in.GrantPosition.Index = 100001
	out, err := s.ApplyServiceCapability(raftpb.Entry{Index: maxServiceCapabilityHeads + 2, Term: 1}, in)
	if err != nil || out.Code != queue.ServiceFenceResourceLimit {
		t.Fatal("第1025个head未正常拒绝", out, err)
	}
	if caps, err := s.ServiceCapabilities(); err != nil || len(caps) != maxServiceCapabilityHeads {
		t.Fatal(caps, err)
	}
	if fences, err := s.ServiceFences(); err != nil || len(fences) != maxServiceCapabilityHeads {
		t.Fatal(fences, err)
	}
}

func TestServiceCapabilityRowPreflightBoundsActualEncoding(t *testing.T) {
	for _, text := range []string{"", "node-ascii", "<>&\"\\\n\r\t\x00\u2028\u2029界🙂"} {
		in := storageCapabilityInput()
		in.Fence.Token.ClusterUID, in.Fence.Token.MetaGroupUID, in.Fence.Token.NodeUID = text, text, text
		in.Fence.ClaimActionID, in.GrantActionID = text, text
		in.Target.ClusterUID, in.Target.MetaGroupUID = text, text
		in.Target.QueueUID, in.Target.PartitionUID, in.Target.OwnerGroupUID = queue.QueueUID(text), queue.PartitionUID(text), queue.OwnerGroupUID(text)
		in.Fence.Token.Epoch, in.Target.LifecycleEpoch, in.Target.PlacementEpoch = ^uint64(0), ^uint64(0), ^uint64(0)
		in.Fence.ClaimPosition, in.GrantPosition = queue.Position{Index: ^uint64(0), Ordinal: ^uint32(0)}, queue.Position{Index: ^uint64(0), Ordinal: ^uint32(0)}
		for i := range in.Fence.Token.BootID {
			in.Fence.Token.BootID[i] = 255
		}
		for i := range in.Fence.Token.PublicKey {
			in.Fence.Token.PublicKey[i] = 255
			in.Target.PlacementDigest[i] = 255
		}
		// 最大编码形状并非可执行授权；独立核对固定数字/字节数组与JSON转义上界。
		record := queue.ServiceCapabilityRecord{Input: in, InstalledPosition: queue.Position{Index: ^uint64(0), Ordinal: ^uint32(0)}}
		encoded, err := encodeRow(record)
		if err != nil {
			t.Fatal(err)
		}
		bound := serviceCapabilityRowUpperBound(record)
		if uint64(len(encoded)+64) > bound {
			t.Fatalf("行上界低估实际编码与最坏checksum: actual=%d bound=%d", len(encoded), bound)
		}
		fence := queue.ServiceFenceRecord{Token: in.Fence.Token, ClaimActionID: in.Fence.ClaimActionID, ClaimPosition: in.Fence.ClaimPosition, InstalledPosition: record.InstalledPosition}
		fenceBytes, err := encodeRow(fence)
		if err != nil {
			t.Fatal(err)
		}
		if uint64(len(fenceBytes)+64) > bound {
			t.Fatal("共享围栏行未被预检上界覆盖")
		}
	}
}

func TestServiceCapabilityFloorChecksInactiveBindingOrder(t *testing.T) {
	in := storageCapabilityInput()
	capability := queue.ServiceCapabilityRecord{Input: in, InstalledPosition: queue.Position{Index: 20}}
	fence := queue.ServiceFenceRecord{Token: in.Fence.Token, ClaimActionID: "new-claim", ClaimPosition: queue.Position{Index: in.GrantPosition.Index + 1}, InstalledPosition: queue.Position{Index: 21}}
	fence.Token.Epoch++
	fence.Token.BootID[0]++
	if err := ValidateServiceCapabilityFloor(nil, []queue.ServiceCapabilityRecord{capability}, []queue.ServiceFenceRecord{fence}); err != nil {
		t.Fatal("合法较高围栏应允许保留失效能力", err)
	}
	for _, field := range []string{"claim", "installed"} {
		t.Run(field, func(t *testing.T) {
			bad := fence
			if field == "claim" {
				bad.ClaimPosition = in.Fence.ClaimPosition
			} else {
				bad.InstalledPosition = capability.InstalledPosition
			}
			if err := ValidateServiceCapabilityFloor(nil, []queue.ServiceCapabilityRecord{capability}, []queue.ServiceFenceRecord{bad}); err == nil {
				t.Fatal("较高epoch不能掩盖失效授权与围栏的来源次序矛盾")
			}
		})
	}
}

func TestServiceCapabilityRejectsFenceBeforeRecordedGrant(t *testing.T) {
	s, body := stateFixture(t)
	in := storageCapabilityInput()
	if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	higher := in.Fence
	higher.Token.Epoch++
	higher.Token.BootID[0]++
	higher.ClaimActionID = "later-epoch"
	higher.ClaimPosition = in.GrantPosition
	if out, err := s.ApplyServiceFence(raftpb.Entry{Index: 3, Term: 1}, higher); err != nil || out.Code != queue.ServiceFenceConflict {
		t.Fatal("较高代围栏不能先于已记录授权的Meta位置", out, err)
	}
	if out, err := s.ApplyCommand(raftpb.Entry{Index: 4, Term: 1}, statePublish(), body, storageExecution(in)); err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("拒绝矛盾围栏后原能力仍应可用", out, err)
	}
}

func TestServiceCapabilityCommitBoundaryKeepsAuthoritativeFacts(t *testing.T) {
	for _, point := range []Point{BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			injected := errors.New("服务授权提交边界故障")
			enabled := false
			s, err := OpenFreshState(filepath.Join(t.TempDir(), "state.db"), validIdentity(), func(p Point) error {
				if enabled && p == point {
					return injected
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			if err := s.ApplyGenesis(raftpb.Entry{Index: 1, Term: 1}, logcodec.Genesis{Scope: validIdentity().Scope, InitialPeers: validIdentity().InitialPeers}); err != nil {
				t.Fatal(err)
			}
			enabled = true
			in := storageCapabilityInput()
			out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in)
			if !errors.Is(err, injected) || out.Record != nil || out.Code != "" {
				t.Fatal("故障未保留或错误声称成功", out, err)
			}
			enabled = false
			meta, err := s.Meta()
			if err != nil {
				t.Fatal(err)
			}
			caps, err := s.ServiceCapabilities()
			if err != nil {
				t.Fatal(err)
			}
			fences, err := s.ServiceFences()
			if err != nil {
				t.Fatal(err)
			}
			if point == BeforeDBCommit {
				if meta.AppliedIndex != 1 || len(caps) != 0 || len(fences) != 0 {
					t.Fatal("提交前故障留下部分授权事实")
				}
				if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceApplied {
					t.Fatal(out, err)
				}
			} else {
				if meta.AppliedIndex != 2 || len(caps) != 1 || len(fences) != 1 {
					t.Fatal("提交后故障假装回滚授权事实")
				}
				if out, err := s.ApplyServiceCapability(raftpb.Entry{Index: 3, Term: 1}, in); err != nil || out.Code != queue.ServiceFenceAlreadyApplied || out.Record.InstalledPosition.Index != 2 {
					t.Fatal(out, err)
				}
			}
		})
	}
}

// 权限投影是受信测试输入；这里验证真实Gate输出经过固定v5后驱动实际Data事务，不冒充Meta目标quorum资格。
func TestDataGateExecutionFlowsThroughV5ToPersistentStorage(t *testing.T) {
	state, body := stateFixture(t)
	capability := storageCapabilityInput()
	capability.GrantPosition.Index = 1002
	target := capability.Target
	token := capability.Fence.Token
	claim := meta.ServiceClaim{ClusterUID: meta.ClusterUID(token.ClusterUID), MetaGroupUID: meta.MetaGroupUID(token.MetaGroupUID), Instance: meta.ServiceInstanceID{NodeUID: meta.NodeUID(token.NodeUID), ServiceEpoch: token.Epoch, BootID: token.BootID}, PublicKey: token.PublicKey, ActionID: meta.ActionID(capability.Fence.ClaimActionID), Position: capability.Fence.ClaimPosition}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	role := meta.RoleRecord{ID: "data-writer", Revision: 1, Grants: []meta.Grant{{Permission: meta.PermissionQueuePublish, Resource: meta.Resource{Kind: meta.ResourceQueue, ClusterUID: claim.ClusterUID, QueueUID: target.QueueUID}}}}
	credential := meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "writer", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	digest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	grant := meta.ServiceDataGrant{Claim: claim, ActionID: meta.ActionID(capability.GrantActionID), Position: capability.GrantPosition, SecurityEpoch: 1, SecurityDigest: digest, Targets: []queue.ServiceTarget{target}}
	grant.Digest, err = meta.ServiceDataGrantDigest(grant)
	if err != nil {
		t.Fatal(err)
	}
	identity := auth.InstanceIdentity{ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, Claim: claim, Use: meta.AuthorityData, Instance: claim.Instance, PublicKey: claim.PublicKey}
	now := time.Unix(100, 0)
	gate, err := auth.NewGate(identity, auth.DefaultLimits(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	request, err := gate.BeginProof([]queue.QueueUID{target.QueueUID})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := auth.Snapshot{Claim: claim, Use: meta.AuthorityData, ClusterUID: claim.ClusterUID, Security: meta.SecurityState{Initialized: true, Epoch: 1, Digest: digest}, Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role}, Instance: meta.ServiceInstanceRecord{ClusterUID: claim.ClusterUID, ID: claim.Instance, PublicKey: claim.PublicKey, RegisteredPosition: queue.Position{Index: 1001}}, ServiceSession: &meta.ServiceSessionRecord{ClusterUID: claim.ClusterUID, NodeUID: claim.Instance.NodeUID, Epoch: claim.Instance.ServiceEpoch, Instance: claim.Instance, PublicKey: claim.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: claim.ActionID, ClaimPosition: claim.Position}, Resources: []auth.AuthResource{{QueueUID: target.QueueUID, Found: true, LifecycleEpoch: target.LifecycleEpoch, Mode: queue.ModeActive, OwnerGroups: []queue.OwnerGroupUID{target.OwnerGroupUID}, Bindings: []auth.OwnerBinding{{PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID}}}}, DataGrant: &grant}
	if _, err = gate.Install(request, auth.AuthorityProof{Claim: claim, Use: meta.AuthorityData, RequestID: request.ID(), ClusterUID: claim.ClusterUID, MetaGroupUID: claim.MetaGroupUID, ReplicaID: 1, RunID: [16]byte{1}, ReadIndex: 1002, ObservedTerm: 1, CommitIndex: 1002, AppliedIndex: 1002, Snapshot: snapshot}); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(key.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	execution, err := gate.DataExecution(session, target)
	if err != nil {
		t.Fatal(err)
	}
	source := queue.DataExecutionSource{Service: &execution}
	command := statePublish()
	frame := logcodec.Frame{Kind: logcodec.KindCommand, Scope: validIdentity().Scope, Origin: logcodec.Origin{ReplicaID: 1, RunID: [16]byte{2}, Sequence: 1}, Command: &command, ExecutionSource: &source}
	encoded, err := logcodec.Encode(frame)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := logcodec.Decode(encoded)
	if err != nil || decoded.ExecutionSource == nil || decoded.ExecutionSource.Service == nil || *decoded.ExecutionSource.Service != execution {
		t.Fatal("v5没有保留真实Gate来源", err)
	}
	if installed, err := state.ApplyServiceCapability(raftpb.Entry{Index: 2, Term: 1}, capability); err != nil || installed.Code != queue.ServiceFenceApplied {
		t.Fatal(installed, err)
	}
	admission := auth.Admission{Scope: auth.ScopeData, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID, LifecycleEpoch: target.LifecycleEpoch, Operation: queue.CmdPublish}

	if err = gate.Admit(session, admission, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if out, err := state.ApplyCommand(raftpb.Entry{Index: 3, Term: 1}, *decoded.Command, body, *decoded.ExecutionSource); err != nil || out.Result.Code != queue.CodeApplied {
		t.Fatal("Gate来源没有进入实际Data事务", out, err)
	}
	higher := capability.Fence
	higher.Token.Epoch++
	higher.Token.BootID[0]++
	higher.ClaimActionID = "successor-claim"
	higher.ClaimPosition.Index = 2000
	if out, err := state.ApplyServiceFence(raftpb.Entry{Index: 4, Term: 1}, higher); err != nil || out.Code != queue.ServiceFenceApplied {
		t.Fatal(out, err)
	}
	if err = gate.CheckSession(session); err != nil {
		t.Fatal("本地Gate提前过期掩盖真实持久围栏", err)
	}
	command.Publish.Envelope.Metadata.MessageID = "must-not-write"
	if out, err := state.ApplyCommand(raftpb.Entry{Index: 5, Term: 1}, command, body, *decoded.ExecutionSource); err != nil || out.Result.Code != queue.CodeStaleFence {
		t.Fatal("高代持久marker未围栏旧Gate输出", out, err)
	}
	if err = state.db.View(func(tx *bbolt.Tx) error {
		for _, name := range []string{BucketTasks, BucketBodyRefs} {
			cursor := tx.Bucket([]byte(name)).Cursor()
			count := 0
			for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
				count++
			}
			if count != 1 {
				return fmt.Errorf("旧来源改变%s:%d", name, count)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
