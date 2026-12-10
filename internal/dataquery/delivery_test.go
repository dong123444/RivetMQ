package dataquery

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestDeliveryRequestRequiresExactly32RawBytes(t *testing.T) {
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 2}}
	for _, size := range []int{31, 32, 33} {
		_, err := NewDeliveryRequest(id, 0, bytes.Repeat([]byte{7}, size))
		if size == 32 && err != nil {
			t.Fatalf("恰32字节的合法能力token被拒绝：%v", err)
		}
		if size != 32 && err == nil {
			t.Fatalf("长度%d的token被接受", size)
		}
	}
}

func TestDeliveryRequestHashesCopiedRawToken(t *testing.T) {
	input := bytes.Repeat([]byte{0x5a}, 32)
	id := queue.EntryID{PartitionUID: "partition-a", Position: queue.Position{Index: 4, Ordinal: 2}}
	request, err := NewDeliveryRequest(id, 0, input)
	if err != nil {
		t.Fatal(err)
	}
	input[0] ^= 0xff
	if request.rawToken[0] != 0x5a {
		t.Fatal("DeliveryRequest与调用方raw token共享内存")
	}
	query := request.Query()
	oracle := sha256.Sum256(bytes.Repeat([]byte{0x5a}, 32))
	if query.Kind != KindDeliveryStatus || query.Consistency != ConsistencyLinearizable || query.EntryID != id || query.Generation != 0 {
		t.Fatalf("Query字段不符合固定能力合同：%#v", query)
	}
	got, ok := query.TokenHash()
	if !ok || got != queue.TokenHash(oracle) {
		t.Fatalf("token摘要与独立SHA-256 oracle不一致：got=%x ok=%v", got, ok)
	}
}

func TestDeliveryQueryHasLinearCapabilityAndMatchesOnlyItsToken(t *testing.T) {
	raw := bytes.Repeat([]byte{7}, 32)
	id := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 2}}
	hash := sha256.Sum256(raw)
	q := Query{Kind: KindDeliveryStatus, Consistency: ConsistencyLinearizable, EntryID: id, deliveryHash: queue.TokenHash(hash), hasDeliveryHash: true}
	if q.Kind != KindDeliveryStatus || q.Consistency != ConsistencyLinearizable {
		t.Fatalf("能力请求未固定为线性Delivery查询：%#v", q)
	}
	active := &queue.TaskRecord{ID: q.EntryID, Generation: 0, State: queue.StateLeased, HasActiveToken: true, ActiveTokenHash: queue.TokenHash(hash), DeliveryCount: 2, LeaseRevision: 4}
	gotActive := ProjectDelivery(q, active, nil, nil, nil)
	if gotActive.State != DeliveryActive || gotActive.DeliveryCount != active.DeliveryCount {
		t.Fatalf("活动token未投影为ACTIVE：%#v", gotActive)
	}
	wrong := q
	wrong.deliveryHash[0] ^= 0xff
	gotWrong := ProjectDelivery(wrong, active, nil, nil, nil)
	missing := ProjectDelivery(q, nil, nil, nil, nil)
	if gotWrong.State != DeliveryInactiveOrResultNotRetained || gotWrong != missing {
		t.Fatalf("错误token与缺失任务投影不同：错误token=%#v 缺失=%#v", gotWrong, missing)
	}
}

func TestDeliveryReceiptsRequireMatchingEntryGenerationAndToken(t *testing.T) {
	raw := bytes.Repeat([]byte{0x37}, 32)
	request, err := NewDeliveryRequest(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 8}}, 2, raw)
	if err != nil {
		t.Fatal(err)
	}
	query := request.Query()
	hash, _ := query.TokenHash()
	task := &queue.TaskRecord{ID: query.EntryID, Generation: query.Generation, State: queue.StateLeased, HasActiveToken: true, ActiveTokenHash: hash}
	renew := &queue.RenewReceipt{EntryID: query.EntryID, Generation: query.Generation, TokenHash: hash, FromRevision: 2, ToRevision: 3, Duration: 5 * time.Second, FirstResult: queue.Result{Code: queue.CodeApplied, LeaseRevision: 3}}
	completion := &queue.CompletionReceipt{EntryID: query.EntryID, Generation: query.Generation, TokenHash: hash, FirstResult: queue.Result{Code: queue.CodeApplied, Generation: 2}}
	disposition := &queue.DispositionReceipt{EntryID: query.EntryID, Generation: query.Generation, TokenHash: hash, FromRevision: 3, Kind: queue.CmdRetryableNACK, FirstResult: queue.Result{Code: queue.CodeApplied, RetryGeneration: 4}}
	view := ProjectDelivery(query, task, renew, completion, disposition)
	if view.State != DeliveryActive || view.Receipts.Renew == nil || view.Receipts.Completion == nil || view.Receipts.Disposition == nil {
		t.Fatalf("同EntryID/generation/token的首回执未投影：%#v", view)
	}
	wrongEntry := *renew
	wrongEntry.EntryID.Position.Index++
	wrongGeneration := *completion
	wrongGeneration.Generation++
	wrongToken := *disposition
	wrongToken.TokenHash[0] ^= 1
	wrongKind := *disposition
	wrongKind.Kind = queue.CmdExpire
	filtered := ProjectDelivery(query, task, &wrongEntry, &wrongGeneration, &wrongToken)
	if filtered.Receipts.Renew != nil || filtered.Receipts.Completion != nil || filtered.Receipts.Disposition != nil {
		t.Fatalf("不匹配的回执被投影：%#v", filtered)
	}
	filtered = ProjectDelivery(query, task, nil, nil, &wrongKind)
	if filtered.Receipts.Disposition != nil {
		t.Fatalf("未知disposition类型被投影：%#v", filtered.Receipts.Disposition)
	}
}

func TestHistoricalRenewDoesNotGrantCurrentDelivery(t *testing.T) {
	raw := bytes.Repeat([]byte{0x29}, 32)
	request, err := NewDeliveryRequest(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 9}}, 1, raw)
	if err != nil {
		t.Fatal(err)
	}
	query := request.Query()
	hash, _ := query.TokenHash()
	task := &queue.TaskRecord{ID: query.EntryID, Generation: query.Generation, State: queue.StateAvailable}
	renew := &queue.RenewReceipt{EntryID: query.EntryID, Generation: query.Generation, TokenHash: hash, FromRevision: 1, ToRevision: 2, Duration: time.Hour}
	view := ProjectDelivery(query, task, renew, nil, nil)
	if view.State != DeliveryInactiveOrResultNotRetained || view.LeaseRevision != 0 || view.LeaseDuration != 0 || view.DeliveryCount != 0 || view.Receipts.Renew == nil {
		t.Fatalf("历史Renew错误改变当前资格或丢失匹配回执：%#v", view)
	}
}

func TestLateACKProjectionOmitsCurrentLeaseFields(t *testing.T) {
	raw := bytes.Repeat([]byte{0x44}, 32)
	request, err := NewDeliveryRequest(queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 10}}, 0, raw)
	if err != nil {
		t.Fatal(err)
	}
	query := request.Query()
	hash, _ := query.TokenHash()
	task := &queue.TaskRecord{ID: query.EntryID, Generation: query.Generation, State: queue.StateRetryPending, HasLateAckToken: true, LateAckTokenHash: hash, DeliveryCount: 7, LeaseRevision: 11, LeaseDuration: time.Hour}
	view := ProjectDelivery(query, task, nil, nil, nil)
	if view.State != DeliveryLateACKAllowed || view.LeaseRevision != 0 || view.LeaseDuration != 0 || view.DeliveryCount != 0 {
		t.Fatalf("late ACK结果泄露了当前lease字段：%#v", view)
	}
}
