package dataquery

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestValidateAcceptsLegalGenerationZeroTask(t *testing.T) {
	q := Query{Kind: KindTask, Consistency: ConsistencyLinearizable, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 2}}}
	if err := q.Validate(); err != nil {
		t.Fatalf("generation=0 的合法单条查询被拒绝：%v", err)
	}
}

func TestCursorIsBoundToActualBinding(t *testing.T) {
	q := Query{Kind: KindTerminal, Consistency: ConsistencyEventual, Limit: 5}
	position := CursorPosition{Sequence: 9}
	first := Binding{ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "partition-a", OwnerGroupUID: "owner-a"}
	second := first
	second.QueueUID = "queue-b"
	cursor, err := EncodeCursor(first, q, position)
	if err != nil {
		t.Fatalf("编码合法cursor失败：%v", err)
	}
	if _, err := DecodeCursor(second, Query{Kind: q.Kind, Consistency: q.Consistency, Limit: 1, Cursor: cursor}); err == nil {
		t.Fatal("跨Queue绑定的cursor被接受")
	}
}

func TestAllQueryKindsRejectFieldsFromOtherBranches(t *testing.T) {
	entryID := queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 2}}
	deliveryHash := queue.TokenHash{1}
	valid := []Query{
		{Kind: KindTask, Consistency: ConsistencyEventual, EntryID: entryID},
		{Kind: KindMessageIDs, Consistency: ConsistencyEventual, MessageID: "m", Limit: 1},
		{Kind: KindTerminal, Consistency: ConsistencyLinearizable, Limit: 1},
		{Kind: KindAudit, Consistency: ConsistencyEventual, Limit: 1},
		{Kind: KindAdminAction, Consistency: ConsistencyLinearizable, ActionID: "a"},
		{Kind: KindDeliveryStatus, Consistency: ConsistencyLinearizable, EntryID: entryID, deliveryHash: deliveryHash, hasDeliveryHash: true},
	}
	for _, query := range valid {
		if err := query.Validate(); err != nil {
			t.Fatalf("合法查询类型%d被拒绝：%v", query.Kind, err)
		}
		invalid := query
		switch query.Kind {
		case KindTask, KindAdminAction:
			invalid.Limit = 1
		case KindMessageIDs:
			invalid.AfterSequence = 1
		case KindTerminal, KindAudit:
			invalid.EntryID = entryID
		case KindDeliveryStatus:
			invalid.MessageID = "foreign-branch"
		}
		if err := invalid.Validate(); err == nil {
			t.Fatalf("查询类型%d接受了其他分支字段", query.Kind)
		}
	}
	for _, query := range []Query{
		{Kind: KindTask, Consistency: ConsistencyEventual, EntryID: entryID, Limit: 1},
		{Kind: KindMessageIDs, Consistency: ConsistencyEventual, MessageID: "m", Limit: 0},
		{Kind: KindTerminal, Consistency: ConsistencyEventual, Limit: 33},
		{Kind: KindDeliveryStatus, Consistency: ConsistencyEventual, EntryID: entryID, hasDeliveryHash: true},
	} {
		if err := query.Validate(); err == nil {
			t.Fatalf("非法联合查询被接受：%#v", query)
		}
	}
	if err := (Query{Kind: KindMessageIDs, Consistency: ConsistencyEventual, MessageID: "m", Limit: 1, Cursor: bytes.Repeat([]byte{'x'}, 513)}).Validate(); err == nil {
		t.Fatal("513字节cursor被接受")
	}
	if err := (Query{Kind: KindTerminal, Consistency: ConsistencyEventual, Limit: 1, Cursor: bytes.Repeat([]byte{'x'}, 512)}).Validate(); err != nil {
		t.Fatalf("512字节cursor边界被拒绝：%v", err)
	}
}

func TestCursorRoundTripBindsFiltersAndAllowsLimitReduction(t *testing.T) {
	binding := Binding{ClusterUID: "cluster-a", QueueUID: "queue-a", PartitionUID: "partition-a", OwnerGroupUID: "owner-a"}
	messageQuery := Query{Kind: KindMessageIDs, Consistency: ConsistencyEventual, MessageID: "message-a", Limit: 32}
	messagePosition := CursorPosition{EntryPosition: queue.Position{Index: 17, Ordinal: 3}}
	cursor, err := EncodeCursor(binding, messageQuery, messagePosition)
	if err != nil {
		t.Fatal(err)
	}
	messageQuery.Limit = 1
	messageQuery.Cursor = cursor
	got, err := DecodeCursor(binding, messageQuery)
	if err != nil || got != messagePosition {
		t.Fatalf("同绑定cursor往返失败：got=%#v err=%v", got, err)
	}
	for name, changed := range map[string]Query{
		"kind":        {Kind: KindAudit, Consistency: messageQuery.Consistency, Limit: 1, Cursor: cursor},
		"consistency": {Kind: messageQuery.Kind, Consistency: ConsistencyLinearizable, MessageID: messageQuery.MessageID, Limit: 1, Cursor: cursor},
		"message id":  {Kind: messageQuery.Kind, Consistency: messageQuery.Consistency, MessageID: "message-b", Limit: 1, Cursor: cursor},
	} {
		if _, err := DecodeCursor(binding, changed); err == nil {
			t.Fatalf("cursor未绑定%s", name)
		}
	}
	if _, err := DecodeCursor(binding, Query{Kind: messageQuery.Kind, Consistency: messageQuery.Consistency, MessageID: messageQuery.MessageID, Limit: 1, Cursor: append(append([]byte{}, cursor...), '=')}); err == nil {
		t.Fatal("带填充符的非规范base64url cursor被接受")
	}
	if _, err := DecodeCursor(binding, Query{Kind: KindTask, Consistency: ConsistencyEventual, EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 1}}}); err == nil {
		t.Fatal("不支持cursor的Task查询被接受")
	}
	streamQuery := Query{Kind: KindTerminal, Consistency: ConsistencyLinearizable, AfterSequence: 4, Limit: 8}
	streamCursor, err := EncodeCursor(binding, streamQuery, CursorPosition{Sequence: 29})
	if err != nil {
		t.Fatal(err)
	}
	streamQuery.Limit = 2
	streamQuery.Cursor = streamCursor
	streamPosition, err := DecodeCursor(binding, streamQuery)
	if err != nil || streamPosition.Sequence != 29 {
		t.Fatalf("流cursor往返或limit收紧失败：got=%#v err=%v", streamPosition, err)
	}
	streamQuery.AfterSequence++
	if _, err := DecodeCursor(binding, streamQuery); err == nil {
		t.Fatal("流cursor未绑定after_sequence过滤条件")
	}
}

func TestDataQueryEntryIDBoundaries(t *testing.T) {
	validPartition := queue.PartitionUID(strings.Repeat("p", 128))
	validID := queue.EntryID{PartitionUID: validPartition, Position: queue.Position{Index: 1}}
	taskQuery := Query{Kind: KindTask, Consistency: ConsistencyEventual, EntryID: validID}
	if err := taskQuery.Validate(); err != nil {
		t.Fatalf("128字节分区UID的Task查询被拒绝：%v", err)
	}
	deliveryRequest, err := NewDeliveryRequest(validID, 0, bytes.Repeat([]byte{7}, 32))
	if err != nil || deliveryRequest.Validate() != nil {
		t.Fatalf("128字节分区UID的DeliveryRequest被拒绝：%v", err)
	}
	deliveryQuery := deliveryRequest.Query()
	if err := deliveryQuery.Validate(); err != nil {
		t.Fatalf("128字节分区UID的Delivery Query被拒绝：%v", err)
	}

	for name, partition := range map[string]queue.PartitionUID{
		"129 bytes":     queue.PartitionUID(strings.Repeat("p", 129)),
		"invalid UTF-8": queue.PartitionUID(string([]byte{0xff})),
	} {
		id := queue.EntryID{PartitionUID: partition, Position: queue.Position{Index: 1}}
		if err := (Query{Kind: KindTask, Consistency: ConsistencyEventual, EntryID: id}).Validate(); err == nil {
			t.Errorf("Task查询接受了%s分区UID", name)
		}
		if _, err := NewDeliveryRequest(id, 0, bytes.Repeat([]byte{7}, 32)); err == nil {
			t.Errorf("NewDeliveryRequest接受了%s分区UID", name)
		}
		if err := (DeliveryRequest{entryID: id}).Validate(); err == nil {
			t.Errorf("DeliveryRequest.Validate接受了%s分区UID", name)
		}
		query := Query{Kind: KindDeliveryStatus, Consistency: ConsistencyLinearizable, EntryID: id, hasDeliveryHash: true}
		if err := query.Validate(); err == nil {
			t.Errorf("Delivery Query接受了%s分区UID", name)
		}
	}
}
