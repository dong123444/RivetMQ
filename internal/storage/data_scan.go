package storage

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

func dataQueryMessagePage(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, binding dataquery.Binding, q dataquery.Query, cursor dataquery.CursorPosition, meta StateMeta) (dataquery.Value, error) {
	prefix := make([]byte, 2+len(q.MessageID))
	binary.BigEndian.PutUint16(prefix[:2], uint16(len(q.MessageID)))
	copy(prefix[2:], q.MessageID)
	startKey := bytes.Clone(prefix)
	if cursor.EntryPosition.Index != 0 {
		entryKey, err := keyEntry(queue.EntryID{PartitionUID: view.identity.Scope.PartitionUID, Position: cursor.EntryPosition})
		if err != nil {
			return dataquery.Value{}, dataQueryCorrupt(err)
		}
		startKey = append(startKey, entryKey...)
	}
	bucket := tx.Bucket([]byte(BucketMessage))
	if bucket == nil {
		return dataquery.Value{}, dataQueryCorrupt(errors.New("缺少 Message 索引 bucket"))
	}
	c := bucket.Cursor()
	var key, raw []byte
	if cursor.EntryPosition.Index == 0 {
		key, raw = c.Seek(prefix)
	} else {
		key, raw = c.Seek(startKey)
	}
	messages := make([]dataquery.TaskSummary, 0, q.Limit+1)
	for ; key != nil && bytes.HasPrefix(key, prefix); key, raw = c.Next() {
		if cursor.EntryPosition.Index != 0 && bytes.Compare(key, startKey) <= 0 {
			continue
		}
		if err := budget.cursorRow(BucketMessage, key, raw); err != nil {
			return dataquery.Value{}, err
		}
		id, err := decodeRow[queue.EntryID](raw)
		if err != nil || id.Validate() != nil || id.PartitionUID != view.identity.Scope.PartitionUID {
			return dataquery.Value{}, dataQueryCorrupt(errors.Join(err, errors.New("Message 索引 EntryID 无效或跨分区")))
		}
		task, found, err := dataQueryTask(tx, view, budget, id, meta)
		if err != nil {
			return dataquery.Value{}, err
		}
		if !found {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("Message 索引指向缺失任务"))
		}
		if task.Metadata.MessageID != q.MessageID {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("Message 索引前缀与任务完整 MessageID 不一致"))
		}
		keys, err := taskIndexKeys(task)
		if err != nil || !bytes.Equal(keys[BucketMessage], key) {
			return dataquery.Value{}, dataQueryCorrupt(errors.Join(err, errors.New("Message 索引键与任务不匹配")))
		}
		messages = append(messages, dataquery.ProjectTask(task))
		if len(messages) == int(q.Limit)+1 {
			break
		}
	}
	if err := view.Err(); err != nil {
		return dataquery.Value{}, dataQueryCorrupt(err)
	}
	hasMore := len(messages) > int(q.Limit)
	if hasMore {
		messages = messages[:q.Limit]
	}
	page := dataquery.Page{HasMore: hasMore}
	if hasMore {
		if len(messages) == 0 {
			return dataquery.Value{}, dataQueryCorrupt(errors.New("Message 分页没有可推进的位置"))
		}
		cursor, err := dataquery.EncodeCursor(binding, q, dataquery.CursorPosition{EntryPosition: messages[len(messages)-1].EntryID.Position})
		if err != nil {
			return dataquery.Value{}, dataQueryCorrupt(err)
		}
		page.Cursor = cursor
	}
	return dataquery.Value{Outcome: dataquery.OutcomeOK, Messages: messages, Page: page}, nil
}

func dataQueryStreamPage(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, binding dataquery.Binding, q dataquery.Query, cursor dataquery.CursorPosition, meta StateMeta, retention queue.RetentionState) (dataquery.Value, error) {
	stream := retention.Terminal
	if q.Kind == dataquery.KindAudit {
		stream = retention.Audit
	}
	page := dataquery.Page{LastSequence: stream.LastSequence, PrunedThrough: stream.PrunedThrough, PrunedAt: stream.PrunedAt}
	start := q.AfterSequence
	if cursor.Sequence > start {
		start = cursor.Sequence
	}
	if start < stream.PrunedThrough {
		return dataquery.Value{Outcome: dataquery.OutcomeResultNotRetained, Page: page}, nil
	}
	if start >= stream.LastSequence {
		return dataquery.Value{Outcome: dataquery.OutcomeOK, Page: page}, nil
	}
	remaining := uint64(stream.LastSequence - start)
	count := uint64(q.Limit) + 1
	if remaining < count {
		count = remaining
	}
	sequences := make([]queue.RetentionSequence, 0, count)
	terminals := make([]dataquery.TerminalSummary, 0, count)
	audits := make([]dataquery.AuditSummary, 0, count)
	for offset := uint64(0); offset < count; offset++ {
		sequence := queue.RetentionSequence(uint64(start) + offset + 1)
		if q.Kind == dataquery.KindTerminal {
			value, err := dataQueryTerminalAt(tx, view, budget, sequence, meta)
			if err != nil {
				return dataquery.Value{}, err
			}
			terminals = append(terminals, value)
		} else {
			value, err := dataQueryAuditAt(view, budget, sequence, meta)
			if err != nil {
				return dataquery.Value{}, err
			}
			audits = append(audits, value)
		}
		sequences = append(sequences, sequence)
	}
	if err := view.Err(); err != nil {
		return dataquery.Value{}, dataQueryCorrupt(err)
	}
	page.HasMore = len(sequences) > int(q.Limit)
	if page.HasMore {
		sequences = sequences[:q.Limit]
		var encodeErr error
		if q.Kind == dataquery.KindTerminal {
			terminals = terminals[:q.Limit]
			page.Cursor, encodeErr = dataquery.EncodeCursor(binding, q, dataquery.CursorPosition{Sequence: terminals[len(terminals)-1].Sequence})
		} else {
			audits = audits[:q.Limit]
			page.Cursor, encodeErr = dataquery.EncodeCursor(binding, q, dataquery.CursorPosition{Sequence: audits[len(audits)-1].Sequence})
		}
		if encodeErr != nil {
			return dataquery.Value{}, dataQueryCorrupt(encodeErr)
		}
	}
	if q.Kind == dataquery.KindTerminal {
		return dataquery.Value{Outcome: dataquery.OutcomeOK, Terminals: terminals, Page: page}, nil
	}
	return dataquery.Value{Outcome: dataquery.OutcomeOK, Audits: audits, Page: page}, nil
}

func dataQueryTerminalAt(tx *bbolt.Tx, view *txView, budget *dataQueryBudget, sequence queue.RetentionSequence, meta StateMeta) (dataquery.TerminalSummary, error) {
	key := keySequence(uint64(sequence))
	raw, err := budget.row(BucketTerminal, key)
	if err != nil {
		return dataquery.TerminalSummary{}, err
	}
	if raw == nil {
		return dataquery.TerminalSummary{}, dataQueryCorrupt(errors.New("稠密 Terminal 流缺少记录"))
	}
	record, err := decodeRow[queue.TerminalReceipt](raw)
	if err != nil || record.Sequence != sequence || record.SourcePosition.Index > meta.AppliedIndex {
		return dataquery.TerminalSummary{}, dataQueryCorrupt(errors.Join(err, errors.New("Terminal 记录键或来源位置不匹配")))
	}
	if _, found, err := dataQueryTask(tx, view, budget, record.EntryID, meta); err != nil {
		return dataquery.TerminalSummary{}, err
	} else if !found {
		return dataquery.TerminalSummary{}, dataQueryCorrupt(errors.New("Terminal 记录指向缺失任务"))
	}
	checked, status, err := queue.LookupTerminal(view, sequence)
	if err != nil || view.Err() != nil {
		return dataquery.TerminalSummary{}, dataQueryCorrupt(errors.Join(err, view.Err()))
	}
	if status != queue.LookupFound || checked != record {
		return dataquery.TerminalSummary{}, dataQueryCorrupt(errors.New("Terminal 记录关联校验失败"))
	}
	return dataquery.ProjectTerminal(checked), nil
}

func dataQueryAuditAt(view *txView, budget *dataQueryBudget, sequence queue.RetentionSequence, meta StateMeta) (dataquery.AuditSummary, error) {
	key := keySequence(uint64(sequence))
	raw, err := budget.row(BucketAudit, key)
	if err != nil {
		return dataquery.AuditSummary{}, err
	}
	if raw == nil {
		return dataquery.AuditSummary{}, dataQueryCorrupt(errors.New("稠密 Audit 流缺少记录"))
	}
	record, err := decodeRow[queue.AuditRecord](raw)
	if err != nil || record.Sequence != sequence || record.ID.Position.Index > meta.AppliedIndex || record.Result.AppliedPosition.Index > meta.AppliedIndex {
		return dataquery.AuditSummary{}, dataQueryCorrupt(errors.Join(err, errors.New("Audit 记录键或来源位置不匹配")))
	}
	checked, status, err := queue.LookupAudit(view, sequence)
	if err != nil || view.Err() != nil {
		return dataquery.AuditSummary{}, dataQueryCorrupt(errors.Join(err, view.Err()))
	}
	if status != queue.LookupFound || checked != record {
		return dataquery.AuditSummary{}, dataQueryCorrupt(errors.New("Audit 记录关联校验失败"))
	}
	return dataquery.ProjectAudit(checked), nil
}
