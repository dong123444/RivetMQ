package raftplane

import (
	"errors"
	"math"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

const maxEntryData = 8<<20 + 46

func cloneMessage(m raftpb.Message) raftpb.Message {
	clone := m
	clone.Entries = append([]raftpb.Entry(nil), m.Entries...)
	for i := range clone.Entries {
		clone.Entries[i].Data = append([]byte(nil), m.Entries[i].Data...)
	}
	clone.Context = append([]byte(nil), m.Context...)
	return clone
}

func allowedRaftType(t raftpb.MessageType) bool {
	switch t {
	case raftpb.MsgApp, raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp, raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
		return true
	}
	return false
}

func scanEntry(data []byte) error {
	seen := uint8(0)
	for len(data) > 0 {
		n, typ, k := protowire.ConsumeTag(data)
		if k < 0 || n < 1 || n > 4 {
			return errors.New("Entry包含非法或未知protobuf字段")
		}
		data = data[k:]
		bit := uint8(1) << uint(n-1)
		if seen&bit != 0 {
			return errors.New("Entry出现重复单值字段")
		}
		seen |= bit
		if n == 4 {
			if typ != protowire.BytesType {
				return errors.New("Entry.Data wire type无效")
			}
			value, k := protowire.ConsumeBytes(data)
			if k < 0 {
				return errors.New("Entry.Data protobuf截断")
			}
			if len(value) > maxEntryData {
				return errors.New("Entry.Data超过8MiB+46上限")
			}
			data = data[k:]
			continue
		}
		if typ != protowire.VarintType {
			return errors.New("Entry标量wire type无效")
		}
		_, k = protowire.ConsumeVarint(data)
		if k < 0 {
			return errors.New("Entry protobuf截断")
		}
		data = data[k:]
	}
	return nil
}

// PrescanRaftMessage在raftpb.Unmarshal前拒绝未知、重复或超限字段。
func PrescanRaftMessage(data []byte) error {
	if len(data) == 0 || len(data) > 16<<20 {
		return errors.New("Raft protobuf长度无效")
	}
	seen := uint16(0)
	entryCount := 0
	contextBytes := 0
	var messageType uint64
	for len(data) > 0 {
		n, typ, k := protowire.ConsumeTag(data)
		if k < 0 || n < 1 || n > 13 {
			return errors.New("Message包含非法或未知protobuf字段")
		}
		data = data[k:]
		bit := uint16(1) << uint(n-1)
		if n == 7 {
			entryCount++
			if entryCount > 256 {
				return errors.New("Raft entries超过256")
			}
		} else if seen&bit != 0 {
			return errors.New("Message出现重复单值字段")
		}
		seen |= bit
		if n == 9 {
			return errors.New("普通Raft记录禁止Snapshot字段")
		}
		if n == 7 || n == 12 {
			if typ != protowire.BytesType {
				return errors.New("Message bytes wire type无效")
			}
			value, k := protowire.ConsumeBytes(data)
			if k < 0 {
				return errors.New("Message bytes protobuf截断")
			}
			data = data[k:]
			if n == 7 {
				if err := scanEntry(value); err != nil {
					return err
				}
			} else {
				contextBytes = len(value)
				if contextBytes > 64 {
					return errors.New("Raft context超过64字节")
				}
			}
			continue
		}
		if typ != protowire.VarintType {
			return errors.New("Message标量wire type无效")
		}
		value, k := protowire.ConsumeVarint(data)
		if k < 0 {
			return errors.New("Message protobuf截断")
		}
		data = data[k:]
		if n == 1 {
			messageType = value
		}
	}
	if !allowedRaftType(raftpb.MessageType(messageType)) {
		return errors.New("该Raft消息类型禁止经网络传输")
	}
	return nil
}

func DecodeRaftMessage(data []byte, header Header) (raftpb.Message, error) {
	if err := PrescanRaftMessage(data); err != nil {
		return raftpb.Message{}, err
	}
	var m raftpb.Message
	if err := m.Unmarshal(data); err != nil {
		return raftpb.Message{}, err
	}
	if err := validateMessageObject(m, DefaultLimits().MaxRecordBytes, false); err != nil {
		return raftpb.Message{}, err
	}
	if m.From != header.From || m.To != header.To {
		return raftpb.Message{}, errors.New("Raft消息from/to与header不匹配")
	}
	if uint64(m.Size()) > DefaultLimits().MaxRecordBytes {
		return raftpb.Message{}, errors.New("Raft消息超过记录上限")
	}
	return m, nil
}

// SplitAppend把大于单记录预算的合法App切成连续有界片段。
func SplitAppend(message raftpb.Message, maxBytes uint64) ([]raftpb.Message, error) {
	views, err := splitAppendViews(message, maxBytes)
	if err != nil {
		return nil, err
	}
	result := make([]raftpb.Message, len(views))
	for i := range views {
		result[i] = cloneMessage(views[i])
	}
	return result, nil
}

func splitAppendViews(message raftpb.Message, maxBytes uint64) ([]raftpb.Message, error) {
	if message.Type != raftpb.MsgApp || len(message.Entries) == 0 || maxBytes == 0 {
		return nil, errors.New("只支持带entries的MsgApp拆分")
	}
	result := make([]raftpb.Message, 0, (len(message.Entries)+1)/2)
	prevIndex, prevTerm := message.Index, message.LogTerm
	for _, entry := range message.Entries {
		if prevIndex == math.MaxUint64 || entry.Index != prevIndex+1 || entry.Term == 0 {
			return nil, errors.New("MsgApp entries不连续或term非法")
		}
		prevIndex = entry.Index
	}
	prevIndex, prevTerm = message.Index, message.LogTerm
	for start := 0; start < len(message.Entries); {
		part := message
		part.Index, part.LogTerm = prevIndex, prevTerm
		part.Entries = message.Entries[start:start]
		end := start
		for end < len(message.Entries) && end-start < 256 {
			entry := message.Entries[end]
			if len(entry.Data) > maxEntryData {
				return nil, errors.New("单条Raft entry超过8MiB+46")
			}
			candidate := part
			candidate.Entries = message.Entries[start : end+1]
			if uint64(candidate.Size()) > maxBytes {
				if end == start {
					return nil, errors.New("单条Raft entry超过record预算")
				}
				break
			}
			part = candidate
			end++
		}
		if end == start {
			return nil, errors.New("Raft App无法形成有界片段")
		}
		result = append(result, part)
		last := message.Entries[end-1]
		if last.Index == math.MaxUint64 {
			return nil, errors.New("Raft entry index溢出")
		}
		prevIndex, prevTerm = last.Index, last.Term
		start = end
	}
	return result, nil
}

func validateMessageObject(message raftpb.Message, maxBytes uint64, allowLargeApp bool) error {
	if !allowedRaftType(message.Type) || message.Snapshot != nil || len(message.Responses) != 0 || len(message.Context) > 64 {
		return errors.New("Raft消息包含禁止或超限字段")
	}
	if message.Type != raftpb.MsgApp && len(message.Entries) != 0 {
		return errors.New("非MsgApp消息包含entries")
	}
	if len(message.Entries) > int(maxBytes/2)+1 {
		return errors.New("Raft entries数量远超有界记录容量")
	}
	if len(message.Entries) > 256 && !allowLargeApp {
		return errors.New("Raft entries超过256")
	}
	prevIndex := message.Index
	for _, entry := range message.Entries {
		if len(entry.Data) > maxEntryData || entry.Type < raftpb.EntryNormal || entry.Type > raftpb.EntryConfChangeV2 {
			return errors.New("Raft entry类型或data无效")
		}
		if message.Type == raftpb.MsgApp {
			if prevIndex == math.MaxUint64 || entry.Index != prevIndex+1 || entry.Term == 0 {
				return errors.New("MsgApp entries位置/term不连续")
			}
			prevIndex = entry.Index
		}
	}
	if uint64(message.Size()) > maxBytes && !(allowLargeApp && message.Type == raftpb.MsgApp) {
		return errors.New("Raft消息超过硬上限")
	}
	return nil
}
