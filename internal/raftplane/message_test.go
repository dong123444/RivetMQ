package raftplane

import (
	"bytes"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func TestMessagePrescanAndAppendSplit(t *testing.T) {
	entries := make([]raftpb.Entry, 260)
	for i := range entries {
		entries[i] = raftpb.Entry{Index: uint64(i + 2), Term: 1, Data: bytes.Repeat([]byte{'x'}, 128)}
	}
	m := raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 2, Index: 1, LogTerm: 1, Commit: 261, Entries: entries}
	parts, err := SplitAppend(m, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 2 || len(parts[0].Entries) != 256 || len(parts[1].Entries) != 4 {
		t.Fatalf("unexpected split sizes: %d / %d", len(parts[0].Entries), len(parts[1].Entries))
	}
	prevIndex, prevTerm := m.Index, m.LogTerm
	for _, part := range parts {
		if part.Type != raftpb.MsgApp || part.From != m.From || part.To != m.To || part.Commit != m.Commit || part.Index != prevIndex || part.LogTerm != prevTerm {
			t.Fatalf("append continuity lost: %+v", part)
		}
		last := part.Entries[len(part.Entries)-1]
		prevIndex, prevTerm = last.Index, last.Term
	}
	parts[0].Entries[0].Data[0] ^= 0xff
	if m.Entries[0].Data[0] == parts[0].Entries[0].Data[0] {
		t.Fatal("split output aliases source message")
	}
}

func TestMessagePrescanRejectsLocalAndNestedAmbiguity(t *testing.T) {
	for name, raw := range map[string][]byte{
		"responses":        {8, byte(raftpb.MsgAppResp), 114, 0},
		"duplicate term":   {8, byte(raftpb.MsgApp), 24, 1, 24, 1},
		"unknown entry":    {8, byte(raftpb.MsgApp), 58, 2, 40, 1},
		"proposal":         {8, byte(raftpb.MsgProp)},
		"storage snapshot": {8, byte(raftpb.MsgSnap), 72, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if err := PrescanRaftMessage(raw); err == nil {
				t.Fatal("unsafe protobuf wire accepted")
			}
		})
	}
}

// 日志命令有二进制头和摘要，Raft Data必须按opaque bytes透传。
func TestAppendSplitPreservesOpaqueBinaryEntryData(t *testing.T) {
	data := []byte{0xff, 0xfe, 0x80, 0, 1, 2}
	message := raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 2, Index: 1, LogTerm: 1, Term: 1, Commit: 2, Entries: []raftpb.Entry{{Index: 2, Term: 1, Data: data}}}
	parts, err := SplitAppend(message, 1<<20)
	if err != nil {
		t.Fatalf("合法二进制Raft日志无法分批: %v", err)
	}
	if len(parts) != 1 || !bytes.Equal(parts[0].Entries[0].Data, data) {
		t.Fatal("二进制entry内容被修改")
	}
	wire, err := parts[0].Marshal()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRaftMessage(wire, Header{From: 1, To: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Entries[0].Data, data) {
		t.Fatal("预检/Unmarshal未保留二进制内容")
	}
}
