package raftplane

import (
	"bytes"
	"testing"

	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestNetworkSnapshotSourceValidatesChunkEndSequenceAndTruncation(t *testing.T) {
	h := testHeader()
	file := storage.SnapshotFileID{Kind: storage.SnapshotFileState, ID: [16]byte{4}}
	chunk, err := encodeTypedRecord(recordSnapshotChunk, h, storage.SnapshotChunk{File: file, Offset: 0, Sequence: 1}, 3, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	stream := append(append([]byte(nil), chunk...), []byte("abc")...)
	end, err := encodeTypedRecord(recordSnapshotEnd, h, uint64(2), 0, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	stream = append(stream, end...)
	source := &networkSnapshotSource{reader: bytes.NewReader(stream), limits: DefaultLimits(), initial: h}
	got, err := source.Next(t.Context())
	if err != nil || got.File != file || got.Offset != 0 || got.Sequence != 1 || !bytes.Equal(got.Data, []byte("abc")) {
		t.Fatalf("invalid chunk: %+v, %v", got, err)
	}
	got, err = source.Next(t.Context())
	if err != nil || !got.End || got.Sequence != 2 {
		t.Fatalf("invalid END: %+v, %v", got, err)
	}

	badSeq, err := encodeTypedRecord(recordSnapshotChunk, h, storage.SnapshotChunk{File: file, Sequence: 2}, 1, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	source = &networkSnapshotSource{reader: bytes.NewReader(append(badSeq, 'x')), limits: DefaultLimits(), initial: h}
	if _, err = source.Next(t.Context()); err == nil {
		t.Fatal("out-of-order chunk accepted")
	}

	truncated, err := encodeTypedRecord(recordSnapshotChunk, h, storage.SnapshotChunk{File: file, Sequence: 1}, 4, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	source = &networkSnapshotSource{reader: bytes.NewReader(append(truncated, 'x')), limits: DefaultLimits(), initial: h}
	if _, err = source.Next(t.Context()); err == nil {
		t.Fatal("truncated chunk accepted")
	}
}
