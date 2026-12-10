package raftplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type snapshotStart struct {
	Message  raftpb.Message           `json:"message"`
	Manifest storage.SnapshotManifest `json:"manifest"`
}

type networkSnapshotSource struct {
	reader   io.Reader
	limits   Limits
	initial  Header
	manifest storage.SnapshotManifest
	next     uint64
}

func (s *networkSnapshotSource) SnapshotManifest(ctx context.Context, index uint64) (storage.SnapshotManifest, error) {
	if err := ctx.Err(); err != nil {
		return storage.SnapshotManifest{}, err
	}
	if index != s.manifest.Index {
		return storage.SnapshotManifest{}, errors.New("snapshot index与流manifest不匹配")
	}
	return s.manifest, nil
}
func (s *networkSnapshotSource) CopyTo(ctx context.Context, manifest storage.SnapshotManifest, repo *storage.SnapshotRepository) error {
	if repo == nil || !reflect.DeepEqual(manifest, s.manifest) {
		return errors.New("snapshot目标或manifest不匹配")
	}
	_, err := repo.ReceiveStream(ctx, manifest, s)
	return err
}
func (s *networkSnapshotSource) Next(ctx context.Context) (storage.SnapshotChunk, error) {
	var chunk storage.SnapshotChunk
	if err := ctx.Err(); err != nil {
		return chunk, err
	}
	wire, err := decodeWireHeader(s.reader, s.limits)
	if err != nil {
		return chunk, err
	}
	if wire.Header != s.initial {
		return chunk, errors.New("snapshot chunk header与流初始化不一致")
	}
	switch wire.Kind {
	case recordSnapshotChunk:
		if wire.Sequence != s.next+1 {
			return chunk, errors.New("snapshot chunk序号不连续")
		}
		data, err := readPayload(s.reader, wire)
		if err != nil {
			return chunk, err
		}
		if len(data) > int(s.limits.MaxSnapshotChunk) {
			return chunk, errors.New("snapshot chunk超过上限")
		}
		s.next = wire.Sequence
		return storage.SnapshotChunk{File: wire.File, Offset: wire.Offset, Sequence: wire.Sequence, Data: data}, nil
	case recordSnapshotEnd:
		if wire.PayloadBytes != 0 || wire.Sequence != s.next+1 {
			return chunk, errors.New("snapshot END长度或最终序号无效")
		}
		s.next = wire.Sequence
		return storage.SnapshotChunk{Sequence: s.next, End: true}, nil
	default:
		return chunk, errors.New("snapshot流出现非chunk/END记录")
	}
}

func writeSnapshotStart(w io.Writer, h Header, message raftpb.Message, manifest storage.SnapshotManifest, l Limits) error {
	payload, err := json.Marshal(snapshotStart{Message: message, Manifest: manifest})
	if err != nil {
		return err
	}
	fixed, err := encodeWireHeader(recordSnapshotStart, h, uint64(len(payload)), l)
	if err != nil {
		return err
	}
	if _, err = w.Write(fixed); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}
func writeSnapshotChunks(ctx context.Context, w io.Writer, h Header, export storage.SnapshotExport, l Limits) error {
	manifest := export.Manifest()
	seq := uint64(0)
	files := make([]storage.SnapshotFileID, 0, 1+len(manifest.Bodies))
	files = append(files, storage.SnapshotFileID{Kind: storage.SnapshotFileState, ID: manifest.Generation})
	for _, body := range manifest.Bodies {
		files = append(files, storage.SnapshotFileID{Kind: storage.SnapshotFileBody, ID: body.SegmentID})
	}
	buf := make([]byte, int(l.MaxSnapshotChunk))
	for _, file := range files {
		var size uint64
		if file.Kind == storage.SnapshotFileState {
			size = manifest.State.Size
		} else {
			for _, body := range manifest.Bodies {
				if body.SegmentID == file.ID {
					size = body.Size
					break
				}
			}
		}
		for offset := uint64(0); offset < size; {
			if err := ctx.Err(); err != nil {
				return err
			}
			want := uint64(len(buf))
			if size-offset < want {
				want = size - offset
			}
			n, err := export.ReadAt(ctx, file, buf[:int(want)], offset)
			if err != nil && err != io.EOF {
				return err
			}
			if n <= 0 || uint64(n) > want {
				return io.ErrUnexpectedEOF
			}
			seq++
			chunk := storage.SnapshotChunk{File: file, Offset: offset, Sequence: seq}
			fixed, err := encodeTypedRecord(recordSnapshotChunk, h, chunk, uint64(n), l)
			if err != nil {
				return err
			}
			if _, err = w.Write(fixed); err != nil {
				return err
			}
			if _, err = w.Write(buf[:n]); err != nil {
				return err
			}
			offset += uint64(n)
		}
	}
	fixed, err := encodeTypedRecord(recordSnapshotEnd, h, seq+1, 0, l)
	if err != nil {
		return err
	}
	_, err = w.Write(fixed)
	return err
}

var _ partition.SnapshotSource = (*networkSnapshotSource)(nil)
