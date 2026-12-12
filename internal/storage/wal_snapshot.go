package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

var ErrWALSnapshotUnknown = errors.New("快照marker或日志锁结果不明")

type SnapshotLogStore interface {
	RaftLogStore
	SaveSnapshot(walpb.Snapshot) error
	ReleaseLockTo(uint64) error
}

// SaveSnapshot 同步marker并保留包括pending安装在内的写入高水位。
func (s *logStore) SaveSnapshot(marker walpb.Snapshot) error {
	if s == nil || s.closed || s.failed {
		return &Fault{Code: FaultStopped}
	}
	m, err := canonicalSnapshotMarker(marker)
	if err != nil || m.Index == 0 {
		return errors.Join(ErrSnapshotFormat, err)
	}
	high := s.snapshotHigh
	if m.Index < high.Index || m.Term < high.Term || (m.Index == high.Index && (m.Term != high.Term || high.ConfState == nil || m.ConfState.Equivalent(*high.ConfState) != nil)) {
		return ErrSnapshotConflict
	}
	w, ok := s.writer.(interface{ SaveSnapshot(walpb.Snapshot) error })
	if !ok || w == nil || (reflect.ValueOf(w).Kind() == reflect.Pointer && reflect.ValueOf(w).IsNil()) {
		return &Fault{Code: FaultUnsupported}
	}
	if err = w.SaveSnapshot(m); err != nil {
		return s.failSnapshot(err)
	}
	if s.hook != nil {
		if err = s.hook(AfterWALSave); err != nil {
			return s.failSnapshot(err)
		}
	}
	if err = s.writer.Sync(); err != nil {
		return s.failSnapshot(err)
	}
	if s.hook != nil {
		if err = s.hook(AfterWALSync); err != nil {
			return s.failSnapshot(err)
		}
	}
	s.snapshotHigh = m
	if m.Index <= s.lastHardState.Commit {
		s.snapshotAnchor = m.Index
	}
	return nil
}

// marker原生操作开始后不能推测结果；即使随后Close成功，仍保留目录恢复资格门禁。
func (s *logStore) failSnapshot(err error) error {
	cause := errors.Join(ErrWALSnapshotUnknown, err)
	if s.directory != nil {
		s.directory.poisonWAL(cause)
	}
	return s.fail(cause)
}

// ReleaseLockTo 只释放日志锁；逐段确认上游被忽略的Close结果，不删除日志。
func (s *logStore) ReleaseLockTo(index uint64) error {
	if s == nil || s.closed || s.failed {
		return &Fault{Code: FaultStopped}
	}
	if index == 0 || index > s.lastHardState.Commit || index > s.snapshotAnchor {
		return ErrSnapshotConflict
	}
	w, ok := s.writer.(interface{ ReleaseLockTo(uint64) error })
	if !ok || w == nil || (reflect.ValueOf(w).Kind() == reflect.Pointer && reflect.ValueOf(w).IsNil()) || s.directory == nil {
		return &Fault{Code: FaultUnsupported}
	}
	s.directory.walPrefixMu.Lock()
	defer s.directory.walPrefixMu.Unlock()
	names, err := walNamesMode(s.directory.WALDir(), true)
	if err != nil {
		return err
	}
	held := make([]string, 0, len(names))
	for _, name := range names {
		seq, _ := strconv.ParseUint(name[:16], 16, 64)
		if seq >= s.heldSequence {
			held = append(held, name)
		}
	}
	count := snapshotWALReleaseCount(held, index)
	if count == 0 {
		return nil
	}
	if err = w.ReleaseLockTo(index); err == nil {
		for _, name := range held[:count] {
			if err = verifyWALFileReleased(filepath.Join(s.directory.WALDir(), name)); err != nil {
				break
			}
		}
	}
	if err != nil {
		cause := errors.Join(ErrWALSnapshotUnknown, err)
		s.directory.poisonWAL(cause)
		return s.fail(cause)
	}
	s.heldSequence, _ = strconv.ParseUint(held[count][:16], 16, 64)
	return nil
}

func snapshotWALReleaseCount(names []string, index uint64) int {
	for i, name := range names {
		start, _ := strconv.ParseUint(name[17:33], 16, 64)
		if start >= index {
			if i > 1 {
				return i - 1
			}
			return 0
		}
	}
	if len(names) > 1 {
		return len(names) - 1
	}
	return 0
}

// snapshotWALStart 与锁定版本上游searchIndex相同，反向选文件名start<=S。
func snapshotWALStart(names []string, index uint64) int {
	for i := len(names) - 1; i >= 0; i-- {
		start, _ := strconv.ParseUint(names[i][17:33], 16, 64)
		if start <= index {
			return i
		}
	}
	return -1
}

// walkSnapshotWALSegment 自持只读句柄，使用官方帧/CRC decoder；绝不Repair。
func walkSnapshotWALSegment(path string, previous uint32, first bool, metadata []byte, visit func(*walpb.Record) error) (crc uint32, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, &Fault{Code: FaultIO, Path: path, Cause: errors.Join(errReadCloseUncertain, closeErr)})
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return 0, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	decoder := wal.NewDecoder(fileReader{f})
	decoder.UpdateCRC(previous)
	seenCRC, seenMetadata := false, false
	for {
		var header [8]byte
		if n, readErr := f.ReadAt(header[:], decoder.LastOffset()); n == 8 && readErr == nil {
			length := binary.LittleEndian.Uint64(header[:]) & ((uint64(1) << 56) - 1)
			if length > uint64(logcodec.MaxPayloadBytes+4096) {
				return 0, errors.New("WAL单记录超过帧边界")
			}
		} else if readErr != nil && !errors.Is(readErr, io.EOF) {
			return 0, &Fault{Code: FaultIO, Path: path, Cause: readErr}
		}
		var record walpb.Record
		decodeErr := decoder.Decode(&record)
		if errors.Is(decodeErr, io.EOF) {
			if !seenCRC || !seenMetadata {
				return 0, errors.New("WAL段缺少首CRC或身份")
			}
			if err = zeroTail(f, decoder.LastOffset(), info.Size()); err != nil {
				var nativeErr *os.PathError
				if errors.As(err, &nativeErr) {
					return 0, &Fault{Code: FaultIO, Path: path, Cause: err}
				}
				return 0, err
			}
			return decoder.LastCRC(), nil
		}
		if decodeErr != nil {
			var nativeErr *os.PathError
			if errors.As(decodeErr, &nativeErr) {
				return 0, &Fault{Code: FaultIO, Path: path, Cause: decodeErr}
			}
			return 0, decodeErr
		}
		if !seenCRC {
			if record.Type != wal.CrcType {
				return 0, errors.New("WAL段首记录不是CRC")
			}
			if !first && record.Crc != previous {
				return 0, wal.ErrCRCMismatch
			}
			seenCRC = true
			decoder.UpdateCRC(record.Crc)
			continue
		}
		switch record.Type {
		case wal.CrcType:
			if record.Crc != decoder.LastCRC() {
				return 0, wal.ErrCRCMismatch
			}
			decoder.UpdateCRC(record.Crc)
		case wal.MetadataType:
			if !bytes.Equal(record.Data, metadata) {
				return 0, errors.New("WAL身份不匹配")
			}
			seenMetadata = true
		case wal.StateType, wal.EntryType, wal.SnapshotType:
			if !seenMetadata {
				return 0, errors.New("WAL事实先于身份")
			}
			if err = visit(&record); err != nil {
				return 0, err
			}
		default:
			return 0, errors.New("未知WAL记录类型")
		}
	}
}

// scanSnapshotWAL 先验证所有保留段，再按最终commit选锚点重建连续后缀。
func scanSnapshotWAL(path string, identity Identity) (recovered RecoveredLog, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("WAL只读解码panic: %v", p)
		}
		if err != nil {
			var classified *Fault
			if !errors.As(err, &classified) {
				err = &Fault{Code: FaultCorrupt, Path: path, LastTrustedIndex: recovered.HardState.Commit, Cause: err}
			}
		}
	}()
	names, err := walNames(path)
	if err != nil {
		return recovered, err
	}
	metadata, err := json.Marshal(identity)
	if err != nil {
		return recovered, err
	}
	seeds := make([]uint32, len(names))
	var previous uint32
	var high walpb.Snapshot
	markerSeen := false
	visit := func(record *walpb.Record) error {
		switch record.Type {
		case wal.StateType:
			var hs raftpb.HardState
			if err := hs.Unmarshal(record.Data); err != nil {
				return err
			}
			if err := validateSnapshotHardState(hs); err != nil {
				return err
			}
			if hs.Term < recovered.HardState.Term || hs.Commit < recovered.HardState.Commit {
				return errors.New("HardState发生回退")
			}
			recovered.HardState = hs
		case wal.EntryType:
			var entry raftpb.Entry
			if err := entry.Unmarshal(record.Data); err != nil {
				return err
			}
			if entry.Index == 0 || entry.Term == 0 {
				return errors.New("WAL条目零位置")
			}
		case wal.SnapshotType:
			var raw walpb.Snapshot
			if err := raw.Unmarshal(record.Data); err != nil {
				return err
			}
			m, err := canonicalSnapshotMarker(raw)
			if err != nil {
				return err
			}
			if m.Index < high.Index || m.Term < high.Term || (m.Index == high.Index && m.Index != 0 && (m.Term != high.Term || m.ConfState.Equivalent(*high.ConfState) != nil)) {
				return ErrSnapshotConflict
			}
			markerSeen = true
			if m.Index != 0 && m.Index != high.Index {
				recovered.Markers = append(recovered.Markers, m)
				high = m
			}
		}
		return nil
	}
	for i, name := range names {
		seeds[i] = previous
		previous, err = walkSnapshotWALSegment(filepath.Join(path, name), previous, i == 0, metadata, visit)
		if err != nil {
			return recovered, err
		}
	}
	for _, m := range recovered.Markers {
		if m.Index > recovered.HardState.Commit {
			continue
		}
		if m.Term > recovered.HardState.Term {
			return recovered, ErrSnapshotFormat
		}
		recovered.Anchor = m
	}
	start := snapshotWALStart(names, recovered.Anchor.Index)
	if start < 0 || (recovered.Anchor.Index == 0 && (!markerSeen || names[0] != "0000000000000000-0000000000000000.wal")) {
		return recovered, errors.New("WAL没有所选锚点的完整起始链")
	}
	var observed raftpb.HardState
	visitSuffix := func(record *walpb.Record) error {
		switch record.Type {
		case wal.StateType:
			return observed.Unmarshal(record.Data)
		case wal.EntryType:
			var entry raftpb.Entry
			if err := entry.Unmarshal(record.Data); err != nil {
				return err
			}
			if entry.Index <= recovered.Anchor.Index {
				return nil
			}
			offset := entry.Index - recovered.Anchor.Index - 1
			if offset > uint64(len(recovered.Entries)) {
				return errors.New("WAL后缀索引缺口")
			}
			if offset < uint64(len(recovered.Entries)) && entry.Index <= observed.Commit {
				return errors.New("已提交条目发生覆盖")
			}
			recovered.Entries = append(recovered.Entries[:int(offset)], entry)
		}
		return nil
	}
	for i := start; i < len(names); i++ {
		_, err = walkSnapshotWALSegment(filepath.Join(path, names[i]), seeds[i], i == 0, metadata, visitSuffix)
		if err != nil {
			return recovered, err
		}
	}
	if observed != recovered.HardState {
		return recovered, errors.New("两遍读取HardState不一致")
	}
	if err = validateRecovered(recovered, identity); err != nil {
		return recovered, err
	}
	return recovered, nil
}
