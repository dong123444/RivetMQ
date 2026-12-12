package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

const maxWALRecordBytes = metalog.MaxPayloadBytes + 64*1024

type walFileReader struct{ *os.File }

func (r walFileReader) FileInfo() (fs.FileInfo, error) { return r.Stat() }

type walSegment struct {
	name     string
	sequence uint64
	start    uint64
}

type walScanState struct {
	*RecoveredLog
	markerSeen bool
	logBytes   int64
}

// scanWAL 只读验证完整WAL并返回提交及未提交事实。
func scanWAL(directory *Directory) (RecoveredLog, error) {
	if directory == nil {
		return RecoveredLog{}, &Fault{Code: FaultStopped}
	}
	return scanMetaWAL(directory.WALDir(), directory.Identity(), directory.limits)
}

func scanMetaWAL(path string, identity Identity, limits Limits) (recovered RecoveredLog, err error) {
	defer func() {
		if recoveredPanic := recover(); recoveredPanic != nil {
			err = &Fault{Code: FaultCorrupt, Path: path, Cause: fmt.Errorf("WAL只读解码panic: %v", recoveredPanic)}
		}
	}()
	segments, err := listWALSegments(path, limits.MaxWALSegments)
	if err != nil {
		return recovered, classifyWALPathError(path, err)
	}
	// 先按正式段的实际文件尺寸限界，包含预分配区和零尾。
	var totalSegmentBytes int64
	for _, segment := range segments {
		info, statErr := os.Stat(filepath.Join(path, segment.name))
		if statErr != nil {
			return recovered, &Fault{Code: FaultIO, Path: path, Cause: statErr}
		}
		if info.Size() < 0 || info.Size() > limits.MaxRecoveryBytes-totalSegmentBytes {
			return recovered, &Fault{Code: FaultResource, Path: path, Cause: errors.New("MetaRaft WAL正式日志段总尺寸超过恢复限制")}
		}
		totalSegmentBytes += info.Size()
	}
	metadata, err := marshalWALMetadata(identity)
	if err != nil {
		return recovered, &Fault{Code: FaultCorrupt, Cause: err}
	}
	var previousCRC uint32
	var totalRecoveryBytes int64
	state := walScanState{RecoveredLog: &recovered}
	for i, segment := range segments {
		if i == 0 && (segment.sequence != 0 || segment.start != 0) {
			return recovered, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft首个WAL段必须从零开始")}
		}
		if i > 0 {
			if segment.sequence != segments[i-1].sequence+1 {
				return recovered, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft WAL段序号不连续")}
			}
			if segment.start != uint64(len(recovered.Entries)+1) {
				return recovered, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft WAL段起点与前段日志不连续")}
			}
		}
		previousCRC, totalRecoveryBytes, err = scanWALSegment(filepath.Join(path, segment.name), previousCRC, i == 0,
			metadata, identity, &state, totalRecoveryBytes, limits)
		if err != nil {
			var fault *Fault
			if errors.As(err, &fault) {
				return recovered, err
			}
			return recovered, &Fault{Code: FaultCorrupt, Path: path, LastTrustedIndex: recovered.HardState.Commit, Cause: err}
		}
	}
	if !state.markerSeen {
		return recovered, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft WAL缺少初始空Snapshot标记")}
	}
	if err := validateRecovered(identity, recovered, limits); err != nil {
		return recovered, err
	}
	recovered.New = len(recovered.Entries) == 0 && recovered.HardState == (raftpb.HardState{})
	return recovered, nil
}

func listWALSegments(path string, maxSegments int) ([]walSegment, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	segments := make([]walSegment, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		candidate := filepath.Join(path, name)
		info, inspectErr := os.Lstat(candidate)
		if inspectErr != nil || isReparsePoint(info) || !info.Mode().IsRegular() {
			return nil, errors.Join(inspectErr, errors.New("MetaRaft WAL目录含有不安全对象"))
		}
		if name == "0.tmp" || name == "1.tmp" {
			continue
		}
		if !isWALSegmentName(name) {
			return nil, fmt.Errorf("MetaRaft WAL段名称无效: %q", name)
		}
		sequence, parseErr := strconv.ParseUint(name[:16], 16, 64)
		if parseErr != nil {
			return nil, parseErr
		}
		start, parseErr := strconv.ParseUint(name[17:33], 16, 64)
		if parseErr != nil {
			return nil, parseErr
		}
		segments = append(segments, walSegment{name: name, sequence: sequence, start: start})
	}
	if len(segments) == 0 {
		return nil, errors.New("MetaRaft WAL没有可验证日志段")
	}
	if maxSegments > 0 && len(segments) > maxSegments {
		return nil, &Fault{Code: FaultResource, Path: path, Cause: errors.New("MetaRaft WAL段数超过资源限制")}
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].sequence < segments[j].sequence })
	return segments, nil
}

func scanWALSegment(path string, previousCRC uint32, first bool, metadata []byte, identity Identity,
	recovered *walScanState, totalRecoveryBytes int64, limits Limits) (crcResult uint32, recoveryResult int64, resultErr error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, totalRecoveryBytes, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			resultErr = &Fault{Code: FaultIO, Path: path, Cause: errors.Join(errWALCloseUncertain, closeErr, resultErr)}
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return 0, totalRecoveryBytes, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	decoder := wal.NewDecoder(walFileReader{file})
	decoder.UpdateCRC(previousCRC)
	seenCRC, seenMetadata := false, false
	factSeen := false
	for {
		var frameHeader [8]byte
		n, readErr := file.ReadAt(frameHeader[:], decoder.LastOffset())
		if n == len(frameHeader) && readErr == nil {
			frameLength := binary.LittleEndian.Uint64(frameHeader[:]) & ((uint64(1) << 56) - 1)
			if frameLength > maxWALRecordBytes {
				return 0, totalRecoveryBytes, &Fault{Code: FaultCorrupt, Path: path, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft单WAL记录长度头超过合法格式上限")}
			}
		} else if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return 0, totalRecoveryBytes, &Fault{Code: FaultIO, Path: path, Cause: readErr}
		}
		var record walpb.Record
		decodeErr := decoder.Decode(&record)
		if errors.Is(decodeErr, io.EOF) {
			if !seenCRC || !seenMetadata {
				return 0, totalRecoveryBytes, errors.New("MetaRaft WAL段缺少首CRC或身份")
			}
			if err := ensureZeroTail(file, decoder.LastOffset(), info.Size()); err != nil {
				var pathErr *os.PathError
				if errors.As(err, &pathErr) {
					return 0, totalRecoveryBytes, &Fault{Code: FaultIO, Path: path, Cause: err}
				}
				return 0, totalRecoveryBytes, err
			}
			return decoder.LastCRC(), totalRecoveryBytes, nil
		}
		if decodeErr != nil {
			var pathErr *os.PathError
			if errors.As(decodeErr, &pathErr) {
				return 0, totalRecoveryBytes, &Fault{Code: FaultIO, Path: path, Cause: decodeErr}
			}
			return 0, totalRecoveryBytes, decodeErr
		}
		if int64(len(record.Data)) > limits.MaxRecoveryBytes-totalRecoveryBytes {
			return 0, totalRecoveryBytes, &Fault{Code: FaultResource, Path: path, Cause: errors.New("MetaRaft WAL恢复记录字节数超过资源限制")}
		}
		totalRecoveryBytes += int64(len(record.Data))
		if !seenCRC {
			if record.Type != wal.CrcType || (first && record.Crc != 0) || (!first && record.Crc != previousCRC) {
				return 0, totalRecoveryBytes, errors.New("MetaRaft WAL段首CRC无效")
			}
			seenCRC = true
			decoder.UpdateCRC(record.Crc)
			continue
		}
		if record.Type == wal.CrcType {
			if record.Crc != decoder.LastCRC() {
				return 0, totalRecoveryBytes, wal.ErrCRCMismatch
			}
			decoder.UpdateCRC(record.Crc)
			continue
		}
		if !seenMetadata {
			if record.Type != wal.MetadataType || !bytes.Equal(record.Data, metadata) {
				return 0, totalRecoveryBytes, errors.New("MetaRaft WAL身份缺失或不匹配")
			}
			seenMetadata = true
			continue
		}
		switch record.Type {
		case wal.MetadataType:
			return 0, totalRecoveryBytes, errors.New("MetaRaft WAL段重复包含身份记录")
		case wal.SnapshotType:
			var snapshot walpb.Snapshot
			if err := snapshot.Unmarshal(record.Data); err != nil {
				return 0, totalRecoveryBytes, err
			}
			if snapshot.Index != 0 || snapshot.Term != 0 || snapshot.ConfState != nil || recovered.markerSeen || !first || factSeen {
				return 0, totalRecoveryBytes, &Fault{Code: FaultUnsupported, Path: path, Cause: errors.New("MetaRaft不支持非初始Snapshot标记")}
			}
			recovered.markerSeen = true
		case wal.StateType:
			factSeen = true
			var state raftpb.HardState
			if err := state.Unmarshal(record.Data); err != nil {
				return 0, totalRecoveryBytes, err
			}
			if state == (raftpb.HardState{}) {
				return 0, totalRecoveryBytes, errors.New("MetaRaft WAL不应保存空HardState记录")
			}
			lastIndex := uint64(len(recovered.Entries))
			if err := validateHardStateTransition(identity, recovered.HardState, state, lastIndex); err != nil {
				return 0, totalRecoveryBytes, err
			}
			recovered.HardState = state
		case wal.EntryType:
			factSeen = true
			var entry raftpb.Entry
			if err := entry.Unmarshal(record.Data); err != nil {
				return 0, totalRecoveryBytes, err
			}
			if err := recovered.applyEntryCandidate(identity, entry); err != nil {
				return 0, totalRecoveryBytes, err
			}
			if len(recovered.Entries) > limits.MaxLogEntries || recovered.logBytes > limits.MaxLogBytes {
				return 0, totalRecoveryBytes, &Fault{Code: FaultResource, Path: path, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft恢复日志超过资源限制")}
			}
		default:
			return 0, totalRecoveryBytes, fmt.Errorf("MetaRaft WAL记录类型不支持: %d", record.Type)
		}
	}
}

func ensureZeroTail(file *os.File, offset, size int64) error {
	buffer := make([]byte, 32*1024)
	for offset < size {
		count := int64(len(buffer))
		if size-offset < count {
			count = size - offset
		}
		read, err := file.ReadAt(buffer[:count], offset)
		if err != nil && !(errors.Is(err, io.EOF) && int64(read) == count) {
			return err
		}
		for _, value := range buffer[:read] {
			if value != 0 {
				return errors.New("WAL零长度头后仍存在非零尾部")
			}
		}
		if int64(read) != count {
			return io.ErrUnexpectedEOF
		}
		offset += count
	}
	return nil
}

func (s *walScanState) applyEntryCandidate(identity Identity, entry raftpb.Entry) error {
	if entry.Index == 0 || entry.Term == 0 {
		return errors.New("MetaRaft日志条目index和term必须非零")
	}
	if entry.Index > uint64(len(s.Entries))+1 {
		return errors.New("MetaRaft日志条目索引存在缺口")
	}
	if err := validateMetaEntry(identity, entry); err != nil {
		return err
	}
	if entry.Index <= uint64(len(s.Entries)) {
		old := s.Entries[entry.Index-1]
		if reflect.DeepEqual(old, entry) {
			return nil
		}
		if entry.Index <= s.HardState.Commit {
			return errors.New("MetaRaft已提交日志前缀不能被覆盖")
		}
		if entry.Term <= old.Term {
			return errors.New("MetaRaft未提交日志覆盖必须提升term")
		}
		// 只扣除被覆盖的后缀，顺序追加时无需反复扫描整个前缀。
		s.logBytes -= finalLogBytes(s.Entries[entry.Index-1:])
		s.Entries = s.Entries[:entry.Index-1]
	}
	if len(s.Entries) > 0 && entry.Term < s.Entries[len(s.Entries)-1].Term {
		return errors.New("MetaRaft日志term发生回退")
	}
	s.Entries = append(s.Entries, cloneEntries([]raftpb.Entry{entry})[0])
	s.logBytes += LogEntryBytes(entry)
	return nil
}

func validateMetaEntry(identity Identity, entry raftpb.Entry) error {
	peers := identity.PeerIDs()
	if entry.Index <= uint64(len(peers)) {
		if entry.Type != raftpb.EntryConfChange {
			return errors.New("MetaRaft启动配置前缀必须是Bootstrap AddNode")
		}
		var change raftpb.ConfChange
		if err := change.Unmarshal(entry.Data); err != nil {
			return err
		}
		if change.ID != 0 || change.Type != raftpb.ConfChangeAddNode || change.NodeID != peers[entry.Index-1] || len(change.Context) != 0 {
			return errors.New("MetaRaft Bootstrap配置条目与身份成员不匹配")
		}
		if entry.Term != 1 {
			return errors.New("MetaRaft Bootstrap配置条目term必须为1")
		}
		return nil
	}
	switch entry.Type {
	case raftpb.EntryNormal:
		if len(entry.Data) == 0 {
			return nil
		}
		frame, err := metalog.Decode(entry.Data)
		if err != nil {
			return fmt.Errorf("MetaRaft普通条目帧无效: %w", err)
		}
		if frame.Scope.ClusterUID != identity.ClusterUID || frame.Scope.MetaGroupUID != identity.MetaGroupUID {
			return errors.New("MetaRaft普通条目作用域与WAL身份不匹配")
		}
		if frame.Command.Kind == meta.CmdGenesis && !reflect.DeepEqual(frame.InitialPeers, peers) {
			return errors.New("MetaRaft Genesis成员与WAL身份不匹配")
		}
		if frame.Command.Kind != meta.CmdGenesis && !containsPeer(peers, frame.Origin.ReplicaID) {
			return errors.New("MetaRaft提案Origin不属于初始成员")
		}
		return nil
	case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
		return errors.New("MetaRaft不允许Bootstrap以外的成员变更")
	default:
		return errors.New("MetaRaft日志条目类型未知")
	}
}

func validateHardStateTransition(identity Identity, previous, next raftpb.HardState, lastIndex uint64) error {
	if next.Term == 0 && (next.Vote != 0 || next.Commit != 0) {
		return errors.New("MetaRaft零term包含vote或commit")
	}
	if next.Term < previous.Term || next.Commit < previous.Commit {
		return errors.New("MetaRaft HardState term或commit发生回退")
	}
	if next.Commit > lastIndex {
		return errors.New("MetaRaft HardState commit超过最后日志索引")
	}
	if next.Vote != 0 && !containsPeer(identity.PeerIDs(), next.Vote) {
		return errors.New("MetaRaft HardState vote不属于初始成员")
	}
	if next.Term == previous.Term && previous.Vote != 0 && next.Vote != previous.Vote {
		return errors.New("MetaRaft同term投票发生冲突")
	}
	return nil
}

func validateRecovered(identity Identity, recovered RecoveredLog, limits Limits) error {
	if len(recovered.Entries) > 0 && len(recovered.Entries) < len(identity.InitialPeers) {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("MetaRaft Bootstrap成员前缀不完整")}
	}
	if recovered.HardState.Commit > uint64(len(recovered.Entries)) {
		return &Fault{Code: FaultCorrupt, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft commit超过最后日志索引")}
	}
	if recovered.HardState.Term == 0 && (recovered.HardState.Vote != 0 || recovered.HardState.Commit != 0) {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("MetaRaft HardState不合法")}
	}
	if recovered.HardState.Vote != 0 && !containsPeer(identity.PeerIDs(), recovered.HardState.Vote) {
		return &Fault{Code: FaultCorrupt, Cause: errors.New("MetaRaft vote不属于初始成员")}
	}
	if len(recovered.Entries) > limits.MaxLogEntries || finalLogBytes(recovered.Entries) > limits.MaxLogBytes {
		return &Fault{Code: FaultResource, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft日志超过资源限制")}
	}
	for i, entry := range recovered.Entries {
		if entry.Index != uint64(i+1) || entry.Term == 0 || entry.Term > recovered.HardState.Term {
			return &Fault{Code: FaultCorrupt, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft日志索引或term无效")}
		}
		if i > 0 && entry.Term < recovered.Entries[i-1].Term {
			return &Fault{Code: FaultCorrupt, LastTrustedIndex: recovered.HardState.Commit, Cause: errors.New("MetaRaft日志term回退")}
		}
		if err := validateMetaEntry(identity, entry); err != nil {
			return &Fault{Code: FaultCorrupt, LastTrustedIndex: recovered.HardState.Commit, Cause: err}
		}
	}
	return nil
}

func finalLogBytes(entries []raftpb.Entry) int64 {
	var total int64
	for _, entry := range entries {
		total += LogEntryBytes(entry)
	}
	return total
}

func containsPeer(peers []uint64, candidate uint64) bool {
	for _, peer := range peers {
		if peer == candidate {
			return true
		}
	}
	return false
}
