package storage

import (
	"bytes"
	"context"

	"encoding/json"
	"errors"
	"fmt"

	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

type RecoveredLog struct {
	HardState raftpb.HardState
	Entries   []raftpb.Entry
	New       bool
	Anchor    walpb.Snapshot
	Markers   []walpb.Snapshot
}

type RaftLogStore interface {
	Persist(raftpb.HardState, []raftpb.Entry) error
	Close() error
}

type walWriter interface {
	Save(raftpb.HardState, []raftpb.Entry) error
	Sync() error
	Close() error
}

type logStore struct {
	writer           walWriter
	hook             Hook
	directory        *Directory
	closed           bool
	failed           bool
	snapshotHigh     walpb.Snapshot
	snapshotAnchor   uint64
	lastHardState    raftpb.HardState
	heldSequence     uint64
	lastSyncNS       int64
	lastSyncSequence uint64
	lastSyncFailed   bool
}

// Persist 确认耐久写入后才返回，包括只有 commit 改变的 HardState。
func (s *logStore) Persist(hs raftpb.HardState, entries []raftpb.Entry) error {
	if s.closed || s.failed {
		return &Fault{Code: FaultStopped}
	}
	if raft.IsEmptyHardState(hs) && len(entries) == 0 {
		return nil
	}
	s.lastSyncFailed = false
	// etcd v3.6.15 的 WAL.Save 在有新条目时已同步（切换段也会同步）。
	// 其它 writer 及只有 HardState 的写入仍使用显式同步。
	_, native := s.writer.(*wal.WAL)
	syncedOnSave := native && len(entries) > 0
	syncStarted := time.Now()
	if err := s.writer.Save(hs, entries); err != nil {
		return s.fail(err)
	}
	syncDuration := time.Since(syncStarted)
	if s.hook != nil {
		if err := s.hook(AfterWALSave); err != nil {
			return s.fail(err)
		}
	}
	var syncErr error
	if !syncedOnSave {
		syncStarted = time.Now()
		syncErr = s.writer.Sync()
		syncDuration = time.Since(syncStarted)
	}
	s.lastSyncNS = int64(syncDuration)
	s.lastSyncSequence++
	if syncErr != nil {
		s.lastSyncFailed = true
		return s.fail(syncErr)
	}
	if s.hook != nil {
		if err := s.hook(AfterWALSync); err != nil {
			return s.fail(err)
		}
	}
	if !raft.IsEmptyHardState(hs) {
		s.lastHardState = hs
		if s.snapshotHigh.Index <= hs.Commit && s.snapshotHigh.Index > s.snapshotAnchor {
			s.snapshotAnchor = s.snapshotHigh.Index
		}
	}
	return nil
}

// LastSyncDuration返回最近一次确认WAL耐久的耗时。若由Save同步，也包含该次Save的编码与写入。
func (s *logStore) LastSyncDuration() time.Duration {
	if s == nil {
		return 0
	}
	return time.Duration(s.lastSyncNS)
}

// LastSyncSequence在确认WAL耐久的阶段结束后递增。
func (s *logStore) LastSyncSequence() uint64 {
	if s == nil {
		return 0
	}
	return s.lastSyncSequence
}

// LastSyncFailed表示最近一次Persist中是否实际由Writer.Sync返回错误。
func (s *logStore) LastSyncFailed() bool {
	return s != nil && s.lastSyncFailed
}

func (s *logStore) fail(err error) error {
	s.failed = true
	path := ""
	if s.directory != nil {
		path = s.directory.WALDir()
	}
	return &Fault{Code: FaultIO, Path: path, Cause: err}
}

// Close 只有上游证明关闭成功才释放目录的资源借用，失败仍保护旧句柄。
func (s *logStore) Close() error {
	if s.closed {
		return nil
	}
	if err := s.writer.Close(); err != nil {
		if s.directory != nil {
			s.directory.poisonWAL(err)
		}
		return s.fail(err)
	}
	if s.directory != nil {
		if err := verifyWALClosed(s.directory.WALDir()); err != nil {
			s.directory.poisonWAL(err)
			return s.fail(err)
		}
	}
	s.closed = true
	if s.directory != nil {
		s.directory.releaseWAL()
	}
	return nil
}

func OpenWAL(d *Directory, hook Hook) (RaftLogStore, RecoveredLog, error) {
	if d == nil {
		return nil, RecoveredLog{}, errors.New("WAL 必须持有独占目录资格")
	}
	if err := d.acquireWAL(); err != nil {
		return nil, RecoveredLog{}, err
	}
	path := d.WALDir()
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		// 有旧派生目录而没有 WAL，不能将丢失事实误判为首次初始化。
		previous, scanErr := os.ReadDir(filepath.Dir(d.RunDir()))
		if scanErr != nil || len(previous) != 1 {
			d.releaseWAL()
			return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.Join(scanErr, errors.New("缺失WAL且目录存在运行历史"))}
		}
		metadata, marshalErr := json.Marshal(d.Identity())
		if marshalErr != nil {
			d.releaseWAL()
			return nil, RecoveredLog{}, marshalErr
		}
		writer, createErr := guardedWALCreate(path, metadata)
		if createErr != nil {
			// 上游部分错误路径不返回已建句柄，无法证明退出时不释放目录锁。
			d.poisonWAL(createErr)
			return nil, RecoveredLog{}, &Fault{Code: FaultIO, Path: path, Cause: createErr}
		}
		return &logStore{writer: writer, hook: hook, directory: d}, RecoveredLog{New: true}, nil
	}
	if err != nil || !info.IsDir() || isReparse(info) {
		d.releaseWAL()
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.Join(err, errors.New("WAL路径不是安全目录"))}
	}
	recovered, err := scanSnapshotWAL(path, d.Identity())
	if err != nil {
		if errors.Is(err, errReadCloseUncertain) {
			d.poisonWAL(err)
		} else {
			d.releaseWAL()
		}
		return nil, RecoveredLog{}, err
	}
	if recovered.Anchor.Index != 0 {
		repository, openErr := OpenSnapshotRepository(d, DefaultSnapshotRepositoryLimits())
		var manifest *SnapshotManifest
		if openErr == nil {
			manifest, openErr = repository.Lookup(context.Background(), recovered.Anchor.Index, recovered.Anchor.Term, *recovered.Anchor.ConfState)
		}
		if openErr == nil && manifest == nil {
			openErr = ErrSnapshotMissing
		}
		if openErr == nil {
			_, openErr = repository.ReadGeneration(context.Background(), *manifest)
		}
		if openErr != nil {
			code := FaultCorrupt
			if !errors.Is(openErr, fs.ErrNotExist) && (errors.Is(openErr, ErrSnapshotRepositoryIO) || errors.Is(openErr, ErrStateSnapshotIO) || errors.Is(openErr, ErrSnapshotRepositoryUnknown) || errors.Is(openErr, ErrDurableFileUnknown)) {
				code = FaultIO
			}
			if errors.Is(openErr, ErrSnapshotRepositoryUnknown) || errors.Is(openErr, ErrDurableFileUnknown) {
				d.poisonWAL(openErr)
			} else {
				d.releaseWAL()
			}
			return nil, RecoveredLog{}, &Fault{Code: code, Path: path, Cause: openErr}
		}
	}
	// 写模式将启动临时文件pipeline；先保存只读库存，不能在它启动后忽略枚举错误。
	names, namesErr := walNames(path)
	start := snapshotWALStart(names, recovered.Anchor.Index)
	if namesErr != nil || start < 0 {
		d.releaseWAL()
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.Join(namesErr, errors.New("锚点起始段消失"))}
	}
	sequence, _ := strconv.ParseUint(names[start][:16], 16, 64)
	writer, actualMetadata, written, err := guardedWALOpenAt(path, recovered.Anchor)
	if err != nil {
		d.poisonWAL(err)
		return nil, RecoveredLog{}, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	expectedMetadata, marshalErr := json.Marshal(d.Identity())
	if marshalErr != nil || !bytes.Equal(actualMetadata, expectedMetadata) || !reflect.DeepEqual(written.HardState, recovered.HardState) || !reflect.DeepEqual(written.Entries, recovered.Entries) {
		err = &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("只读验证后WAL事实发生变化")}
		err = errors.Join(err, (&logStore{writer: writer, directory: d}).Close())
		return nil, RecoveredLog{}, err
	}
	var high walpb.Snapshot
	for _, marker := range recovered.Markers {
		if marker.Index > high.Index {
			high = marker
		}
	}
	return &logStore{writer: writer, hook: hook, directory: d, snapshotHigh: high, snapshotAnchor: recovered.Anchor.Index, lastHardState: recovered.HardState, heldSequence: sequence}, recovered, nil
}

func guardedWALCreate(path string, metadata []byte) (writer *wal.WAL, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("上游WAL创建panic: %v", p)
		}
	}()
	// 独占锁之后再次检查，不能让上游清理既有 tmp。
	if _, checkErr := os.Lstat(path + ".tmp"); !errors.Is(checkErr, fs.ErrNotExist) {
		return nil, errors.Join(checkErr, errors.New("既有WAL临时路径必须保留"))
	}
	return wal.Create(zap.NewNop(), path, metadata)
}

func guardedWALOpen(path string) (writer *wal.WAL, metadata []byte, recovered RecoveredLog, err error) {
	return guardedWALOpenAt(path, walpb.Snapshot{})
}

func guardedWALOpenAt(path string, anchor walpb.Snapshot) (writer *wal.WAL, metadata []byte, recovered RecoveredLog, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("上游WAL重开panic: %v", p)
		}
	}()
	writer, err = wal.Open(zap.NewNop(), path, anchor)
	if err != nil {
		return nil, nil, RecoveredLog{}, err
	}
	metadata, recovered.HardState, recovered.Entries, err = writer.ReadAll()
	return writer, metadata, recovered, err
}

var errReadCloseUncertain = errors.New("只读WAL句柄关闭未确认")

// fileReader 实现官方 Decoder 所需接口；句柄始终属于我们的明确关闭路径。
type fileReader struct{ *os.File }

func (r fileReader) FileInfo() (fs.FileInfo, error) { return r.Stat() }

func walNames(path string) ([]string, error) {
	return walNamesMode(path, false)
}

func walNamesMode(path string, live bool) ([]string, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		// 活跃pipeline私有临时名会并发rename；不借它们进行任何读取或维护。
		if live && (name == "0.tmp" || name == "1.tmp") {
			continue
		}
		info, inspectErr := os.Lstat(filepath.Join(path, name))
		if inspectErr != nil || !info.Mode().IsRegular() || isReparse(info) {
			return nil, errors.Join(inspectErr, errors.New("WAL中存在不安全文件"))
		}
		if name == "0.tmp" || name == "1.tmp" {
			continue
		}
		if len(name) != 37 || name[16] != '-' || name[33:] != ".wal" {
			return nil, fmt.Errorf("未知WAL文件 %q", name)
		}
		if _, err = strconv.ParseUint(name[:16], 16, 64); err != nil {
			return nil, err
		}
		if _, err = strconv.ParseUint(name[17:33], 16, 64); err != nil {
			return nil, err
		}
		if name != strings.ToLower(name) {
			return nil, errors.New("WAL名称非规范编码")
		}
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, errors.New("WAL没有可验证段")
	}
	first, _ := strconv.ParseUint(names[0][:16], 16, 64)
	for index, name := range names {
		seq, _ := strconv.ParseUint(name[:16], 16, 64)
		if first > ^uint64(0)-uint64(index) || seq != first+uint64(index) {
			return nil, errors.New("WAL段序号缺口")
		}
	}
	return names, nil
}

func zeroTail(f *os.File, offset, size int64) error {
	buffer := make([]byte, 32*1024)
	for offset < size {
		length := int64(len(buffer))
		if size-offset < length {
			length = size - offset
		}
		if _, err := f.ReadAt(buffer[:length], offset); err != nil {
			return err
		}
		for _, b := range buffer[:length] {
			if b != 0 {
				return errors.New("WAL零长度头后仍存在非零尾部，保留诊断")
			}
		}
		offset += length
	}
	return nil
}

func validateRecovered(log RecoveredLog, identity Identity) error {
	if log.HardState.Term == 0 && (log.HardState.Vote != 0 || log.HardState.Commit != 0) {
		return errors.New("零Term包含投票或提交")
	}
	if _, err := ValidateSnapshotSuffix(log.Anchor, log.HardState, log.Entries); err != nil {
		return err
	}
	for index, entry := range log.Entries {
		if entry.Index != log.Anchor.Index+uint64(index+1) || entry.Term == 0 || entry.Term > log.HardState.Term {
			return errors.New("条目index/term不合法")
		}
		if index > 0 && entry.Term < log.Entries[index-1].Term {
			return errors.New("日志Term发生回退")
		}
		if entry.Index > log.HardState.Commit {
			continue
		}
		switch entry.Type {
		case raftpb.EntryNormal:
			if len(entry.Data) == 0 {
				continue
			}
			frame, err := logcodec.Decode(entry.Data)
			if err != nil {
				return err
			}
			if frame.Scope != identity.Scope {
				return errors.New("提交命令与实际分区身份不匹配")
			}
			if frame.Genesis != nil && !reflect.DeepEqual(frame.Genesis.InitialPeers, identity.InitialPeers) {
				return errors.New("Genesis初始成员不匹配")
			}
		case raftpb.EntryConfChange:
			var change raftpb.ConfChange
			if err := change.Unmarshal(entry.Data); err != nil {
				return err
			}
		case raftpb.EntryConfChangeV2:
			var change raftpb.ConfChangeV2
			if err := change.Unmarshal(entry.Data); err != nil {
				return err
			}
		default:
			return errors.New("未知提交条目类型")
		}
	}
	return nil
}
