package metastore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"

	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

var errWALCloseUncertain = errors.New("MetaRaft WAL原生句柄退出状态不明")

// RecoveredLog 是完整只读预检后的 MetaRaft 日志视图。
type RecoveredLog struct {
	HardState raftpb.HardState
	Entries   []raftpb.Entry
	New       bool
}

// RaftLogStore 提供 RawNode Ready 所需的同步日志写入及关闭。
type RaftLogStore interface {
	Persist(raftpb.HardState, []raftpb.Entry) error
	Close() error
}

type writableWAL interface {
	Save(raftpb.HardState, []raftpb.Entry) error
	Sync() error
	ReadAll() ([]byte, raftpb.HardState, []raftpb.Entry, error)
	Close() error
}

type walStore struct {
	writer    writableWAL
	directory *Directory
	hook      Hook
	state     raftpb.HardState
	entries   []raftpb.Entry
	logBytes  int64
	warned    bool
	closed    bool
	failed    error
}

type metaWALMetadata struct {
	Kind     string   `json:"Kind"`
	Identity Identity `json:"Identity"`
}

// OpenWAL 完整预检后才取得官方写模式WAL。
func OpenWAL(directory *Directory, hook Hook) (RaftLogStore, RecoveredLog, error) {
	if directory == nil {
		return nil, RecoveredLog{}, &Fault{Code: FaultStopped}
	}
	if err := directory.acquireWAL(); err != nil {
		return nil, RecoveredLog{}, err
	}
	failed := true
	defer func() {
		if failed {
			directory.releaseWAL()
		}
	}()
	identity := directory.Identity()
	if err := identity.Validate(); err != nil {
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Cause: err}
	}
	metadata, err := marshalWALMetadata(identity)
	if err != nil {
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Cause: err}
	}
	path := directory.WALDir()
	if _, tempErr := os.Lstat(path + ".tmp"); tempErr == nil {
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft WAL创建临时目录已存在，保留诊断")}
	} else if !errors.Is(tempErr, fs.ErrNotExist) {
		return nil, RecoveredLog{}, &Fault{Code: FaultIO, Path: path, Cause: tempErr}
	}
	info, statErr := os.Lstat(path)
	if errors.Is(statErr, fs.ErrNotExist) {
		if directory.hadHistory {
			return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Cause: errors.New("WAL缺失但目录存在历史Run")}
		}
		writer, createErr := wal.Create(zap.NewNop(), path, metadata)
		if createErr != nil {
			cause := &Fault{Code: FaultIO, Cause: createErr}
			directory.poisonWAL(cause)
			failed = false
			return nil, RecoveredLog{}, cause
		}
		store := &walStore{writer: writer, directory: directory, hook: hook}
		failed = false
		return store, RecoveredLog{New: true}, nil
	}
	if statErr != nil {
		return nil, RecoveredLog{}, &Fault{Code: FaultIO, Cause: statErr}
	}
	if !info.IsDir() || isReparsePoint(info) {
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Cause: errors.New("MetaRaft WAL路径类型无效")}
	}
	validated, err := scanMetaWAL(path, identity, directory.limits)
	if err != nil {
		if errors.Is(err, errWALCloseUncertain) {
			directory.poisonWAL(err)
			failed = false
		}
		return nil, RecoveredLog{}, err
	}
	// 两轮都仅使用只读Decoder并逐项限界，先完成历史裁决，再单独装载最终entries。
	recovered, err := scanMetaWAL(path, identity, directory.limits)
	if err != nil {
		if errors.Is(err, errWALCloseUncertain) {
			directory.poisonWAL(err)
			failed = false
		}
		return nil, RecoveredLog{}, err
	}
	if validated.New != recovered.New || validated.HardState != recovered.HardState || !reflect.DeepEqual(validated.Entries, recovered.Entries) {
		return nil, RecoveredLog{}, &Fault{Code: FaultCorrupt, Path: path, Cause: errors.New("MetaRaft两轮只读预检结果不一致")}
	}
	if err = preserveWALPipelineFiles(directory); err != nil {
		cause := errors.Join(errWALCloseUncertain, err)
		directory.poisonWAL(cause)
		failed = false
		return nil, RecoveredLog{}, classifyWALPathError(path, err)
	}
	writer, openErr := wal.Open(zap.NewNop(), path, walpb.Snapshot{})
	if openErr != nil {
		cause := &Fault{Code: FaultIO, Path: path, Cause: openErr}
		directory.poisonWAL(cause)
		failed = false
		return nil, RecoveredLog{}, cause
	}
	actualMetadata, actualState, actualEntries, readErr := writer.ReadAll()
	if readErr != nil || !bytes.Equal(actualMetadata, metadata) || actualState != recovered.HardState || !reflect.DeepEqual(actualEntries, recovered.Entries) {
		cause := errors.Join(readErr, errors.New("WAL写模式读取与只读预检结果不一致"))
		closeErr := writer.Close()
		cause = errors.Join(cause, closeErr)
		if verifyErr := verifyMetaWALClosed(path); verifyErr != nil {
			cause = errors.Join(cause, verifyErr)
		}
		fault := &Fault{Code: FaultCorrupt, Path: path, Cause: cause}
		directory.poisonWAL(fault)
		failed = false
		return nil, RecoveredLog{}, fault
	}
	store := &walStore{writer: writer, directory: directory, hook: hook, state: recovered.HardState, entries: cloneEntries(recovered.Entries), logBytes: finalLogBytes(recovered.Entries)}
	store.checkCapacity()
	failed = false
	return store, recovered, nil
}

// Persist 对每个非空Ready确认耐久写入后才推进Meta位点。
func (s *walStore) Persist(state raftpb.HardState, entries []raftpb.Entry) error {
	if s == nil || s.closed || s.failed != nil || s.writer == nil {
		return &Fault{Code: FaultStopped, Cause: s.failureCause()}
	}
	if state == (raftpb.HardState{}) && len(entries) == 0 {
		return nil
	}
	plan, err := s.planPersist(state, entries)
	if err != nil {
		return err
	}
	plan.suffix = cloneEntries(plan.suffix)
	if err := s.writer.Save(state, cloneEntries(entries)); err != nil {
		return s.fail(err)
	}
	if s.hook != nil {
		if err := s.hook(AfterWALSave); err != nil {
			return s.fail(err)
		}
	}
	// etcd v3.6.15 在保存新条目时已经同步；其它 writer 和 HardState-only 保留显式同步。
	if _, native := s.writer.(*wal.WAL); !native || len(entries) == 0 {
		if err := s.writer.Sync(); err != nil {
			return s.fail(err)
		}
	}
	if s.hook != nil {
		if err := s.hook(AfterWALSync); err != nil {
			return s.fail(err)
		}
	}
	entriesAfterSync := append(s.entries[:plan.keep], plan.suffix...)
	if len(entriesAfterSync) < len(s.entries) {
		clear(s.entries[len(entriesAfterSync):])
	}
	s.entries = entriesAfterSync
	s.state = plan.state
	s.logBytes = plan.bytes
	s.checkCapacity()
	return nil
}

// LogUsage 供独占持有 WAL 的 owner 在写入之间检查，不在写事务中并发读取。
func (s *walStore) LogUsage() (int, int64) { return len(s.entries), s.logBytes }

func (s *walStore) checkCapacity() {
	l := s.directory.limits
	// 按剩余额度判断，避免乘法溢出。跨过阈值才告警，不随每次持久化重复打印。
	high := len(s.entries) >= l.MaxLogEntries-l.MaxLogEntries/5 || s.logBytes >= l.MaxLogBytes-l.MaxLogBytes/5
	if high && !s.warned {
		fmt.Fprintf(os.Stderr, "MetaRaft 日志容量预警 entries=%d/%d bytes=%d/%d\n", len(s.entries), l.MaxLogEntries, s.logBytes, l.MaxLogBytes)
	}
	s.warned = high
}

func (s *walStore) fail(err error) error {
	cause := errors.Join(err, errors.New("MetaRaft WAL持久化结果不明"))
	s.failed = cause
	if s.directory != nil {
		s.directory.poisonWAL(cause)
	}
	return &Fault{Code: FaultIO, Cause: cause}
}

func (s *walStore) failureCause() error {
	if s == nil {
		return nil
	}
	return s.failed
}

// Close 只有在官方writer和其持有文件真实退出后才释放目录资格。
func (s *walStore) Close() error {
	if s == nil || s.closed {
		return nil
	}
	if s.writer == nil {
		return &Fault{Code: FaultStopped}
	}
	if s.directory == nil {
		return &Fault{Code: FaultStopped, Cause: errors.New("MetaRaft WAL没有目录生命周期绑定")}
	}
	priorFailure := s.failed
	if err := s.writer.Close(); err != nil {
		return s.poisonClose(err)
	}
	if err := verifyMetaWALClosed(s.directory.WALDir()); err != nil {
		return s.poisonClose(err)
	}
	s.closed = true
	s.directory.releaseWAL()
	if priorFailure != nil {
		return &Fault{Code: FaultIO, Cause: priorFailure}
	}
	return nil
}

func (s *walStore) poisonClose(err error) error {
	cause := errors.Join(err, errors.New("MetaRaft WAL关闭结果不明"))
	s.failed = cause
	if s.directory != nil {
		s.directory.poisonWAL(cause)
	}
	return &Fault{Code: FaultIO, Cause: cause}
}

func marshalWALMetadata(identity Identity) ([]byte, error) {
	data, err := json.Marshal(metaWALMetadata{Kind: "META_RAFT", Identity: identity.Clone()})
	if err != nil {
		return nil, err
	}
	return data, nil
}

func preserveWALPipelineFiles(directory *Directory) error {
	for _, name := range []string{"0.tmp", "1.tmp"} {
		source := filepath.Join(directory.WALDir(), name)
		info, err := os.Lstat(source)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() || isReparsePoint(info) {
			return errors.Join(err, errors.New("MetaRaft既有pipeline临时对象类型无效"))
		}
		if err := verifyNativeClosed(source); err != nil {
			return err
		}
		destination := filepath.Join(directory.root, "preserved", fmt.Sprintf("%x", directory.runID), name)
		if _, err := os.Lstat(destination); !errors.Is(err, fs.ErrNotExist) {
			return errors.Join(err, errors.New("MetaRaft pipeline临时文件保留目标已存在"))
		}
		if err := os.Rename(source, destination); err != nil {
			return err
		}
	}
	return nil
}

func verifyMetaWALClosed(path string) error {
	if err := verifyNativeClosed(path); err != nil {
		return err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := verifyNativeClosed(filepath.Join(path, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func classifyWALPathError(path string, err error) error {
	var fault *Fault
	if errors.As(err, &fault) {
		return err
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return &Fault{Code: FaultIO, Path: path, Cause: err}
	}
	return &Fault{Code: FaultCorrupt, Path: path, Cause: err}
}

func cloneEntries(entries []raftpb.Entry) []raftpb.Entry {
	if entries == nil {
		return nil
	}
	cloned := make([]raftpb.Entry, len(entries))
	for i := range entries {
		cloned[i] = entries[i]
		cloned[i].Data = bytes.Clone(entries[i].Data)
	}
	return cloned
}

// LogEntryBytes 返回单条日志占用的 MaxLogBytes 预算，空条目也计入固定开销。
func LogEntryBytes(entry raftpb.Entry) int64 {
	return int64(len(entry.Data)) + 32
}

type walPersistPlan struct {
	keep   int
	suffix []raftpb.Entry
	state  raftpb.HardState
	bytes  int64
}

// planPersist 复用已经完整恢复或同步提交的前缀，只校验新条目和候选结尾。
// 出错可以丢弃计划。正式写入与同步成功前，计划不修改原条目或计数。
func (s *walStore) planPersist(nextState raftpb.HardState, entries []raftpb.Entry) (walPersistPlan, error) {
	identity, limits := s.directory.Identity(), s.directory.limits
	if len(entries) > limits.MaxLogEntries {
		return walPersistPlan{}, &Fault{Code: FaultResource, Cause: errors.New("MetaRaft日志条目数超过资源限制")}
	}
	plan := walPersistPlan{keep: len(s.entries), state: s.state, bytes: s.logBytes}
	entryAt := func(offset int) raftpb.Entry {
		if offset < plan.keep {
			return s.entries[offset]
		}
		return plan.suffix[offset-plan.keep]
	}
	corrupt := func(err error) (walPersistPlan, error) {
		return walPersistPlan{}, &Fault{Code: FaultCorrupt, LastTrustedIndex: s.state.Commit, Cause: err}
	}
	for _, entry := range entries {
		count := plan.keep + len(plan.suffix)
		if entry.Index == 0 || entry.Term == 0 || entry.Index > uint64(count)+1 {
			return corrupt(errors.New("MetaRaft日志条目位置或term无效"))
		}
		offset := int(entry.Index - 1)
		if offset < count {
			old := entryAt(offset)
			if reflect.DeepEqual(old, entry) {
				continue
			}
			if entry.Index <= s.state.Commit || entry.Term <= old.Term {
				return corrupt(errors.New("MetaRaft不能覆盖已提交日志或用同代和旧代替换后缀"))
			}
		}
		if offset > 0 && entry.Term < entryAt(offset-1).Term {
			return corrupt(errors.New("MetaRaft日志term发生回退"))
		}
		if err := validateMetaEntry(identity, entry); err != nil {
			return corrupt(err)
		}
		if offset < plan.keep {
			plan.bytes -= finalLogBytes(s.entries[offset:plan.keep]) + finalLogBytes(plan.suffix)
			plan.keep = offset
			plan.suffix = plan.suffix[:0]
		} else if suffixOffset := offset - plan.keep; suffixOffset < len(plan.suffix) {
			plan.bytes -= finalLogBytes(plan.suffix[suffixOffset:])
			plan.suffix = plan.suffix[:suffixOffset]
		}
		plan.suffix = append(plan.suffix, entry)
		plan.bytes += LogEntryBytes(entry)
	}
	count := plan.keep + len(plan.suffix)
	if nextState != (raftpb.HardState{}) {
		if err := validateHardStateTransition(identity, s.state, nextState, uint64(count)); err != nil {
			return corrupt(err)
		}
		plan.state = nextState
	}
	if count > 0 && (count < len(identity.InitialPeers) || entryAt(count-1).Term > plan.state.Term) {
		return corrupt(errors.New("MetaRaft日志尾部term或Bootstrap前缀无效"))
	}
	if count > limits.MaxLogEntries || plan.bytes > limits.MaxLogBytes {
		return walPersistPlan{}, &Fault{Code: FaultResource, LastTrustedIndex: s.state.Commit, Cause: errors.New("MetaRaft日志超过资源限制")}
	}
	return plan, nil
}
