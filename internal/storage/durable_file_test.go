package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type durableTestInfo struct {
	name string
	size int64
	dir  bool
	id   int
}

func (i durableTestInfo) Name() string { return i.name }
func (i durableTestInfo) Size() int64  { return i.size }
func (i durableTestInfo) Mode() os.FileMode {
	if i.dir {
		return os.ModeDir | 0700
	}
	return 0600
}
func (i durableTestInfo) ModTime() time.Time { return time.Time{} }
func (i durableTestInfo) IsDir() bool        { return i.dir }
func (i durableTestInfo) Sys() any           { return i.id }

type durableMemoryFile struct {
	m      *durableMock
	path   string
	offset int
	closes int
	source bool
}

func (f *durableMemoryFile) Read(p []byte) (int, error) {
	if e := f.m.call("read"); e != nil {
		return 0, e
	}
	if f.m.nilRead {
		return 0, nil
	}
	data, ok := f.m.files[f.path]
	if !ok {
		return 0, os.ErrNotExist
	}
	if f.offset == len(data) {
		if f.m.extra != nil && !f.m.extraRead {
			f.m.extraRead = true
			return copy(p, f.m.extra), f.m.extraErr
		}
		if f.m.endErr != nil {
			return 0, errors.Join(io.EOF, f.m.endErr)
		}
		return 0, io.EOF
	}
	n := copy(p, data[f.offset:])
	f.offset += n
	return n, nil
}
func (f *durableMemoryFile) Stat() (os.FileInfo, error) {
	if e := f.m.call("file-stat"); e != nil {
		return nil, e
	}
	data, ok := f.m.files[f.path]
	if !ok {
		return nil, os.ErrNotExist
	}
	return durableTestInfo{name: filepath.Base(f.path), size: int64(len(data)), id: f.m.ids[f.path]}, nil
}
func (f *durableMemoryFile) Sync() error  { return f.m.call("file-sync") }
func (f *durableMemoryFile) Close() error { f.closes++; return f.m.call("file-close") }

type durableMemoryDir struct {
	m      *durableMock
	closes int
}

func (d *durableMemoryDir) Stat() (os.FileInfo, error) {
	if e := d.m.call("dir-stat"); e != nil {
		return nil, e
	}
	return durableTestInfo{name: "parent", dir: true, id: 1}, nil
}
func (d *durableMemoryDir) Sync() error  { return d.m.call("dir-sync") }
func (d *durableMemoryDir) Close() error { d.closes++; return d.m.call("dir-close") }

type durableMock struct {
	files                        map[string][]byte
	ids                          map[string]int
	trace                        []string
	fail                         string
	cause                        error
	failures                     map[string]error
	failAt                       map[string]int
	calls                        map[string]int
	cancelAt                     string
	cancel                       func()
	hook                         func(string) error
	sourceHandles, targetHandles []*durableMemoryFile
	dirs                         []*durableMemoryDir
	dirPath                      string
	extra                        []byte
	extraErr                     error
	endErr                       error
	extraRead                    bool
	nilRead                      bool
	keepSource                   bool
	differentTargetID            bool
	changeParent                 bool
	parentCalls                  int
	blockAt                      string
	blocked                      chan struct{}
	release                      chan struct{}
	blockedOnce                  bool
}

func (m *durableMock) call(s string) error {
	m.trace = append(m.trace, s)
	if m.calls == nil {
		m.calls = make(map[string]int)
	}
	m.calls[s]++
	if m.blockAt == s && m.blocked != nil && !m.blockedOnce {
		m.blockedOnce = true
		close(m.blocked)
		<-m.release
	}
	if m.cancelAt == s && m.cancel != nil {
		m.cancel()
	}
	if e := m.failures[s]; e != nil && (m.failAt[s] == 0 || m.calls[s] == m.failAt[s]) {
		return e
	}
	if m.fail == s {
		return m.cause
	}
	return nil
}
func (m *durableMock) ops() durableFileOps {
	return durableFileOps{
		lstat: func(p string) (os.FileInfo, error) {
			if e := m.call("lstat:" + filepath.Base(p)); e != nil {
				return nil, e
			}
			if p == m.dirPath {
				m.parentCalls++
				id := 1
				if m.changeParent && m.parentCalls > 2 {
					id = 3
				}
				return durableTestInfo{name: filepath.Base(p), dir: true, id: id}, nil
			}
			d, ok := m.files[p]
			if !ok {
				return nil, os.ErrNotExist
			}
			return durableTestInfo{name: filepath.Base(p), size: int64(len(d)), id: m.ids[p]}, nil
		},
		sameFile: func(a, b os.FileInfo) bool {
			x, xok := a.(durableTestInfo)
			y, yok := b.(durableTestInfo)
			return xok && yok && x.id == y.id
		},
		volume: func(p string) (durableVolume, error) {
			if e := m.call("volume"); e != nil {
				return durableVolume{}, e
			}
			root, fileSystem := filepath.VolumeName(p)+string(filepath.Separator), "NTFS"
			if runtime.GOOS == "linux" {
				root, fileSystem = string(filepath.Separator), "ext-family"
			}
			return durableVolume{Root: root, FileSystem: fileSystem, DriveType: 3}, nil
		},
		openDir: func(string) (durableDirectory, error) {
			if e := m.call("open-dir"); e != nil {
				return nil, e
			}
			d := &durableMemoryDir{m: m}
			m.dirs = append(m.dirs, d)
			return d, nil
		},
		openSource: func(p string) (durableFile, error) {
			if e := m.call("open-source"); e != nil {
				return nil, e
			}
			f := &durableMemoryFile{m: m, path: p, source: true}
			m.sourceHandles = append(m.sourceHandles, f)
			return f, nil
		},
		move: func(a, b string) error {
			if e := m.call("move"); e != nil {
				return e
			}
			m.files[b] = m.files[a]
			m.ids[b] = m.ids[a]
			if m.differentTargetID {
				m.ids[b] = 9
			}
			if !m.keepSource {
				delete(m.files, a)
				delete(m.ids, a)
			}
			return nil
		},
		openTarget: func(p string) (durableFile, error) {
			if e := m.call("open-target"); e != nil {
				return nil, e
			}
			f := &durableMemoryFile{m: m, path: p}
			m.targetHandles = append(m.targetHandles, f)
			return f, nil
		},
		stage: func(s string) error {
			if e := m.call("stage:" + s); e != nil {
				return e
			}
			if m.hook != nil {
				return m.hook(s)
			}
			return nil
		},
	}
}
func durableMockFixture(t *testing.T) (context.Context, string, string, SnapshotFile, DurableFileLimits, *durableMock) {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "source.tmp")
	dst := filepath.Join(dir, "target.state")
	data := bytes.Repeat([]byte("snapshot durable publisher"), 4096)
	m := &durableMock{files: map[string][]byte{src: data}, ids: map[string]int{src: 2}, cause: errors.New("injected"), dirPath: dir}
	return context.Background(), src, dst, SnapshotFile{Name: filepath.Base(dst), Size: uint64(len(data)), Checksum: sha256.Sum256(data)}, DurableFileLimits{MaxFileBytes: uint64(len(data))}, m
}
func TestDurableFileArgumentPreflight(t *testing.T) {
	ctx, src, dst, file, l, m := durableMockFixture(t)
	cases := []struct {
		name, src, dst string
		file           SnapshotFile
		lim            DurableFileLimits
		want           error
	}{
		{"relative", "relative", dst, file, l, ErrDurableFileArgument},
		{"same", src, src, file, l, ErrDurableFileArgument},
		{"wrong-name", src, dst, SnapshotFile{Name: "other.state", Size: file.Size, Checksum: file.Checksum}, l, ErrDurableFileArgument},
		{"zero-size", src, dst, SnapshotFile{Name: file.Name, Checksum: file.Checksum}, l, ErrDurableFileArgument},
		{"over-hard-limit", src, dst, file, DurableFileLimits{MaxFileBytes: durableFileHardMax + 1}, ErrDurableFileLimit},
		{"zero-limit", src, dst, file, DurableFileLimits{}, ErrDurableFileLimit},
		{"expected-over-budget", src, dst, file, DurableFileLimits{MaxFileBytes: file.Size - 1}, ErrDurableFileLimit},
		{"bad-target", src, filepath.Join(filepath.Dir(dst), "bad:name"), file, l, ErrDurableFileArgument},
		{"traversal", filepath.Dir(src) + string(filepath.Separator) + ".." + string(filepath.Separator) + filepath.Base(src), dst, file, l, ErrDurableFileArgument},
		{"dot-component", filepath.Dir(src) + string(filepath.Separator) + "." + string(filepath.Separator) + filepath.Base(src), dst, file, l, ErrDurableFileArgument},
		{"device-parent", filepath.Join(filepath.Dir(src), "COM¹", "source.tmp"), dst, file, l, ErrDurableFileArgument},
		{"unc", `\\server\share\source.tmp`, dst, file, l, ErrDurableFileArgument},
		{"device-prefix", `\\.\C:\source.tmp`, dst, file, l, ErrDurableFileArgument},
		{"extended-prefix", `\\?\C:\source.tmp`, dst, file, l, ErrDurableFileArgument},
		{"ads", src, filepath.Dir(dst) + string(filepath.Separator) + "target.state:stream", file, l, ErrDurableFileArgument},
		{"trailing-dot", src, filepath.Dir(dst) + string(filepath.Separator) + "target.state.", file, l, ErrDurableFileArgument},
		{"trailing-space", src, filepath.Dir(dst) + string(filepath.Separator) + "target.state ", file, l, ErrDurableFileArgument},
		{"control-component", filepath.Dir(src) + string(filepath.Separator) + string([]byte{1}) + string(filepath.Separator) + filepath.Base(src), dst, file, l, ErrDurableFileArgument},
		{"invalid-utf8", filepath.Dir(src) + string(filepath.Separator) + string([]byte{0xff}) + string(filepath.Separator) + filepath.Base(src), dst, file, l, ErrDurableFileArgument},
		{"oversized-path", src, filepath.Dir(dst) + string(filepath.Separator) + strings.Repeat("x", 260) + string(filepath.Separator) + "target.state", file, l, ErrDurableFileArgument},
	}
	if volume := filepath.VolumeName(src); len(volume) == 2 {
		cases = append(cases, struct {
			name, src, dst string
			file           SnapshotFile
			lim            DurableFileLimits
			want           error
		}{"numeric-drive", "1:" + src[2:], dst, file, l, ErrDurableFileArgument})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, e := publishDurableFile(ctx, tc.src, tc.dst, tc.file, tc.lim, m.ops())
			if !errors.Is(e, tc.want) || !reflect.DeepEqual(got, DurableFileReport{}) || len(m.trace) != 0 {
				t.Fatalf("预检失败 got=%+v err=%v trace=%v", got, e, m.trace)
			}
		})
	}
}
func TestDurableFileParameterContracts(t *testing.T) {
	ctx, src, dst, file, l, m := durableMockFixture(t)
	if DefaultDurableFileLimits().MaxFileBytes != 128<<20 {
		t.Fatal("默认预算与协议不符")
	}
	for _, bound := range []uint64{1, durableFileHardMax} {
		candidate := file
		candidate.Size = bound
		if err := validateDurablePaths(src, dst, candidate, DurableFileLimits{MaxFileBytes: bound}); err != nil {
			t.Fatalf("合法预算边界被拒绝: %d %v", bound, err)
		}
	}
	for _, public := range []bool{false, true} {
		var got DurableFileReport
		var err error
		if public {
			got, err = PublishDurableFile(nil, src, dst, file, l)
		} else {
			got, err = publishDurableFile(nil, src, dst, file, l, m.ops())
		}
		if !errors.Is(err, ErrDurableFileArgument) || got != (DurableFileReport{}) || len(m.trace) != 0 {
			t.Fatalf("nil ctx 进入 I/O 或非零结果: %+v %v", got, err)
		}
	}
	for _, omit := range []string{"lstat", "same-file", "volume", "directory", "source", "move", "target"} {
		t.Run("missing-"+omit, func(t *testing.T) {
			ops := m.ops()
			switch omit {
			case "lstat":
				ops.lstat = nil
			case "same-file":
				ops.sameFile = nil
			case "volume":
				ops.volume = nil
			case "directory":
				ops.openDir = nil
			case "source":
				ops.openSource = nil
			case "move":
				ops.move = nil
			case "target":
				ops.openTarget = nil
			}
			got, err := publishDurableFile(ctx, src, dst, file, l, ops)
			if !errors.Is(err, ErrDurableFileArgument) || got != (DurableFileReport{}) || len(m.trace) != 0 {
				t.Fatalf("缺操作进入 I/O: %+v %v trace=%v", got, err, m.trace)
			}
		})
	}
	names := []string{"NUL.state", "COM1.tmp", "LPT9.state", strings.Repeat("a", 129)}
	if runtime.GOOS == "windows" {
		names = append([]string{"SOURCE.TMP"}, names...)
	}
	for _, name := range names {
		t.Run("name-"+name, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			candidate := file
			candidate.Name = name
			got, err := publishDurableFile(ctx, src, filepath.Join(filepath.Dir(dst), name), candidate, l, m.ops())
			if !errors.Is(err, ErrDurableFileArgument) || got != (DurableFileReport{}) || len(m.trace) != 0 {
				t.Fatalf("名称歧义进入 I/O: %+v %v", got, err)
			}
		})
	}
	components := []string{"bad\"parent", "bad<parent", "bad>parent", "bad|parent", "bad?parent", "bad*parent", "bad:parent", "tail.", "tail ", "NUL.dir", "LPT².dir", "bad\x00parent"}
	if runtime.GOOS == "linux" {
		components = []string{"bad\x00parent", strings.Repeat("界", 86)}
	}
	for _, component := range components {
		t.Run("component", func(t *testing.T) {
			ctx, src, _, file, l, m := durableMockFixture(t)
			parent := filepath.Join(filepath.Dir(src), component)
			got, err := publishDurableFile(ctx, filepath.Join(parent, "source.tmp"), filepath.Join(parent, file.Name), file, l, m.ops())
			if !errors.Is(err, ErrDurableFileArgument) || got != (DurableFileReport{}) || len(m.trace) != 0 {
				t.Fatalf("父组件歧义进入 I/O: %+v %v", got, err)
			}
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, public := range []bool{false, true} {
		var got DurableFileReport
		var err error
		if public {
			got, err = PublishDurableFile(canceled, src, dst, file, l)
		} else {
			got, err = publishDurableFile(canceled, src, dst, file, l, m.ops())
		}
		if !errors.Is(err, context.Canceled) || got != (DurableFileReport{}) || len(m.trace) != 0 {
			t.Fatalf("已取消仍进入 I/O: %+v %v", got, err)
		}
	}
}
func TestDurableFileMixedAbsencePreservesCause(t *testing.T) {
	for _, afterMove := range []bool{false, true} {
		t.Run("absence", func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			ops := m.ops()
			base := ops.lstat
			armed := !afterMove
			cause := errors.New("缺失错误同时包含真实 I/O")
			ops.stage = func(stage string) error {
				if stage == "directory-synced" {
					armed = true
				}
				return nil
			}
			ops.lstat = func(path string) (os.FileInfo, error) {
				if armed && ((!afterMove && path == dst) || (afterMove && path == src)) {
					return nil, errors.Join(os.ErrNotExist, cause)
				}
				return base(path)
			}
			got, err := publishDurableFile(ctx, src, dst, file, l, ops)
			if !errors.Is(err, cause) || !errors.Is(err, os.ErrNotExist) || !errors.Is(err, ErrDurableFileIO) || got.RenameAttempted != afterMove || got.File != (SnapshotFile{}) || errors.Is(err, ErrDurableFileUnknown) != afterMove {
				t.Fatalf("混合缺失错误被当作纯缺失: %+v %v", got, err)
			}
		})
	}
}
func TestDurableFileMockOrderAndSuccess(t *testing.T) {
	ctx, src, dst, file, l, m := durableMockFixture(t)
	var stages []string
	m.hook = func(s string) error { stages = append(stages, s); return nil }
	got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
	if e != nil {
		t.Fatal(e)
	}
	if got.File != file || !got.RenameAttempted || got.CloseUncertain || got.LastCompleted != "complete" {
		t.Fatalf("成功报告错误: %+v", got)
	}
	want := []string{"source-opened", "source-verified", "source-synced", "source-closed", "renamed", "directory-synced", "target-verified"}
	if !reflect.DeepEqual(stages, want) || len(m.sourceHandles) != 1 || m.sourceHandles[0].closes != 1 || len(m.targetHandles) != 1 || m.targetHandles[0].closes != 1 || len(m.dirs) != 1 || m.dirs[0].closes != 1 {
		t.Fatalf("顺序或关闭次数错误 stages=%v src=%v target=%v dirs=%v", stages, m.sourceHandles, m.targetHandles, m.dirs)
	}
	ordered := []string{"open-dir", "open-source", "file-stat", "read", "file-sync", "file-close", "move", "dir-sync", "open-target", "file-stat", "read", "file-stat", "file-close", "dir-close"}
	pos := 0
	for _, step := range m.trace {
		if step == ordered[pos] {
			pos++
			if pos == len(ordered) {
				break
			}
		}
	}
	if pos != len(ordered) {
		t.Fatalf("真实调用次序不满足读/同步/关闭/Move/Flush/复验: trace=%v missing=%q", m.trace, ordered[pos])
	}
	if _, ok := m.files[src]; ok {
		t.Fatal("成功后源仍存在")
	}
	if !bytes.Equal(m.files[dst], bytes.Repeat([]byte("snapshot durable publisher"), 4096)) {
		t.Fatal("目标内容不匹配")
	}
}
func TestDurableFileExistingTargetAndBadSource(t *testing.T) {
	for _, bad := range []string{"target", "checksum", "size"} {
		t.Run(bad, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			if bad == "target" {
				m.files[dst] = []byte("old")
				m.ids[dst] = 9
			}
			if bad == "checksum" {
				file.Checksum[0] ^= 0xff
			}
			if bad == "size" {
				file.Size++
				l.MaxFileBytes = file.Size + 1
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
			if e == nil || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("坏输入被接纳 %+v %v", got, e)
			}
			if bad == "target" {
				if !errors.Is(e, ErrDurableFileConflict) || !bytes.Equal(m.files[dst], []byte("old")) {
					t.Fatal("目标碰撞污染原目标", e)
				}
			}
			if bad != "target" && !errors.Is(e, ErrDurableFileFormat) {
				t.Fatalf("源不匹配分类错误 %v", e)
			}
			if !bytes.Equal(m.files[src], bytes.Repeat([]byte("snapshot durable publisher"), 4096)) {
				t.Fatal("源被改")
			}
		})
	}
}
func TestDurableFileStageFailures(t *testing.T) {
	stages := []string{"source-opened", "source-verified", "source-synced", "source-closed", "renamed", "directory-synced", "target-verified"}
	for i, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			cause := errors.New("hook " + stage)
			m.hook = func(s string) error {
				if s == stage {
					return cause
				}
				return nil
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
			if !errors.Is(e, cause) || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("hook cause/zero result lost %+v %v", got, e)
			}
			if i >= 4 && (!got.RenameAttempted || !errors.Is(e, ErrDurableFileUnknown)) {
				t.Fatalf("移动后未归Unknown: %+v %v", got, e)
			}
			if i < 4 && got.RenameAttempted {
				t.Fatal("移动前hook错误仍Move")
			}
		})
	}
}
func TestDurableFileOperationFailuresAndCleanup(t *testing.T) {
	cases := []struct {
		name, op  string
		at        int
		afterMove bool
	}{{"volume", "volume", 1, false}, {"parent-initial", "parent-lstat", 1, false}, {"target-parent-initial", "parent-lstat", 2, false}, {"open-directory", "open-dir", 1, false}, {"directory-stat", "dir-stat", 1, false}, {"target-precheck", "lstat:target.state", 1, false}, {"source-precheck", "lstat:source.tmp", 1, false}, {"open-source", "open-source", 1, false}, {"source-stat", "file-stat", 1, false}, {"source-stat-after-hash", "file-stat", 2, false}, {"read", "read", 1, false}, {"source-path-after-read", "lstat:source.tmp", 2, false}, {"source-sync", "file-sync", 1, false}, {"source-close", "file-close", 1, false}, {"move", "move", 1, true}, {"directory-flush", "dir-sync", 1, true}, {"open-target", "open-target", 1, true}, {"target-stat", "file-stat", 3, true}, {"target-read", "read", 4, true}, {"target-stat-after-hash", "file-stat", 4, true}, {"target-path", "lstat:target.state", 2, true}, {"target-path-after-hash", "lstat:target.state", 3, true}, {"source-missing-check", "lstat:source.tmp", 3, true}, {"directory-stat-after-move", "dir-stat", 2, true}, {"parent-lstat-after-move", "parent-lstat", 3, true}, {"target-close", "file-close", 2, true}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			cause := errors.New("native " + tc.name)
			key := tc.op
			if key == "parent-lstat" {
				key = "lstat:" + filepath.Base(m.dirPath)
			}
			m.failures = map[string]error{key: cause}
			m.failAt = map[string]int{key: tc.at}
			got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
			expectedClass := ErrDurableFileIO
			if tc.op == "volume" {
				expectedClass = ErrDurableFileUnsupported
			}
			if !errors.Is(e, expectedClass) {
				t.Fatalf("原生错误类别错误: point=%s err=%v", tc.name, e)
			}
			if !errors.Is(e, cause) || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("native错误丢失或报告非零 %+v %v", got, e)
			}
			expectUnknown := tc.afterMove || tc.op == "file-close"
			if expectUnknown != errors.Is(e, ErrDurableFileUnknown) || got.RenameAttempted != tc.afterMove {
				t.Fatalf("Move/Close边界分类错误 %+v %v", got, e)
			}
			for _, f := range m.sourceHandles {
				if f.closes != 1 {
					t.Fatalf("source close次数=%d", f.closes)
				}
			}
			for _, f := range m.targetHandles {
				if f.closes != 1 {
					t.Fatalf("target close次数=%d", f.closes)
				}
			}
			for _, d := range m.dirs {
				if d.closes != 1 {
					t.Fatalf("directory close次数=%d", d.closes)
				}
			}
		})
	}
}
func TestDurableFileVolumeEvidenceIsFailClosed(t *testing.T) {
	for _, mode := range []string{"network-drive", "non-ntfs", "query-error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			ops := m.ops()
			cause := errors.New("volume query cause")
			ops.volume = func(string) (durableVolume, error) {
				switch mode {
				case "network-drive":
					return durableVolume{Root: "Z:\\", FileSystem: "NTFS", DriveType: 4}, nil
				case "non-ntfs":
					return durableVolume{Root: "C:\\", FileSystem: "ReFS", DriveType: 3}, nil
				default:
					return durableVolume{}, cause
				}
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, ops)
			if !errors.Is(e, ErrDurableFileUnsupported) || mode == "query-error" && !errors.Is(e, cause) || !reflect.DeepEqual(got, DurableFileReport{}) || len(m.dirs) != 0 {
				t.Fatalf("卷能力证据不fail-closed %+v %v dirs=%d", got, e, len(m.dirs))
			}
		})
	}
}
func TestDurableFileAcquisitionPartialAndTypedNil(t *testing.T) {
	for _, which := range []string{"directory", "source", "target"} {
		t.Run(which, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			ops := m.ops()
			cause := errors.New("resource and error")
			var heldFile *durableMemoryFile
			var heldDir *durableMemoryDir
			switch which {
			case "directory":
				base := ops.openDir
				ops.openDir = func(p string) (durableDirectory, error) {
					d, e := base(p)
					heldDir = d.(*durableMemoryDir)
					return d, errors.Join(cause, e)
				}
			case "source":
				base := ops.openSource
				ops.openSource = func(p string) (durableFile, error) {
					f, e := base(p)
					heldFile = f.(*durableMemoryFile)
					return f, errors.Join(cause, e)
				}
			case "target":
				base := ops.openTarget
				ops.openTarget = func(p string) (durableFile, error) {
					f, e := base(p)
					heldFile = f.(*durableMemoryFile)
					return f, errors.Join(cause, e)
				}
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, ops)
			closed := heldDir != nil && heldDir.closes == 1 || heldFile != nil && heldFile.closes == 1
			if !errors.Is(e, cause) || !closed || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("partial %s acquire未接管并关闭: %+v %v dir=%+v file=%+v", which, got, e, heldDir, heldFile)
			}
		})
	}
	for _, kind := range []string{"typed-nil", "literal-nil"} {
		for _, which := range []string{"directory", "source", "target"} {
			t.Run(kind+"-"+which, func(t *testing.T) {
				_, src, dst, file, l, m := durableMockFixture(t)
				ops := m.ops()
				switch which {
				case "directory":
					ops.openDir = func(string) (durableDirectory, error) {
						if kind == "literal-nil" {
							return nil, nil
						}
						var d *durableMemoryDir
						return d, nil
					}
				case "source":
					ops.openSource = func(string) (durableFile, error) {
						if kind == "literal-nil" {
							return nil, nil
						}
						var f *durableMemoryFile
						return f, nil
					}
				case "target":
					ops.openTarget = func(string) (durableFile, error) {
						if kind == "literal-nil" {
							return nil, nil
						}
						var f *durableMemoryFile
						return f, nil
					}
				}
				got, e := publishDurableFile(context.Background(), src, dst, file, l, ops)
				if e == nil || !reflect.DeepEqual(got.File, SnapshotFile{}) {
					t.Fatalf("typed nil %s 被接纳 %+v %v", which, got, e)
				}
			})
		}
	}
}
func TestDurableFileCloseErrorsAreUnknown(t *testing.T) {
	for _, which := range []string{"source", "target", "directory"} {
		t.Run(which, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			cause := errors.New("close cause")
			ops := m.ops()
			switch which {
			case "source":
				base := ops.openSource
				ops.openSource = func(p string) (durableFile, error) {
					f, e := base(p)
					return &durableCloseError{durableFile: f, cause: cause}, e
				}
			case "target":
				base := ops.openTarget
				ops.openTarget = func(p string) (durableFile, error) {
					f, e := base(p)
					return &durableCloseError{durableFile: f, cause: cause}, e
				}
			case "directory":
				base := ops.openDir
				ops.openDir = func(p string) (durableDirectory, error) {
					d, e := base(p)
					return &durableDirCloseError{durableDirectory: d, cause: cause}, e
				}
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, ops)
			if !errors.Is(e, cause) || !errors.Is(e, ErrDurableFileUnknown) || !got.CloseUncertain || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("Close结果错误 %+v %v", got, e)
			}
		})
	}
}
func TestDurableFileCleanupPreservesMultipleCausesAndLateCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, src, dst, file, l, m := durableMockFixture(t)
	primary := errors.New("primary read failure")
	sourceClose := errors.New("source close failure")
	dirClose := errors.New("directory close failure")
	m.failures = map[string]error{"read": primary, "file-close": sourceClose, "dir-close": dirClose}
	m.cancelAt = "file-close"
	m.cancel = cancel
	got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
	for _, cause := range []error{primary, sourceClose, dirClose, context.Canceled, ErrDurableFileUnknown} {
		if !errors.Is(e, cause) {
			t.Fatalf("cleanup遗漏cause %v in %v", cause, e)
		}
	}
	if !got.CloseUncertain || got.RenameAttempted || !reflect.DeepEqual(got.File, SnapshotFile{}) || len(m.sourceHandles) != 1 || m.sourceHandles[0].closes != 1 || len(m.dirs) != 1 || m.dirs[0].closes != 1 {
		t.Fatalf("cleanup归属/报告错误 %+v %v", got, e)
	}
}

type durableCloseError struct {
	durableFile
	cause error
}

func (f *durableCloseError) Close() error { return errors.Join(f.durableFile.Close(), f.cause) }

type durableDirCloseError struct {
	durableDirectory
	cause error
}

func (d *durableDirCloseError) Close() error { return errors.Join(d.durableDirectory.Close(), d.cause) }
func TestDurableFileGrowthIdentityAndParentChanges(t *testing.T) {
	for _, mode := range []string{"growth", "file-id", "source-remains", "parent-changes"} {
		t.Run(mode, func(t *testing.T) {
			ctx, src, dst, file, l, m := durableMockFixture(t)
			switch mode {
			case "growth":
				m.extra = []byte{0}
			case "file-id":
				m.differentTargetID = true
			case "source-remains":
				m.keepSource = true
			}
			if mode == "parent-changes" {
				m.hook = func(stage string) error {
					if stage == "renamed" {
						m.changeParent = true
					}
					return nil
				}
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
			if e == nil || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("身份/长度异常未拒绝 %+v %v", got, e)
			}
			if mode == "growth" {
				if got.RenameAttempted || errors.Is(e, ErrDurableFileUnknown) || !errors.Is(e, ErrDurableFileFormat) {
					t.Fatalf("Move前增长未按Format失败 %+v %v", got, e)
				}
			} else if !got.RenameAttempted || !errors.Is(e, ErrDurableFileUnknown) || !errors.Is(e, ErrDurableFileConflict) {
				t.Fatalf("Move后身份冲突分类错误 %+v %v", got, e)
			}
		})
	}
}
func TestDurableFileZeroNilReadIsBounded(t *testing.T) {
	ctx, src, dst, file, l, m := durableMockFixture(t)
	m.nilRead = true
	got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
	if !errors.Is(e, io.ErrNoProgress) || got.RenameAttempted || !reflect.DeepEqual(got.File, SnapshotFile{}) {
		t.Fatalf("0,nil读取未有限失败 %+v %v", got, e)
	}
}
func TestDurableFileHashPreservesReadCauses(t *testing.T) {
	for _, tc := range []struct {
		name string
		eof  bool
	}{{"extra-bytes-with-cause", false}, {"joined-eof-cause", true}} {
		t.Run(tc.name, func(t *testing.T) {
			_, src, _, file, _, m := durableMockFixture(t)
			cause := errors.New("distinct reader failure")
			if tc.eof {
				m.endErr = cause
			} else {
				m.extra = []byte{1}
				m.extraErr = cause
			}
			f := &durableMemoryFile{m: m, path: src}
			got, err := hashDurable(context.Background(), f, file.Size)
			if !errors.Is(err, cause) || tc.eof != errors.Is(err, io.EOF) || got != ([32]byte{}) {
				t.Fatalf("hash读取cause被丢弃或误成功: sum=%x err=%v", got, err)
			}
			if !tc.eof && !errors.Is(err, ErrDurableFileFormat) {
				t.Fatalf("额外字节未按Format返回并保cause: %v", err)
			}
		})
	}
}
func TestDurableFileCancellationAtEveryStage(t *testing.T) {
	stages := []string{"source-opened", "source-verified", "source-synced", "source-closed", "renamed", "directory-synced", "target-verified"}
	for index, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, src, dst, file, l, m := durableMockFixture(t)
			m.hook = func(s string) error {
				if s == stage {
					cancel()
				}
				return nil
			}
			got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
			if !errors.Is(e, context.Canceled) || got.RenameAttempted != (index >= 4) || !reflect.DeepEqual(got.File, SnapshotFile{}) {
				t.Fatalf("阶段取消未分流 %+v %v", got, e)
			}
			if index >= 4 && !errors.Is(e, ErrDurableFileUnknown) {
				t.Fatalf("移动后阶段取消缺Unknown %v", e)
			}
		})
	}
}
func TestDurableFileBlockingCallsWaitForRealReturn(t *testing.T) {
	for _, point := range []string{"file-sync", "move", "dir-sync", "file-close", "dir-close"} {
		t.Run(point, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, src, dst, file, l, m := durableMockFixture(t)
			m.blockAt = point
			m.blocked = make(chan struct{})
			m.release = make(chan struct{})
			var once sync.Once
			done := make(chan error, 1)
			exited := make(chan struct{})
			defer func() {
				once.Do(func() { close(m.release) })
				select {
				case <-exited:
				case <-time.After(3 * time.Second):
					t.Error("清理时workflow未退出")
				}
			}()
			go func() {
				defer close(exited)
				_, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
				done <- e
			}()
			select {
			case <-m.blocked:
			case <-time.After(3 * time.Second):
				t.Fatal("未进入阻塞native操作")
			}
			cancel()
			select {
			case e := <-done:
				t.Fatalf("native实际返回前workflow提前退出: %v", e)
			case <-time.After(50 * time.Millisecond):
			}
			once.Do(func() { close(m.release) })
			select {
			case e := <-done:
				if !errors.Is(e, context.Canceled) {
					t.Fatalf("释放后取消cause缺失: %v", e)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("释放后未等待完成")
			}
		})
	}
}
func TestDurableFileMoveErrorAndCancellation(t *testing.T) {
	t.Run("move-changed-result", func(t *testing.T) {
		ctx, src, dst, file, l, m := durableMockFixture(t)
		ops := m.ops()
		cause := errors.New("move returned after rename")
		base := ops.move
		ops.move = func(a, b string) error { _ = base(a, b); return cause }
		got, e := publishDurableFile(ctx, src, dst, file, l, ops)
		if !errors.Is(e, cause) || !errors.Is(e, ErrDurableFileUnknown) || !got.RenameAttempted {
			t.Fatalf("Move unknown错误丢失 %+v %v", got, e)
		}
	})
	t.Run("cancel-before-move", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, src, dst, file, l, m := durableMockFixture(t)
		m.hook = func(s string) error {
			if s == "source-verified" {
				cancel()
			}
			return nil
		}
		got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
		if !errors.Is(e, context.Canceled) || got.RenameAttempted || !reflect.DeepEqual(got.File, SnapshotFile{}) {
			t.Fatalf("前置取消错误 %+v %v", got, e)
		}
	})
	t.Run("cancel-after-move", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, src, dst, file, l, m := durableMockFixture(t)
		m.hook = func(s string) error {
			if s == "renamed" {
				cancel()
			}
			return nil
		}
		got, e := publishDurableFile(ctx, src, dst, file, l, m.ops())
		if !errors.Is(e, ErrDurableFileUnknown) || !errors.Is(e, context.Canceled) || !got.RenameAttempted {
			t.Fatalf("迟到取消错误 %+v %v", got, e)
		}
	})
}

func durableRequireLinuxAMD64(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("仅在 Linux/amd64 上验证原生耐久文件行为")
	}
}

func durableLinuxRealPair(t *testing.T, dir, sourceName string, body []byte) (string, string, SnapshotFile, DurableFileLimits) {
	t.Helper()
	src := filepath.Join(dir, sourceName)
	dst := filepath.Join(dir, "g-0123456789abcdef0123456789abcdef.state")
	if err := os.WriteFile(src, body, 0600); err != nil {
		t.Fatal(err)
	}
	return src, dst, SnapshotFile{Name: filepath.Base(dst), Size: uint64(len(body)), Checksum: sha256.Sum256(body)}, DurableFileLimits{MaxFileBytes: uint64(len(body))}
}

func durableLinuxCheckSnapshot(t *testing.T, path string, want SnapshotFile) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	n, readErr := io.Copy(h, f)
	closeErr := f.Close()
	if err = errors.Join(readErr, closeErr); err != nil {
		t.Fatal(err)
	}
	if uint64(n) != want.Size || !bytes.Equal(h.Sum(nil), want.Checksum[:]) {
		t.Fatalf("真实文件与SnapshotFile不一致 size=%d sha=%x", n, h.Sum(nil))
	}
}

func TestDurableFileLinuxRealVolumeAndPublish(t *testing.T) {
	durableRequireLinuxAMD64(t)
	dir := t.TempDir()
	body := bytes.Repeat([]byte("linux durable snapshot file"), 4096)
	src, dst, want, limits := durableLinuxRealPair(t, dir, "source.tmp", body)
	sourceInfo, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	report, err := PublishDurableFile(context.Background(), src, dst, want, limits)
	if err != nil {
		t.Fatalf("Linux真实发布失败: %+v %v", report, err)
	}
	if report.File != want || !report.RenameAttempted || report.CloseUncertain || report.LastCompleted != "complete" {
		t.Fatalf("Linux真实发布报告错误: %+v", report)
	}
	target, err := os.Open(dst)
	if err != nil {
		t.Fatal(err)
	}
	targetInfo, statErr := target.Stat()
	closeErr := target.Close()
	if err = errors.Join(statErr, closeErr); err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(sourceInfo, targetInfo) {
		t.Fatalf("发布前后文件身份不一致 source=%v target=%v", sourceInfo, targetInfo)
	}
	durableLinuxCheckSnapshot(t, dst, want)
	if _, err = os.Lstat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("源文件仍存在: %v", err)
	}
}

func TestDurableFileLinuxAllowsPosixParentComponents(t *testing.T) {
	durableRequireLinuxAMD64(t)
	dir := t.TempDir()
	parent := filepath.Join(dir, "NUL:parent")
	if err := os.Mkdir(parent, 0700); err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("linux POSIX parent component"), 1024)
	src, dst, want, limits := durableLinuxRealPair(t, parent, "source.tmp", body)
	report, err := PublishDurableFile(context.Background(), src, dst, want, limits)
	if err != nil || report.File != want || !report.RenameAttempted || report.LastCompleted != "complete" {
		t.Fatalf("Linux合法POSIX父组件发布失败: %+v %v", report, err)
	}
	durableLinuxCheckSnapshot(t, dst, want)
	if _, err := os.Lstat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Linux合法POSIX父组件发布后源仍存在: %v", err)
	}
}

func TestDurableFileLinuxRejectsReparseAncestor(t *testing.T) {
	durableRequireLinuxAMD64(t)
	root := t.TempDir()
	realParent := filepath.Join(root, "real", "child")
	if err := os.MkdirAll(realParent, 0700); err != nil {
		t.Fatal(err)
	}
	redirect := filepath.Join(root, "redirect")
	if err := os.Symlink(filepath.Join(root, "real"), redirect); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(redirect, "child")
	body := bytes.Repeat([]byte("symlink ancestor must be rejected"), 256)
	src, dst, want, limits := durableLinuxRealPair(t, dir, "source.tmp", body)
	report, err := PublishDurableFile(context.Background(), src, dst, want, limits)
	if err == nil || report.RenameAttempted || report.File != (SnapshotFile{}) {
		t.Fatalf("Linux软链接祖先未拒绝: %+v %v", report, err)
	}
	durableLinuxCheckSnapshot(t, src, want)
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("拒绝软链接祖先时目标意外创建: %v", err)
	}
}

func TestDurableFileLinuxTargetCollisionPreservesBothFiles(t *testing.T) {
	durableRequireLinuxAMD64(t)
	dir := t.TempDir()
	body := bytes.Repeat([]byte("linux durable collision source"), 1024)
	src, dst, want, limits := durableLinuxRealPair(t, dir, "source.tmp", body)
	old := []byte("pre-existing target must not change")
	if err := os.WriteFile(dst, old, 0600); err != nil {
		t.Fatal(err)
	}
	report, err := PublishDurableFile(context.Background(), src, dst, want, limits)
	got, readErr := os.ReadFile(dst)
	if !errors.Is(err, ErrDurableFileConflict) || report.RenameAttempted || report.File != (SnapshotFile{}) || readErr != nil || !bytes.Equal(got, old) {
		t.Fatalf("Linux目标碰撞报告或原目标错误: %+v %v %v", report, err, readErr)
	}
	durableLinuxCheckSnapshot(t, src, want)
}

func TestDurableFileLinuxConcurrentTargetCollisionIsNoReplace(t *testing.T) {
	durableRequireLinuxAMD64(t)
	dir := t.TempDir()
	bodyA := bytes.Repeat([]byte("linux concurrent publisher A"), 2048)
	bodyB := bytes.Repeat([]byte("linux concurrent publisher B"), 2048)
	srcA, dst, wantA, limitsA := durableLinuxRealPair(t, dir, "source-a.tmp", bodyA)
	srcB, _, wantB, limitsB := durableLinuxRealPair(t, dir, "source-b.tmp", bodyB)
	// 上一个辅助函数会重用目标名；此处目标必须在竞争开始前不存在。
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("竞争测试目标意外存在: %v", err)
	}

	type result struct {
		report DurableFileReport
		err    error
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		results[0].report, results[0].err = PublishDurableFile(context.Background(), srcA, dst, wantA, limitsA)
	}()
	go func() {
		defer wg.Done()
		results[1].report, results[1].err = PublishDurableFile(context.Background(), srcB, dst, wantB, limitsB)
	}()
	wg.Wait()

	winner := -1
	for i, result := range results {
		if result.err == nil {
			if winner != -1 {
				t.Fatalf("目标竞争出现两个成功发布: first=%+v second=%+v", results[winner], result)
			}
			winner = i
		}
	}
	if winner == -1 {
		t.Fatalf("目标竞争没有成功发布: %+v", results)
	}
	loser := 1 - winner
	if (!errors.Is(results[loser].err, ErrDurableFileConflict) && !errors.Is(results[loser].err, os.ErrExist)) || results[loser].report.File != (SnapshotFile{}) {
		t.Fatalf("目标竞争失败方未分类为发布前冲突: %+v", results[loser])
	}
	if results[loser].report.RenameAttempted {
		if !errors.Is(results[loser].err, ErrDurableFileUnknown) {
			t.Fatalf("renameat2已尝试但失败方缺少UNKNOWN: %+v", results[loser])
		}
	} else if errors.Is(results[loser].err, ErrDurableFileUnknown) {
		t.Fatalf("未尝试rename的前置冲突不应标记UNKNOWN: %+v", results[loser])
	}
	want := wantA
	if winner == 1 {
		want = wantB
	}
	durableLinuxCheckSnapshot(t, dst, want)
	if _, err := os.Lstat([]string{srcA, srcB}[winner]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("成功方源文件仍存在: winner=%d err=%v", winner, err)
	}
	if _, err := os.Lstat([]string{srcA, srcB}[loser]); err != nil {
		t.Fatalf("失败方源文件未保留: loser=%d err=%v", loser, err)
	}
}
