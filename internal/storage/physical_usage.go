package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	ErrPhysicalUsageArgument = errors.New("物理量采样参数无效")
	ErrPhysicalUsageLimit    = errors.New("物理量采样预算无效")
	ErrPhysicalUsageUnsafe   = errors.New("物理量采样路径不安全")
)

const (
	physicalUsageMaxEntries   = 65536
	physicalUsageMaxDepth     = 3
	physicalUsageMaxPathBytes = 4096
	physicalUsageMaxTimeout   = 250 * time.Millisecond
	physicalUsageChunkSize    = 256
)

type PhysicalUsageLimits struct {
	MaxEntries   int
	MaxDepth     int
	MaxPathBytes int
	Timeout      time.Duration
}

type UsageValue struct {
	Bytes uint64
	Known bool
}

type PhysicalUsage struct {
	StartedAt        time.Time
	FinishedAt       time.Time
	WAL              UsageValue
	ActiveState      UsageValue
	LiveBody         UsageValue
	RetainedSnapshot UsageValue
	DiskAvailable    UsageValue
	ReferencedBody   UsageValue
	ReclaimableBody  UsageValue
}

type ActiveUsagePaths struct {
	StatePath string
	BodyDir   string
}

type physicalUsageProgressKey struct{}

// WithPhysicalUsageProgress为测试注入固定阶段屏障，不传递任何本地路径。
func WithPhysicalUsageProgress(ctx context.Context, progress func(string) error) context.Context {
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, physicalUsageProgressKey{}, progress)
}

// PhysicalPath返回打开StateStore时固定的实际数据库路径。
func (s *StateStore) PhysicalPath() string {
	if s == nil || s.db == nil {
		return ""
	}
	return s.db.Path()
}

type physicalUsageBudget struct {
	ctx        context.Context
	deadline   time.Time
	maxEntries int
	entries    int
	maxDepth   int
	maxPath    int
}

func (b *physicalUsageBudget) check(path string, depth int) error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if time.Now().After(b.deadline) || depth > b.maxDepth || len(path) > b.maxPath {
		return ErrPhysicalUsageLimit
	}
	return nil
}

func (b *physicalUsageBudget) count(path string, depth int) error {
	if err := b.check(path, depth); err != nil {
		return err
	}
	if b.entries >= b.maxEntries {
		return ErrPhysicalUsageLimit
	}
	b.entries++
	return nil
}

// ObservePhysicalUsage按目录操作租约采集实际文件元数据；各类失败均不返回部分字节数。
func (d *Directory) ObservePhysicalUsage(ctx context.Context, active ActiveUsagePaths, limits PhysicalUsageLimits) (usage PhysicalUsage, retErr error) {
	if d == nil || ctx == nil {
		return usage, ErrPhysicalUsageArgument
	}
	if limits.MaxEntries < 1 || limits.MaxEntries > physicalUsageMaxEntries || limits.MaxDepth < 1 || limits.MaxDepth > physicalUsageMaxDepth || limits.MaxPathBytes < 1 || limits.MaxPathBytes > physicalUsageMaxPathBytes || limits.Timeout <= 0 || limits.Timeout > physicalUsageMaxTimeout {
		return usage, ErrPhysicalUsageLimit
	}
	lease, err := d.AcquireOperation()
	if err != nil {
		return usage, err
	}
	defer func() { retErr = errors.Join(retErr, lease.Close()) }()
	started := time.Now()
	deadline := started.Add(limits.Timeout)
	bounded, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	usage.StartedAt = started
	if progress, _ := ctx.Value(physicalUsageProgressKey{}).(func(string) error); progress != nil {
		if progress("scan-started") != nil {
			usage.FinishedAt = time.Now()
			return usage, nil
		}
	}
	root := filepath.Clean(d.root)
	activeRoot := filepath.Clean(d.RunDir())
	budget := &physicalUsageBudget{ctx: bounded, deadline: deadline, maxEntries: limits.MaxEntries, maxDepth: limits.MaxDepth, maxPath: limits.MaxPathBytes}
	usage.WAL = scanWAL(filepath.Join(root, "wal"), budget)
	if active.StatePath != "" {
		usage.ActiveState = scanActiveFile(activeRoot, filepath.Clean(active.StatePath), budget)
	}
	if active.BodyDir != "" {
		usage.LiveBody = scanActiveBody(activeRoot, filepath.Clean(active.BodyDir), budget)
	}
	usage.RetainedSnapshot = scanSnapshotRepository(filepath.Join(root, "snapshots"), budget)
	if bounded.Err() == nil && time.Now().Before(deadline) {
		if value, diskErr := diskAvailable(root); diskErr == nil && bounded.Err() == nil && time.Now().Before(deadline) {
			usage.DiskAvailable = UsageValue{Bytes: value, Known: true}
		}
	}
	// 引用关系和GC许可不能从只读文件尺寸推断，持续显式未知。
	usage.ReferencedBody, usage.ReclaimableBody = UsageValue{}, UsageValue{}
	usage.FinishedAt = time.Now()
	return usage, nil
}

func scanActiveFile(run, path string, b *physicalUsageBudget) UsageValue {
	if path == "" || !insideRun(run, path) || !safePhysicalPath(run, path, false, b) {
		return UsageValue{}
	}
	if err := b.count(path, 1); err != nil {
		return UsageValue{}
	}
	info, err := os.Lstat(path)
	if b.check(path, 0) != nil {
		return UsageValue{}
	}
	if err != nil || !info.Mode().IsRegular() || isReparse(info) || info.Size() < 0 {
		return UsageValue{}
	}
	if b.check(path, 0) != nil {
		return UsageValue{}
	}
	return UsageValue{Bytes: uint64(info.Size()), Known: true}
}

func scanActiveBody(run, path string, b *physicalUsageBudget) UsageValue {
	if path == "" || !insideRun(run, path) || !safePhysicalPath(run, path, true, b) {
		return UsageValue{}
	}
	rel, err := filepath.Rel(run, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return UsageValue{}
	}
	depth := len(strings.Split(rel, string(filepath.Separator)))
	bytes, err := scanTree(path, b, depth, func(name string, isDir bool) bool {
		return !isDir && validSegmentName(name)
	})
	if err != nil {
		return UsageValue{}
	}
	return UsageValue{Bytes: bytes, Known: true}
}

func safePhysicalPath(root, path string, wantDir bool, b *physicalUsageBudget) bool {
	if err := b.check(path, 0); err != nil || !filepath.IsAbs(path) || !insideRun(root, path) {
		return false
	}
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	current := root
	parts := strings.Split(rel, string(filepath.Separator))
	if len(parts) > b.maxDepth {
		return false
	}
	for i, part := range parts {
		if b.check(current, i) != nil {
			return false
		}
		if part == "" || part == "." || part == ".." {
			return false
		}
		current = filepath.Join(current, part)
		if len(current) > b.maxPath {
			return false
		}
		info, statErr := os.Lstat(current)
		if statErr != nil || isReparse(info) {
			return false
		}
		if b.check(current, i+1) != nil {
			return false
		}
		last := i == len(parts)-1
		if !last && !info.IsDir() {
			return false
		}
		if last && wantDir != info.IsDir() {
			return false
		}
	}
	return true
}

func scanWAL(path string, b *physicalUsageBudget) UsageValue {
	var names []string
	bytes, err := scanDirectory(path, b, 0, func(name string, isDir bool) bool {
		if isDir {
			return false
		}
		if name == "0.tmp" || name == "1.tmp" {
			return true
		}
		if !validWALName(name) {
			return false
		}
		names = append(names, name)
		return true
	})
	if err != nil {
		return UsageValue{}
	}
	if !validWALSequence(names) {
		return UsageValue{}
	}
	if b.check(path, 0) != nil {
		return UsageValue{}
	}
	return UsageValue{Bytes: bytes, Known: true}
}

func validWALSequence(names []string) bool {
	firsts := make([]uint64, 0, len(names))
	for _, name := range names {
		first, err := strconv.ParseUint(name[:16], 16, 64)
		if err != nil {
			return false
		}
		firsts = append(firsts, first)
	}
	sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
	for i := 1; i < len(firsts); i++ {
		if firsts[i-1] == math.MaxUint64 || firsts[i] != firsts[i-1]+1 {
			return false
		}
	}
	return true
}

func validWALName(name string) bool {
	if len(name) != 37 || !strings.HasSuffix(name, ".wal") || name[16] != '-' {
		return false
	}
	first, err1 := hex.DecodeString(name[:16])
	last, err2 := hex.DecodeString(name[17:33])
	return err1 == nil && err2 == nil && len(first) == 8 && len(last) == 8 && name == strings.ToLower(name)
}

func scanSnapshotRepository(root string, b *physicalUsageBudget) UsageValue {
	if err := b.check(root, 0); err != nil {
		return UsageValue{}
	}
	info, err := os.Lstat(root)
	if b.check(root, 0) != nil {
		return UsageValue{}
	}
	if errors.Is(err, fs.ErrNotExist) {
		return UsageValue{Known: true}
	}
	if err != nil || !info.IsDir() || isReparse(info) {
		return UsageValue{}
	}
	if err := scanSnapshotRoot(root, b); err != nil {
		return UsageValue{}
	}
	total := uint64(0)
	for _, name := range []string{"states", "manifests", "bodies", "staging"} {
		path := filepath.Join(root, name)
		bytes, scanErr := scanDirectory(path, b, 1, func(entry string, isDir bool) bool {
			return validSnapshotEntry(name, entry, isDir)
		})
		if scanErr != nil || !checkedAdd(&total, bytes) {
			return UsageValue{}
		}
	}
	return UsageValue{Bytes: total, Known: true}
}

func scanSnapshotRoot(root string, b *physicalUsageBudget) error {
	dir, err := os.Open(root)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, 4)
	var scanErr error
	for {
		if err := b.check(root, 0); err != nil {
			scanErr = err
			break
		}
		remaining := b.maxEntries - b.entries
		readCount := physicalUsageChunkSize
		if remaining < readCount {
			readCount = remaining + 1
		}
		entries, readErr := dir.ReadDir(readCount)
		for _, entry := range entries {
			entryPath := filepath.Join(root, entry.Name())
			if err := b.count(entryPath, 1); err != nil {
				scanErr = err
				break
			}
			if entry.IsDir() == false {
				scanErr = ErrPhysicalUsageUnsafe
				break
			}
			name := entry.Name()
			if name != "states" && name != "manifests" && name != "bodies" && name != "staging" || seen[name] {
				scanErr = ErrPhysicalUsageUnsafe
				break
			}
			info, statErr := os.Lstat(entryPath)
			if statErr != nil || !info.IsDir() || isReparse(info) {
				if statErr == nil {
					statErr = ErrPhysicalUsageUnsafe
				}
				scanErr = statErr
				break
			}
			seen[name] = true
		}
		if scanErr != nil {
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			scanErr = readErr
			break
		}
		if readErr != nil || len(entries) == 0 {
			break
		}
	}
	closeErr := dir.Close()
	if scanErr != nil || closeErr != nil {
		return errors.Join(scanErr, closeErr)
	}
	if err := b.check(root, 0); err != nil {
		return err
	}
	if len(seen) != 4 {
		return ErrPhysicalUsageUnsafe
	}
	return nil
}

func validSnapshotEntry(parent, name string, isDir bool) bool {
	if isDir {
		return false
	}
	base := strings.TrimSuffix(name, ".retired")
	if strings.HasPrefix(base, ".retired-") {
		base = strings.TrimPrefix(base, ".retired-")
	}
	switch parent {
	case "states":
		return validSnapshotStateName(base) || validSnapshotTemp(base, ".tmp-", ".state") || validSnapshotTemp(base, ".tmp-stream-", ".state")
	case "manifests":
		return validSnapshotManifestName(base) || validRandomTemp(base, ".tmp-manifest-") || validRandomTemp(base, ".tmp-stream-manifest-")
	case "bodies":
		return validSegmentName(base) || validSnapshotBodyTemp(base)
	case "staging":
		return validStreamTemp(base)
	default:
		return false
	}
}

func validSnapshotStateName(name string) bool {
	return len(name) == 40 && strings.HasPrefix(name, "g-") && strings.HasSuffix(name, ".state") && lowerHex(name[2:34])
}

func validSnapshotManifestName(name string) bool {
	return len(name) == 73 && strings.HasSuffix(name, ".manifest") && lowerHex(name[:64])
}

func validSegmentName(name string) bool {
	return len(name) == 36 && strings.HasSuffix(name, ".seg") && lowerHex(name[:32])
}

func validSnapshotTemp(name, prefix, suffix string) bool {
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return false
	}
	value := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	return len(value) == 32 && lowerHex(value)
}

func validRandomTemp(name, prefix string) bool {
	value := strings.TrimPrefix(name, prefix)
	return value != name && len(value) == 32 && lowerHex(value)
}

func validSnapshotBodyTemp(name string) bool {
	if strings.HasPrefix(name, ".tmp-body-copy-") {
		return validRandomTemp(name, ".tmp-body-copy-")
	}
	if !strings.HasPrefix(name, ".tmp-restore-") {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(name, ".tmp-restore-"), "-")
	return len(parts) == 2 && validSegmentName(parts[0]) && len(parts[1]) == 32 && lowerHex(parts[1])
}

func validStreamTemp(name string) bool {
	if !strings.HasPrefix(name, ".tmp-stream-") || !strings.HasSuffix(name, ".seg") {
		return false
	}
	parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(name, ".tmp-stream-"), ".seg"), "-")
	return len(parts) == 2 && len(parts[0]) == 32 && len(parts[1]) == 32 && lowerHex(parts[0]) && lowerHex(parts[1])
}

func scanDirectory(path string, b *physicalUsageBudget, depth int, accept func(string, bool) bool) (uint64, error) {
	return scanTree(path, b, depth, accept)
}

func scanTree(path string, b *physicalUsageBudget, depth int, accept func(string, bool) bool) (uint64, error) {
	if err := b.check(path, depth); err != nil {
		return 0, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || isReparse(info) {
		if err == nil {
			err = ErrPhysicalUsageUnsafe
		}
		return 0, err
	}
	if err := b.check(path, depth); err != nil {
		return 0, err
	}
	dir, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	var total uint64
	var scanErr error
	for {
		if err := b.check(path, depth); err != nil {
			scanErr = err
			break
		}
		remaining := b.maxEntries - b.entries
		readCount := physicalUsageChunkSize
		if remaining < readCount {
			readCount = remaining + 1
		}
		entries, readErr := dir.ReadDir(readCount)
		for _, entry := range entries {
			entryPath := filepath.Join(path, entry.Name())
			if err := b.count(entryPath, depth+1); err != nil {
				scanErr = err
				break
			}
			entryInfo, statErr := os.Lstat(entryPath)
			if statErr != nil || isReparse(entryInfo) || !accept(entry.Name(), entryInfo.IsDir()) {
				if statErr == nil {
					statErr = ErrPhysicalUsageUnsafe
				}
				scanErr = statErr
				break
			}
			if entryInfo.IsDir() {
				child, childErr := scanTree(entryPath, b, depth+1, accept)
				if childErr != nil || !checkedAdd(&total, child) {
					if childErr == nil {
						childErr = ErrPhysicalUsageLimit
					}
					scanErr = childErr
					break
				}
				continue
			}
			if !entryInfo.Mode().IsRegular() || entryInfo.Size() < 0 || !checkedAdd(&total, uint64(entryInfo.Size())) {
				scanErr = ErrPhysicalUsageUnsafe
				break
			}
		}
		if scanErr != nil {
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			scanErr = readErr
			break
		}
		if len(entries) == 0 || readErr != nil {
			break
		}
	}
	closeErr := dir.Close()
	if scanErr != nil || closeErr != nil {
		return 0, errors.Join(scanErr, closeErr)
	}
	if err := b.check(path, depth); err != nil {
		return 0, err
	}
	return total, nil
}

func checkedAdd(total *uint64, value uint64) bool {
	if *total > math.MaxUint64-value {
		return false
	}
	*total += value
	return true
}
