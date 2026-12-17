package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

type countingSnapshotChunks struct {
	chunks []SnapshotChunk
	next   int
}

func (s *countingSnapshotChunks) Next(context.Context) (SnapshotChunk, error) {
	if s.next >= len(s.chunks) {
		return SnapshotChunk{}, io.EOF
	}
	chunk := s.chunks[s.next]
	s.next++
	return chunk, nil
}

func snapshotChunksFromFixture(t *testing.T, manifest SnapshotManifest, statePath, bodyDir string) *countingSnapshotChunks {
	t.Helper()
	var chunks []SnapshotChunk
	sequence := uint64(0)
	add := func(id SnapshotFileID, path string, size uint64) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil || uint64(len(data)) != size {
			t.Fatalf("读取fixture文件失败: %s %v", path, err)
		}
		for offset := 0; offset < len(data); {
			end := offset + snapshotStreamChunkMax
			if end > len(data) {
				end = len(data)
			}
			sequence++
			chunks = append(chunks, SnapshotChunk{File: id, Offset: uint64(offset), Sequence: sequence, Data: append([]byte(nil), data[offset:end]...)})
			offset = end
		}
	}
	add(SnapshotFileID{Kind: SnapshotFileState, ID: manifest.Generation}, statePath, manifest.State.Size)
	for _, body := range manifest.Bodies {
		id := SnapshotFileID{Kind: SnapshotFileBody, ID: body.SegmentID}
		add(id, filepath.Join(bodyDir, segmentFilename(body.SegmentID)), body.Size)
	}
	sequence++
	chunks = append(chunks, SnapshotChunk{Sequence: sequence, End: true})
	return &countingSnapshotChunks{chunks: chunks}
}

func TestSnapshotStreamReceiverContractExists(t *testing.T) {
	if _, ok := reflect.TypeOf((*SnapshotRepository)(nil)).MethodByName("ReceiveStream"); !ok {
		t.Fatal("SnapshotRepository缺少ReceiveStream，不能校验state→bodies→END流后耐久发布generation")
	}
}

func TestSnapshotStreamReceiverValidatesStateBeforeReadingBodies(t *testing.T) {
	_, sourceRepo := snapshotRepositoryOpenTest(t, "C:")
	_, targetRepo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, sourceRepo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	manifest.State.Checksum[0] ^= 0xff
	source := snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)
	_, err := targetRepo.ReceiveStream(context.Background(), manifest, source)
	if err == nil {
		t.Fatal("state checksum错误的snapshot被接收")
	}
	if source.next != 1 {
		t.Fatalf("state未验证就消费了后续body/end记录: Next调用=%d", source.next)
	}
}

func TestSnapshotStreamReceivePublishesAndReopensCompleteGeneration(t *testing.T) {
	_, sourceRepo := snapshotRepositoryOpenTest(t, "C:")
	_, targetRepo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, sourceRepo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	source := snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)
	got, err := targetRepo.ReceiveStream(context.Background(), manifest, source)
	if err != nil || !snapshotManifestsEqual(got, manifest) {
		t.Fatalf("流接收或返回manifest错误: %v", err)
	}
	if source.next != len(source.chunks) {
		t.Fatalf("未消费到END: next=%d total=%d", source.next, len(source.chunks))
	}
	if _, err = targetRepo.ReadGeneration(context.Background(), manifest); err != nil {
		t.Fatalf("发布后完整generation校验失败: %v", err)
	}
	if tmp, err := retainedSnapshotTemps(targetRepo); err != nil || tmp != 0 {
		t.Fatalf("成功流遗留临时文件或预算异常: bytes=%d err=%v", tmp, err)
	}
}

func TestSnapshotStreamReceiveRejectsSequenceAndRetainsFailedTemps(t *testing.T) {
	_, sourceRepo := snapshotRepositoryOpenTest(t, "C:")
	_, targetRepo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, sourceRepo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	source := snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)
	source.chunks[0].Sequence = 2
	_, err := targetRepo.ReceiveStream(context.Background(), manifest, source)
	if err == nil {
		t.Fatal("乱序chunk被接受")
	}
	tmpBytes, inventoryErr := retainedSnapshotTemps(targetRepo)
	entries, entriesErr := os.ReadDir(targetRepo.states)
	if inventoryErr != nil || entriesErr != nil || tmpBytes != 0 || len(entries) == 0 {
		t.Fatalf("失败流临时文件应保留且可盘点: bytes=%d entries=%d err=%v/%v", tmpBytes, len(entries), inventoryErr, entriesErr)
	}
	if err = targetRepo.inventory(context.Background(), false); err != nil {
		t.Fatalf("保留的.tmp-诊断物料应仍可盘点: %v", err)
	}
}

func TestSnapshotStreamInterruptedTransferKeepsRepositoryOpenable(t *testing.T) {
	_, src := snapshotRepositoryOpenTest(t, "C:")
	dir, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, src)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	for i := range 256 {
		if err := os.WriteFile(filepath.Join(repo.staging, fmt.Sprintf(".tmp-prior-%d", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	if _, err := repo.ReceiveStream(ctx, manifest, &countingSnapshotChunks{}); err == nil {
		t.Fatal("意外接受提前结束的流")
	}
	entries, err := os.ReadDir(repo.staging)
	if err != nil || len(entries) <= 256 {
		t.Fatalf("未保留中断流的正文临时文件，实际 %d 项 %v", len(entries), err)
	}
	reopened, err := OpenSnapshotRepository(dir, repo.limits)
	if err != nil {
		t.Fatalf("中断流阻断快照仓库重开 %v", err)
	}
	if _, err := reopened.ReceiveStream(ctx, manifest, snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)); err != nil {
		t.Fatalf("重新接收快照失败 %v", err)
	}
}

func TestSnapshotStreamRefusesBeforeExhaustingStateDirectory(t *testing.T) {
	_, src := snapshotRepositoryOpenTest(t, "C:")
	dir, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, _ := snapshotRepositoryCandidateTest(t, src)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	for i := range repo.limits.MaxGenerations*2 + 32 {
		if err := os.WriteFile(filepath.Join(repo.states, fmt.Sprintf(".tmp-prior-%d", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.ReceiveStream(context.Background(), manifest, &countingSnapshotChunks{}); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Errorf("状态目录已满，预期创建前拒绝，实际为 %v", err)
	}
	if _, err := OpenSnapshotRepository(dir, repo.limits); err != nil {
		t.Fatalf("超限接收破坏仓库重开 %v", err)
	}
}

func TestSnapshotStreamRefusesFullManifestDirectoryBeforePublish(t *testing.T) {
	_, src := snapshotRepositoryOpenTest(t, "C:")
	dir, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, src)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	for i := range repo.snapshotDirLimit(repo.manifests) {
		if err := os.WriteFile(filepath.Join(repo.manifests, fmt.Sprintf(".tmp-prior-%d", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	source := snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)
	if _, err := repo.ReceiveStream(context.Background(), manifest, source); !errors.Is(err, ErrSnapshotRepositoryLimit) {
		t.Fatalf("清单目录已满，预期发布前拒绝，实际为 %v", err)
	}
	if _, err := OpenSnapshotRepository(dir, repo.limits); err != nil {
		t.Fatalf("超限发布破坏仓库重开 %v", err)
	}
	if snapshotTestPathExists(t, repo.StatePath(manifest.Generation)) || snapshotTestPathExists(t, repo.BodyPath(manifest.Bodies[0].SegmentID)) {
		t.Fatal("清单目录超限时已经发布状态或正文")
	}
}

func TestSnapshotStreamBudgetCountsRetainedAndActiveReservations(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	var id [16]byte
	id[0] = 1
	retained := filepath.Join(repo.staging, ".tmp-budget-"+hex.EncodeToString(id[:]))
	if err := os.WriteFile(retained, make([]byte, 64), 0600); err != nil {
		t.Fatal(err)
	}
	budget := streamBudgetFor(repo.root)
	budget.mu.Lock()
	budget.active = snapshotStreamMaxActive
	budget.mu.Unlock()
	if _, err := reserveSnapshotStream(repo, budget, 1); err == nil {
		t.Fatal("超过每分区2并发流限制仍获预留")
	}
	budget.mu.Lock()
	budget.active = 0
	budget.reserved = snapshotStreamMaxBytes - 64
	budget.mu.Unlock()
	if _, err := reserveSnapshotStream(repo, budget, 1); err == nil {
		t.Fatal("遗留临时资料与活动预留总和越过2GiB仍获准")
	}
	budget.mu.Lock()
	budget.active, budget.reserved = 0, 0
	budget.mu.Unlock()
	if _, err := os.Stat(retained); err != nil {
		t.Fatal(err)
	}
}

// 真正写入/发布期间的全部tmp物料也必须由预留覆盖，不能在复制时另涨一份正文。
func TestSnapshotStreamPublicationTempsStayWithinReservedMaterial(t *testing.T) {
	_, sourceRepo := snapshotRepositoryOpenTest(t, "C:")
	_, targetRepo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, sourceRepo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if len(manifest.Bodies) == 0 {
		t.Fatal("回归必须包含真实正文")
	}
	source := snapshotChunksFromFixture(t, manifest, candidate, f.body.dir)
	checked := 0
	ctx := WithSnapshotProgress(context.Background(), func(phase string) error {
		if phase != "stream-receive" && phase != "stream-body-copy" && phase != "stream-manifest-published" {
			return nil
		}
		retained, err := retainedSnapshotTemps(targetRepo)
		if err != nil {
			return err
		}
		budget := streamBudgetFor(targetRepo.root)
		budget.mu.Lock()
		reserved := budget.reserved
		budget.mu.Unlock()
		checked++
		if retained > reserved {
			return fmt.Errorf("%s真实tmp字节%d超过预留%d", phase, retained, reserved)
		}
		return nil
	})
	if _, err := targetRepo.ReceiveStream(ctx, manifest, source); err != nil {
		t.Fatal(err)
	}
	if checked < 2 {
		t.Fatal("没有经过实际接收/耐久发布progress")
	}
}
