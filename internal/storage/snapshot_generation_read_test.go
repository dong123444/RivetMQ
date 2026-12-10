//go:build (windows || linux) && amd64

package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"testing"
)

func TestSnapshotGenerationReadFullRowsAndIndependentCopies(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, wantRows, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	ctx := WithSnapshotProgress(context.Background(), func(string) error { return nil })
	got, err := repo.ReadGeneration(ctx, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Manifest, manifest) || len(got.Rows.Buckets) != 16 || !reflect.DeepEqual(got.Rows, wantRows) {
		t.Fatalf("读取 generation 未返回完整15桶行数据: info=%+v buckets=%d", got.Rows.Info, len(got.Rows.Buckets))
	}
	if len(got.Rows.BodyRefs) != len(wantRows.BodyRefs) || len(manifest.Bodies) != 1 {
		t.Fatalf("正文引用/descriptor集合不完整: refs=%d want=%d bodies=%d", len(got.Rows.BodyRefs), len(wantRows.BodyRefs), len(manifest.Bodies))
	}
	got.Rows.Buckets[0].Rows[0].Key[0] ^= 0xff
	got.Rows.BodyRefs[0].Offset++
	again, err := repo.ReadGeneration(context.Background(), manifest)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Rows, wantRows) {
		t.Fatal("读取结果修改泄漏进仓库或共享输出")
	}
}

func TestSnapshotGenerationReadRejectsBodySetAndContentCorruption(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	omitted := manifest
	omitted.Bodies = nil
	if got, err := repo.ReadGeneration(context.Background(), omitted); err == nil || !reflect.DeepEqual(got, SnapshotGeneration{}) {
		t.Fatalf("漏正文descriptor仍恢复成功: %+v %v", got, err)
	}
	path := repo.BodyPath(manifest.Bodies[0].SegmentID)
	original, err := readFileAndClose(path)
	if err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), original...)
	bad[len(bad)-1] ^= 1
	if err = overwriteOwnedFile(path, bad); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.ReadGeneration(context.Background(), manifest); err == nil || !reflect.DeepEqual(got, SnapshotGeneration{}) {
		t.Fatalf("正文损坏仍恢复成功: %+v %v", got, err)
	}
}

func TestSnapshotGenerationReadCancellationAndProgress(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "C:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if got, err := repo.ReadGeneration(cancelled, manifest); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, SnapshotGeneration{}) {
		t.Fatalf("预取消读取结果错误: %+v %v", got, err)
	}
	progressed := false
	ctx := WithSnapshotProgress(context.Background(), func(string) error { progressed = true; return nil })
	if _, err := repo.ReadGeneration(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	if !progressed {
		t.Fatal("实际读入块后没有提供进度通知")
	}
}

func TestSnapshotGenerationReadRejectsGrowthDuringBodyVerification(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	grown := false
	ctx := WithSnapshotProgress(context.Background(), func(phase string) error {
		if phase != "body-read" || grown {
			return nil
		}
		grown = true
		file, err := os.OpenFile(repo.BodyPath(manifest.Bodies[0].SegmentID), os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, writeErr := file.Write([]byte("unexpected-growth"))
		return errors.Join(writeErr, file.Close())
	})
	got, err := repo.ReadGeneration(ctx, manifest)
	if !grown || err == nil || !reflect.DeepEqual(got, SnapshotGeneration{}) {
		t.Fatalf("声明长度之外的并发增长仍授予完整generation: grown=%v got=%+v err=%v", grown, got, err)
	}
}

func TestSnapshotGenerationReadRejectsBodyReplacementAtClose(t *testing.T) {
	_, repo := snapshotRepositoryOpenTest(t, "D:")
	f, _, manifest, candidate := snapshotRepositoryCandidateTest(t, repo)
	defer func() { _ = f.s.Close(); _ = f.body.Close() }()
	if _, err := repo.Publish(context.Background(), manifest, candidate, f.body.dir); err != nil {
		t.Fatal(err)
	}
	bodyPath := repo.BodyPath(manifest.Bodies[0].SegmentID)
	original, err := readFileAndClose(bodyPath)
	if err != nil {
		t.Fatal(err)
	}
	replaced := false
	repo.closeFile = func(file *os.File) error {
		closeErr := file.Close()
		if file.Name() != bodyPath || replaced || closeErr != nil {
			return closeErr
		}
		// 保留原 inode，创建同名同内容新文件，检验身份而非校验和差异。
		if err := os.Rename(bodyPath, bodyPath+".retained"); err != nil {
			return err
		}
		if err := os.WriteFile(bodyPath, original, 0600); err != nil {
			return err
		}
		replaced = true
		return nil
	}
	got, err := repo.ReadGeneration(context.Background(), manifest)
	if !replaced || !errors.Is(err, ErrSnapshotRepositoryConflict) || !reflect.DeepEqual(got, SnapshotGeneration{}) {
		t.Fatalf("真实Close边界同名替换仍授予generation: replaced=%v got=%+v err=%v", replaced, got, err)
	}
}

// 测试辅助函数在真实实现中借用句柄边界读取，不用于生产代码。
func readFileAndClose(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(f)
	return data, errors.Join(readErr, f.Close())
}

func overwriteOwnedFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	return errors.Join(writeErr, f.Close())
}
