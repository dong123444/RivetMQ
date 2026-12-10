package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestRunnerSnapshotExportPinsGenerationUntilRealClose(t *testing.T) {
	r, _, _, ctx, cancel := snapshotSingleNode(t, nil)
	defer cancel()
	defer func() { _ = r.Close(context.Background()) }()
	snapshotCommit(t, r, ctx, runnerPublish())
	manifest, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
	if err != nil {
		t.Fatal(err)
	}
	export, err := r.OpenSnapshotExport(ctx, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if exported := export.Manifest(); exported.Generation != manifest.Generation || exported.Index != manifest.Index {
		t.Fatalf("export绑定了错误manifest: %+v", exported)
	}
	stateID := storage.SnapshotFileID{Kind: storage.SnapshotFileState, ID: manifest.Generation}
	buf := make([]byte, 64)
	if n, readErr := export.ReadAt(ctx, stateID, buf, 0); readErr != nil || n != len(buf) {
		t.Fatalf("真实state流读取失败: n=%d err=%v", n, readErr)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer closeCancel()
	if err := r.Close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Runner在snapshot export仍存活时未等待worker: %v", err)
	}
	if err := export.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
