package raftplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestResponseErrorRecognizesOnlyExplicitControlProposalRejection(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
		want bool
	}{
		{http.StatusConflict, "control proposal not admitted\n", true},
		{http.StatusConflict, "control request failed\n", false},
		{http.StatusServiceUnavailable, "control proposal not admitted\n", false},
	} {
		err := responseError(&http.Response{StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(tc.body))})
		if got := errors.Is(err, ErrControlProposalNotAdmitted); got != tc.want {
			t.Fatalf("显式接纳状态不匹配: got=%v err=%v", got, err)
		}
	}
}

func TestResponseErrorPreservesHTTPStatusWithoutChangingDiagnosticText(t *testing.T) {
	err := responseError(&http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("temporarily unavailable\n"))})
	var status *HTTPError
	if !errors.As(err, &status) || status.StatusCode != 503 || err.Error() != "RaftPlane HTTP 503: temporarily unavailable" {
		t.Fatal("HTTP状态类型或既有诊断丢失", err)
	}
}

func TestResponseErrorDistinguishesHandlerCapacityFromOtherUnavailable(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
		busy bool
	}{
		{http.StatusServiceUnavailable, "handler capacity exceeded\n", true},
		{http.StatusServiceUnavailable, "session unavailable\n", false},
		{http.StatusForbidden, "handler capacity exceeded\n", false},
	} {
		err := responseError(&http.Response{StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(tc.body))})
		if errors.Is(err, ErrHandlerCapacity) != tc.busy {
			t.Errorf("处理容量分类错误: err=%v wantBusy=%v", err, tc.busy)
		}
	}
}

func networkHeader() Header {
	return Header{Scope: GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}, FromNode: "a", ToNode: "b", From: 1, To: 2, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, Epoch: 1}
}

func TestClientTLSBindsCertificateToSelectedTargetNode(t *testing.T) {
	server, identity := testLiveServer(t, &testNetworkHandler{})
	// 让目标a的地址指向受信节点b；同SAN不能替代目标NodeUID绑定。
	identity.Peers[0].Endpoint = server.Addr().String()
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	header := networkHeader()
	header.ToNode, header.To = "a", 1
	payload, err := json.Marshal(ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.request(context.Background(), header, recordControl, payload)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err == nil {
		t.Fatal("TLS接受了地址相同但NodeUID不等于指定目标的受信证书")
	}
}

func TestClientControlAndRaftMessageOverMutualTLS(t *testing.T) {
	handler := &testNetworkHandler{stepCh: make(chan struct{}, 1)}
	server, identity := testLiveServer(t, handler)
	_ = server
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	header := networkHeader()
	control, err := client.Control(context.Background(), header, ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce})
	if err != nil {
		t.Fatalf("Control over mTLS: %v", err)
	}
	if control.Nonce != header.Nonce || control.BootID != header.BootID || control.Init == nil {
		t.Fatalf("unexpected control response: %+v", control)
	}
	message := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 3, Commit: 4}
	if err := client.Send(context.Background(), header, message); err != nil {
		t.Fatalf("Raft message over mTLS: %v", err)
	}
	select {
	case <-handler.stepCh:
	case <-time.After(3 * time.Second):
		t.Fatal("server did not step Raft message")
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestClientUsesSharedConnectionBudgetAndReleasesOnClose(t *testing.T) {
	handler := &testNetworkHandler{}
	_, identity := testLiveServer(t, handler)
	budget, err := NewConnectionBudget(1)
	if err != nil {
		t.Fatal(err)
	}
	identity.ConnectionBudget = budget
	header := networkHeader()
	for i := 0; i < 2; i++ {
		client, err := NewClient(identity, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Send(context.Background(), header, raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
			t.Fatalf("round %d mTLS send: %v", i, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := client.Close(ctx); err != nil {
			cancel()
			t.Fatalf("round %d client close: %v", i, err)
		}
		cancel()
	}
}

type testSnapshotExport struct {
	manifest     storage.SnapshotManifest
	data         []byte
	mu           sync.Mutex
	closed       bool
	reads        int
	closeStarted chan struct{}
	closeRelease chan struct{}
}

func (e *testSnapshotExport) Manifest() storage.SnapshotManifest { return e.manifest }
func (e *testSnapshotExport) ReadAt(ctx context.Context, _ storage.SnapshotFileID, p []byte, offset uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || offset >= uint64(len(e.data)) {
		return 0, io.EOF
	}
	n := copy(p, e.data[offset:])
	e.reads++
	return n, nil
}
func (e *testSnapshotExport) Close(context.Context) error {
	if e.closeStarted != nil {
		close(e.closeStarted)
		<-e.closeRelease
	}
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	return nil
}

func TestClientSnapshotWaitsForWriterAndClosesExportBeforeWorkerRelease(t *testing.T) {
	handler := &testNetworkHandler{}
	_, identity := testLiveServer(t, handler)
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	manifest := storage.SnapshotManifest{Generation: [16]byte{7}, Index: 7, Term: 3, State: storage.SnapshotFile{Name: "g-state", Size: 4}, Bodies: []storage.SnapshotBody{}}
	export := &testSnapshotExport{manifest: manifest, data: []byte("data")}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: 1, To: 2, Snapshot: &raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 7, Term: 3, ConfState: raftpb.ConfState{Voters: []uint64{1, 2}}}}}
	if err := client.Snapshot(context.Background(), networkHeader(), message, manifest, export); err != nil {
		t.Fatalf("snapshot stream: %v", err)
	}
	export.mu.Lock()
	closed, reads := export.closed, export.reads
	export.mu.Unlock()
	if !closed || reads != 1 {
		t.Fatalf("export lifecycle closed=%v reads=%d", closed, reads)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	handler.mu.Lock()
	ends := append([]uint64(nil), handler.snapEnds...)
	handler.mu.Unlock()
	if len(ends) != 1 || ends[0] != 2 {
		t.Fatalf("snapshot end sequence=%v, want [2]", ends)
	}
}

func TestClientSnapshotClosesExportOnEarlyValidationError(t *testing.T) {
	_, identity := testLiveServer(t, &testNetworkHandler{})
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	manifest := storage.SnapshotManifest{Generation: [16]byte{1}, Index: 1, State: storage.SnapshotFile{Name: "s"}}
	export := &testSnapshotExport{manifest: manifest}
	err = client.Snapshot(context.Background(), networkHeader(), raftpb.Message{}, manifest, export)
	if err == nil {
		t.Fatal("invalid snapshot accepted")
	}
	// Close ownership begins once a non-nil export is passed, including invalid messages.
	export.mu.Lock()
	closed := export.closed
	export.mu.Unlock()
	if !closed {
		t.Fatal("invalid snapshot leaked export")
	}
	_ = client.Close(context.Background())
}

func TestClientCloseWaitsForActualSnapshotExportClose(t *testing.T) {
	_, identity := testLiveServer(t, &testNetworkHandler{})
	client, err := NewClient(identity, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	manifest := storage.SnapshotManifest{Generation: [16]byte{8}, Index: 7, Term: 3, State: storage.SnapshotFile{Name: "g-state", Size: 1}, Bodies: []storage.SnapshotBody{}}
	export := &testSnapshotExport{manifest: manifest, data: []byte("x"), closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	message := raftpb.Message{Type: raftpb.MsgSnap, From: 1, To: 2, Snapshot: &raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 7, Term: 3, ConfState: raftpb.ConfState{Voters: []uint64{1, 2}}}}}
	snapshotDone := make(chan error, 1)
	go func() {
		snapshotDone <- client.Snapshot(context.Background(), networkHeader(), message, manifest, export)
	}()
	select {
	case <-export.closeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot export Close was not reached")
	}
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := client.Close(short); err == nil {
		t.Fatal("Client.Close returned before real export Close completed")
	}
	close(export.closeRelease)
	select {
	case err := <-snapshotDone:
		if err != nil {
			t.Fatalf("snapshot cleanup: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot failed to finish after export Close released")
	}
	ctx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
