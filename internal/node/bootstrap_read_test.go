package node

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestBootstrapReadRetriesOnlyTransientReadsWithFreshNonce(t *testing.T) {
	for _, test := range []struct {
		name    string
		failure error
		retry   bool
	}{
		{"connection aborted", &net.OpError{Op: "read", Err: errors.New("connection aborted")}, true},
		{"eof", io.EOF, true},
		{"child deadline", context.DeadlineExceeded, true},
		{"metadata unavailable", &raftplane.HTTPError{StatusCode: 503}, true},
		{"unauthorized", &raftplane.HTTPError{StatusCode: 401}, false},
		{"forbidden", &raftplane.HTTPError{StatusCode: 403}, false},
		{"certificate", errors.New("certificate mismatch"), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			calls := 0
			seen := map[[16]byte]bool{}
			_, err := readBootstrapSeeds(ctx, []metastore.Peer{{NodeUID: "controller", ReplicaID: 1}}, func(child context.Context, seed metastore.Peer, nonce [16]byte) (raftplane.BootstrapResponse, error) {
				calls++
				if nonce == ([16]byte{}) || seen[nonce] || seed.NodeUID != "controller" || child.Err() != nil {
					t.Fatal("只读尝试没有新标识或预算")
				}
				seen[nonce] = true
				if calls == 1 {
					return raftplane.BootstrapResponse{}, test.failure
				}
				return raftplane.BootstrapResponse{}, nil
			})
			if test.retry {
				if err != nil || calls != 2 {
					t.Fatal("瞬时只读失败未原预算内恢复", calls, err)
				}
			} else if err == nil || calls != 1 {
				t.Fatal("永久身份拒绝被重复请求", calls, err)
			}
		})
	}
}

func TestBootstrapReadIsBoundedAndCancellationDoesNotCreateAnotherAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	calls := 0
	_, err := readBootstrapSeeds(ctx, []metastore.Peer{{NodeUID: "controller", ReplicaID: 1}}, func(context.Context, metastore.Peer, [16]byte) (raftplane.BootstrapResponse, error) {
		calls++
		return raftplane.BootstrapResponse{}, io.EOF
	})
	if err == nil || calls != 2 {
		t.Fatal("只读失败没有有界退出", calls, err)
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	calls = 0
	_, err = readBootstrapSeeds(canceled, []metastore.Peer{{NodeUID: "controller", ReplicaID: 1}}, func(context.Context, metastore.Peer, [16]byte) (raftplane.BootstrapResponse, error) {
		calls++
		return raftplane.BootstrapResponse{}, nil
	})
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatal("已取消请求仍发出尝试", calls, err)
	}
}
