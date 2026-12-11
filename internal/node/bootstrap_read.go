package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// readBootstrapSeeds仅协调幂等的只读发现，最多两轮；每次使用新nonce且共用原始总预算。
// 调用方必须传只读BootstrapNode，不接收任何管理写、业务命令或未知结果重放回调。
func readBootstrapSeeds(ctx context.Context, seeds []metastore.Peer, read func(context.Context, metastore.Peer, [16]byte) (raftplane.BootstrapResponse, error)) (raftplane.BootstrapResponse, error) {
	if ctx == nil || len(seeds) == 0 || read == nil {
		return raftplane.BootstrapResponse{}, errors.New("只读引导缺少范围或预算")
	}
	if err := ctx.Err(); err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return raftplane.BootstrapResponse{}, errors.New("只读引导需要明确总预算")
	}
	pending := append([]metastore.Peer(nil), seeds...)
	var failures error
	for round := 0; round < 2; round++ {
		next := make([]metastore.Peer, 0, len(pending))
		for index, seed := range pending {
			if err := ctx.Err(); err != nil {
				return raftplane.BootstrapResponse{}, errors.Join(failures, err)
			}
			deadline, _ := ctx.Deadline()
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return raftplane.BootstrapResponse{}, errors.Join(failures, context.DeadlineExceeded)
			}
			var nonce [16]byte
			if _, err := rand.Read(nonce[:]); err != nil {
				return raftplane.BootstrapResponse{}, err
			}
			if nonce == ([16]byte{}) {
				return raftplane.BootstrapResponse{}, errors.New("只读引导随机标识无效")
			}
			// 前面快速失败时，剩余控制器取得真实剩余预算，不能把可用时间闲置掉。
			child, cancel := context.WithTimeout(ctx, remaining/time.Duration(len(pending)-index))
			response, err := read(child, seed, nonce)
			cancel()
			if ctx.Err() != nil {
				return raftplane.BootstrapResponse{}, errors.Join(failures, err, ctx.Err())
			}
			if err == nil {
				return response, nil
			}
			failures = errors.Join(failures, fmt.Errorf("controller %s引导读取失败: %w", seed.NodeUID, err))
			if retryableRaftPlaneRead(err) {
				next = append(next, seed)
			}
		}
		if round == 1 || len(next) == 0 {
			break
		}
		pending = next
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return raftplane.BootstrapResponse{}, errors.Join(failures, ctx.Err())
		case <-timer.C:
		}
	}
	return raftplane.BootstrapResponse{}, failures
}

func retryableRaftPlaneRead(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var status *raftplane.HTTPError
	if errors.As(err, &status) {
		return status.StatusCode == http.StatusServiceUnavailable || status.StatusCode == http.StatusGatewayTimeout
	}
	var network *net.OpError
	return errors.As(err, &network) && (network.Op == "read" || network.Op == "write" || network.Op == "dial")
}
