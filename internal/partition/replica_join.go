package partition

import (
	"context"
	"errors"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// ReplicaJoinAdmission描述待打开的精确副本；来源只用于身份绑定，不代替授权。
type ReplicaJoinAdmission struct {
	Scope          logcodec.Scope
	ReplicaID      uint64
	InitialPeers   []uint64
	SourceBindings []PeerBinding
	Origin         storage.ReplicaJoinOrigin
}

// ReplicaJoinGate由节点运行时实现，在当前受控加入来源有效期间执行打开动作。
type ReplicaJoinGate interface {
	AdmitReplicaJoin(ReplicaJoinAdmission, func() error) error
}

// ReplicaCatchUpGate仅允许未进入本地实际配置的加入者接收同源复制，不能授予投票或业务权限。
// owner在实际RawNode.Step的同步回调内复核；普通成员校验不能由出生证明替代。
type ReplicaCatchUpGate interface {
	AdmitReplicaCatchUp(ReplicaJoinAdmission, PeerContext, raftpb.MessageType, func() error) error
}

// ReplicaJoinSnapshotGate在每次接收入场和最终Step提供当前Meta证明绑定的完整合同。
type ReplicaJoinSnapshotGate interface {
	AdmitReplicaJoinSnapshot(ReplicaJoinAdmission, PeerContext, func(queue.ReplicaMembershipPlan) error) error
}

// Open区分新组出生与加入既有组；加入者必须先通过独立来源核验。
func Open(options Options) (*Runner, error) {
	if options.Identity.Join == nil {
		if options.JoinGate != nil {
			return nil, ErrPeerRejected
		}
		return openRunner(options)
	}
	origin := *options.Identity.Join
	options.Identity.Join = &origin
	options.Identity.InitialPeers = append([]uint64(nil), options.Identity.InitialPeers...)
	options.PeerBindings = append([]PeerBinding(nil), options.PeerBindings...)
	if options.Identity.Validate() != nil || options.JoinGate == nil || options.CreationGate != nil {
		return nil, ErrPeerRejected
	}
	admission := ReplicaJoinAdmission{Scope: options.Identity.Scope, ReplicaID: options.Identity.ReplicaID, InitialPeers: append([]uint64(nil), options.Identity.InitialPeers...), SourceBindings: append([]PeerBinding(nil), options.PeerBindings...), Origin: origin}
	var runner *Runner
	entered := false
	err := options.JoinGate.AdmitReplicaJoin(admission, func() error {
		if entered {
			return ErrPeerRejected
		}
		entered = true
		var err error
		runner, err = openRunner(options)
		return err
	})
	if err == nil && (!entered || runner == nil) {
		err = ErrPeerRejected
	}
	if err != nil {
		if runner != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err = errors.Join(err, runner.Close(ctx))
		}
		return nil, err
	}
	return runner, nil
}
