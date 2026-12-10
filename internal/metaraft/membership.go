package metaraft

import (
	"context"
	"errors"
	"slices"

	"github.com/dong123444/RivetMQ/internal/meta"
	"go.etcd.io/raft/v3/raftpb"
)

// PeerContext携带经RaftPlane认证的静态节点身份。
type PeerContext struct {
	NodeUID      meta.NodeUID
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
}

func cloneMetaConfState(state raftpb.ConfState) raftpb.ConfState {
	state.Voters = slices.Clone(state.Voters)
	state.Learners = slices.Clone(state.Learners)
	state.VotersOutgoing = slices.Clone(state.VotersOutgoing)
	state.LearnersNext = slices.Clone(state.LearnersNext)
	return state
}

func confHasPeer(state raftpb.ConfState, id uint64) bool {
	return slices.Contains(state.Voters, id) || slices.Contains(state.Learners, id)
}

// splitMetaAppend只拆分合法的大MsgApp，并为每片保留正确的前置位置和commit。
func splitMetaAppend(message raftpb.Message, maxBytes uint64, maxEntries int) ([]raftpb.Message, error) {
	if message.Type != raftpb.MsgApp || len(message.Entries) == 0 || maxEntries <= 0 {
		return nil, errors.New("只支持带entries的MsgApp拆分")
	}
	parts := make([]raftpb.Message, 0, (len(message.Entries)+maxEntries-1)/maxEntries)
	prevIndex, prevTerm := message.Index, message.LogTerm
	for start := 0; start < len(message.Entries); {
		part := message
		part.Index, part.LogTerm = prevIndex, prevTerm
		part.Entries = message.Entries[start:start]
		end := start
		for end < len(message.Entries) && end-start < maxEntries {
			candidate := part
			candidate.Entries = message.Entries[start : end+1]
			if uint64(candidate.Size()) > maxBytes {
				if end == start {
					return nil, errors.New("entry超过Meta消息预算")
				}
				break
			}
			part = candidate
			end++
		}
		if end == start {
			return nil, errors.New("无法构造有界MsgApp片段")
		}
		copyPart := part
		copyPart.Entries = append([]raftpb.Entry(nil), part.Entries...)
		for i := range copyPart.Entries {
			copyPart.Entries[i].Data = append([]byte(nil), part.Entries[i].Data...)
		}
		copyPart.Context = append([]byte(nil), part.Context...)
		parts = append(parts, copyPart)
		last := message.Entries[end-1]
		prevIndex, prevTerm = last.Index, last.Term
		start = end
	}
	return parts, nil
}

func (r *Runner) StepPeer(ctx context.Context, peer PeerContext, message raftpb.Message) error {
	if r == nil {
		return ErrClosed
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	if peer.ClusterUID != r.identity.ClusterUID || peer.MetaGroupUID != r.identity.MetaGroupUID || peer.NodeUID == "" {
		return errors.New("认证peer scope与MetaRaft identity不匹配")
	}
	if err := validateMessage(message, r.identity, r.options.Limits); err != nil {
		return err
	}
	fromBound := false
	for _, p := range r.identity.InitialPeers {
		if p.NodeUID == peer.NodeUID && p.ReplicaID == message.From {
			fromBound = true
			break
		}
	}
	if !fromBound || message.To != r.identity.ReplicaID {
		return errors.New("认证peer与MetaRaft from/to映射不匹配")
	}
	status := r.Status()
	if !status.Enabled {
		return errClosed
	}
	reply := make(chan error, 1)
	if err := r.enqueue(peerStepCommand{ctx: ctx, peer: peer, expectedRun: status.RunID, expectedEpoch: status.Epoch, msg: cloneRaftMessage(message), reply: reply}); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ownerDone:
		return errClosed
	}
}

func (r *Runner) handlePeerStep(c peerStepCommand) error {
	if r.closing || r.fault != nil || r.guardFault.Load() != nil || c.expectedRun != r.runID || c.expectedEpoch != r.epoch || c.expectedEpoch != r.wireEpoch.Load() {
		return errors.New("MetaRaft运行epoch已变化或停止")
	}
	if c.peer.ClusterUID != r.identity.ClusterUID || c.peer.MetaGroupUID != r.identity.MetaGroupUID || c.msg.To != r.identity.ReplicaID {
		return errors.New("owner最终scope/to检查失败")
	}
	known := false
	for _, p := range r.identity.InitialPeers {
		if p.NodeUID == c.peer.NodeUID && p.ReplicaID == c.msg.From {
			known = true
			break
		}
	}
	if !known || !confHasPeer(r.confState, c.msg.From) || !confHasPeer(r.confState, c.msg.To) {
		return errors.New("Raft消息发送方或接收方不是实际ConfState成员")
	}
	if err := validateMessage(c.msg, r.identity, r.options.Limits); err != nil {
		return err
	}
	return r.handleStep(c.msg)
}

func (r *Runner) ReportUnreachable(ctx context.Context, peer uint64, epoch uint64) error {
	if r == nil {
		return errClosed
	}
	if epoch != r.Status().Epoch {
		return errors.New("MetaRaft epoch已过期")
	}
	return r.enqueue(outboundFailureCommand{peer: peer, epoch: epoch})
}
