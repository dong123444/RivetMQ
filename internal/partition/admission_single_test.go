package partition

import (
	"errors"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestPublicSinglePublishUsesActualEncodedFrameByteBudget(t *testing.T) {
	limits := PublicAdmissionLimits()
	limits.PendingBytes = 1 << 20
	limits.P1ReserveBytes = 256 << 10
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}

	command := runnerPublish()
	command.Publish.Envelope.Body = make([]byte, 460<<10)
	proposal, err := proposeFixtureCommand(leader, h.ctx, command)
	if err != nil {
		t.Fatalf("首个真实单条Publish帧应被接纳：%v", err)
	}
	source, err := ownerFixtureSource(leader)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := logcodec.Encode(logcodec.Frame{
		Kind: logcodec.KindCommand, Scope: leader.identity.Scope, Origin: proposal.Origin, Command: &command, ExecutionSource: source,
	})
	if err != nil {
		t.Fatal(err)
	}
	status := leader.Status()
	if status.PendingProposals != 1 || status.PendingBytes != uint64(len(frame)) || status.P2PendingBytes != uint64(len(frame)) {
		t.Fatalf("single Publish预算必须等于包含完整body的实际编码帧：status=%+v frameBytes=%d", status, len(frame))
	}

	second := runnerPublish()
	second.Publish.Envelope.Metadata.MessageID = "second"
	second.Publish.Envelope.Body = make([]byte, 460<<10)
	if _, err := proposeFixtureCommand(leader, h.ctx, second); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("single Publish不能侵占P1字节reserve，实际整帧超过剩余P2额度时应拒绝：%v", err)
	}
	if after := leader.Status(); after.PendingProposals != status.PendingProposals || after.PendingBytes != status.PendingBytes {
		t.Fatalf("被拒single帧改变pending预算：before=%+v after=%+v", status, after)
	}

	fence := queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModePausedAll}}
	if _, err := proposeFixtureCommand(leader, h.ctx, fence); err != nil {
		t.Fatalf("P2完整帧占用不得侵占P1 single QueueFence reserve：%v", err)
	}
}

func TestPublicAdmissionLagByteThresholdsOnOwnerProposalPath(t *testing.T) {
	limits := PublicAdmissionLimits()
	limits.SoftLagEntries, limits.SoftLagBytes = 100, 2
	limits.HardLagEntries, limits.HardLagBytes = 100, 4
	h := newAdmissionHarness(t, []uint64{1, 2, 3}, &limits)
	defer func() {
		if h.cancel != nil {
			h.close(t)
		}
	}()
	leader := h.leader(t)
	for id := range h.nodes {
		if id != leader.identity.ReplicaID {
			h.setLink(leader.identity.ReplicaID, id, false)
			h.setLink(id, leader.identity.ReplicaID, false)
		}
	}

	setAdmissionLag(t, h.ctx, leader, 0, 2)
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchPublish("soft-byte-lag")); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("仅达到soft字节lag阈值时必须拒绝P2：%v", err)
	}
	if _, err := proposeFixtureBatch(leader, h.ctx, testBatchACK("soft-byte-lag-p1")); err != nil {
		t.Fatalf("soft字节lag阈值不能拒绝P1 ACK：%v", err)
	}

	setAdmissionLag(t, h.ctx, leader, 0, 4)
	fence := queue.Command{Kind: queue.CmdQueueFence, QueueUID: "q", PartitionUID: "p", Fence: &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModePausedAll}}
	if _, err := proposeFixtureCommand(leader, h.ctx, fence); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("仅达到hard字节lag阈值时必须拒绝外部P1 single：%v", err)
	}
}
