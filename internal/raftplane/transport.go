package raftplane

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"

	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type Route struct {
	Scope    GroupScope
	Bindings map[uint64]string
}
type ResolveRoute func(GroupScope) (Route, bool)
type CurrentRun func(GroupScope, [16]byte, uint64) bool

type Transport struct {
	client        *Client
	localNode     string
	bootID        [16]byte
	limits        Limits
	resolve       ResolveRoute
	current       CurrentRun
	queue         chan outbound
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
	closeOnce     sync.Once
	mu            sync.Mutex
	closed        bool
	peerMessages  map[string]int
	peerBytes     map[string]uint64
	nodeBytes     uint64
	onUnreachable func(GroupScope, uint64, uint64)
}
type outbound struct {
	header  Header
	message raftpb.Message
	bytes   uint64
}

func NewTransport(client *Client, localNode string, bootID [16]byte, limits Limits, resolve ResolveRoute, current CurrentRun) (*Transport, error) {
	if client == nil || localNode == "" || bootID == ([16]byte{}) || resolve == nil || current == nil {
		return nil, errors.New("RaftPlane transport配置不完整")
	}
	limits, err := normalizeLimits(limits)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{client: client, localNode: localNode, bootID: bootID, limits: limits, resolve: resolve, current: current, queue: make(chan outbound, 128), ctx: ctx, cancel: cancel, done: make(chan struct{}), peerMessages: make(map[string]int), peerBytes: make(map[string]uint64)}
	var workers sync.WaitGroup
	for i := 0; i < 128; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); t.worker() }()
	}
	go func() { workers.Wait(); close(t.done) }()
	return t, nil
}
func (t *Transport) SetUnreachableHandler(handler func(GroupScope, uint64, uint64)) {
	t.mu.Lock()
	t.onUnreachable = handler
	t.mu.Unlock()
}
func (t *Transport) Meta() metaraft.Transport               { return metaTransport{t} }
func (t *Transport) Data() partition.Transport              { return dataTransport{t} }
func (t *Transport) Snapshots() partition.SnapshotTransport { return t }

func (t *Transport) header(scope GroupScope, from, to uint64, run [16]byte, epoch uint64) (Header, string, error) {
	route, ok := t.resolve(scope)
	if !ok || route.Scope != scope {
		return Header{}, "", errors.New("没有匹配的实际peer route")
	}
	fromNode, fromOK := route.Bindings[from]
	toNode, toOK := route.Bindings[to]
	if !fromOK || !toOK || fromNode != t.localNode {
		return Header{}, "", errors.New("route成员映射与本机身份不匹配")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return Header{}, "", err
	}
	h := Header{Scope: scope, FromNode: fromNode, ToNode: toNode, From: from, To: to, BootID: t.bootID, RunID: run, Nonce: nonce, Epoch: epoch}
	if scope.Kind == "META" {
		h.MetaBootstrapDigest = t.client.identity.MetaBootstrapDigest
	}
	if err := h.Validate(); err != nil {
		return Header{}, "", err
	}
	return h, toNode, nil
}
func (t *Transport) tryMeta(identity metastore.Identity, run [16]byte, epoch uint64, message raftpb.Message) bool {
	scope := GroupScope{Kind: "META", ClusterUID: string(identity.ClusterUID), MetaGroupUID: string(identity.MetaGroupUID)}
	h, peer, err := t.header(scope, message.From, message.To, run, epoch)
	if err != nil || !t.current(scope, run, epoch) {
		return false
	}
	if expected, ok := identityForTarget(identity, message.To); !ok || expected != peer {
		return false
	}
	return t.tryQueue(h, peer, message)
}

type metaTransport struct{ owner *Transport }
type dataTransport struct{ owner *Transport }

func (m metaTransport) TrySend(identity metastore.Identity, run [16]byte, epoch uint64, message raftpb.Message) bool {
	return m.owner.tryMeta(identity, run, epoch, message)
}
func (d dataTransport) TrySend(identity storage.Identity, run [16]byte, epoch uint64, message raftpb.Message) bool {
	scope := GroupScope{Kind: "DATA", ClusterUID: identity.Scope.ClusterUID, QueueUID: identity.Scope.QueueUID, PartitionUID: identity.Scope.PartitionUID, OwnerGroupUID: identity.Scope.OwnerGroupUID}
	h, peer, err := d.owner.header(scope, message.From, message.To, run, epoch)
	if err != nil || !d.owner.current(scope, run, epoch) {
		return false
	}
	return d.owner.tryQueue(h, peer, message)
}
func identityForTarget(identity metastore.Identity, to uint64) (string, bool) {
	for _, p := range identity.InitialPeers {
		if p.ReplicaID == to {
			return string(p.NodeUID), true
		}
	}
	return "", false
}
func (t *Transport) tryQueue(h Header, peer string, message raftpb.Message) bool {
	if !allowedRaftType(message.Type) || message.From != h.From || message.To != h.To {
		return false
	}
	if err := validateMessageObject(message, t.limits.MaxRecordBytes, true); err != nil {
		return false
	}
	parts := []raftpb.Message{message}
	if message.Type == raftpb.MsgApp && len(message.Entries) > 0 {
		max := t.limits.MaxRecordBytes - recordFixedBytes - uint64(t.limits.MaxHeaderBytes)
		split, err := splitAppendViews(message, max)
		if err != nil {
			return false
		}
		parts = split
	}
	for _, part := range parts {
		payloadSize := uint64(part.Size())
		if payloadSize == 0 || payloadSize > t.limits.MaxRecordBytes-recordFixedBytes-uint64(t.limits.MaxHeaderBytes) {
			return false
		}
		t.mu.Lock()
		if t.closed || t.peerMessages[peer] >= t.limits.MaxQueueMessages || payloadSize > t.limits.MaxQueueBytes-t.peerBytes[peer] || payloadSize > t.limits.MaxNodeQueueBytes-t.nodeBytes {
			t.mu.Unlock()
			return false
		}
		t.peerMessages[peer]++
		t.peerBytes[peer] += payloadSize
		t.nodeBytes += payloadSize
		clone := cloneMessage(part)
		item := outbound{header: h, message: clone, bytes: payloadSize}
		select {
		case t.queue <- item:
			t.mu.Unlock()
		default:
			t.peerMessages[peer]--
			t.peerBytes[peer] -= payloadSize
			t.nodeBytes -= payloadSize
			t.mu.Unlock()
			return false
		}
	}
	return true
}
func (t *Transport) worker() {
	for item := range t.queue {
		peer := item.header.ToNode
		scope := item.header.Scope
		if t.current(scope, item.header.RunID, item.header.Epoch) {
			if err := t.client.Send(t.ctx, item.header, item.message); err != nil {
				if t.ctx.Err() == nil {
					t.reportUnreachable(scope, item.header.To, item.header.Epoch)
				}
			}
		} else {
			t.reportUnreachable(scope, item.header.To, item.header.Epoch)
		}
		t.mu.Lock()
		if t.peerMessages[peer] > 0 {
			t.peerMessages[peer]--
		}
		if t.peerBytes[peer] >= item.bytes {
			t.peerBytes[peer] -= item.bytes
		}
		if t.nodeBytes >= item.bytes {
			t.nodeBytes -= item.bytes
		}
		t.mu.Unlock()
	}
}
func (t *Transport) reportUnreachable(scope GroupScope, peer, epoch uint64) {
	t.mu.Lock()
	fn := t.onUnreachable
	t.mu.Unlock()
	if fn != nil {
		fn(scope, peer, epoch)
	}
}

func (t *Transport) TransferSnapshot(ctx context.Context, identity storage.Identity, run [16]byte, epoch uint64, message raftpb.Message, manifest storage.SnapshotManifest, source partition.SnapshotSource) error {
	scope := GroupScope{Kind: "DATA", ClusterUID: identity.Scope.ClusterUID, QueueUID: identity.Scope.QueueUID, PartitionUID: identity.Scope.PartitionUID, OwnerGroupUID: identity.Scope.OwnerGroupUID}
	h, _, err := t.header(scope, message.From, message.To, run, epoch)
	if err != nil {
		return err
	}
	if !t.current(scope, run, epoch) {
		return errors.New("snapshot源Run已过期")
	}
	exporter, ok := source.(interface {
		OpenSnapshotExport(context.Context, storage.SnapshotManifest) (storage.SnapshotExport, error)
	})
	if !ok {
		return errors.New("snapshot来源没有真实流式export接口")
	}
	export, err := exporter.OpenSnapshotExport(ctx, manifest)
	if err != nil {
		return err
	}
	if !t.current(scope, run, epoch) {
		return errors.Join(errors.New("snapshot源Run在export期间过期"), export.Close(ctx))
	}
	return t.client.Snapshot(ctx, h, message, manifest, export)
}
func (t *Transport) Close(ctx context.Context) error {
	if t == nil {
		return nil
	}
	t.closeOnce.Do(func() { t.mu.Lock(); t.closed = true; t.cancel(); close(t.queue); t.mu.Unlock() })
	select {
	case <-t.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var _ metaraft.Transport = metaTransport{}
var _ partition.Transport = dataTransport{}
var _ partition.SnapshotTransport = (*Transport)(nil)
