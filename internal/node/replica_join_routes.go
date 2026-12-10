package node

import (
	"errors"
	"net"

	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// replicaJoinRoute是出生证明下的短期通信候选，独立于任何已应用ConfState。
// 最终收件仍由partition的同源复制Gate及实际配置校验，不从这里取得投票或业务资格。
type replicaJoinRoute struct {
	route   raftplane.Route
	run     routeRun
	peers   map[string]raftplane.Peer
	current func() bool
}

func (r *routeRegistry) publishJoining(scope raftplane.GroupScope, bindings map[uint64]string, run [16]byte, epoch uint64, peers []raftplane.Peer, current func() bool) error {
	if r == nil || validateGroupScope(scope) != nil || scope.Kind != "DATA" || len(bindings) != 4 || len(peers) != 4 || run == ([16]byte{}) || epoch == 0 || current == nil {
		return errors.New("加入通信候选缺少完整来源或运行身份")
	}
	copyBindings := make(map[uint64]string, 4)
	byNode := make(map[string]bool, 4)
	copyPeers := make(map[string]raftplane.Peer, 4)
	for id, node := range bindings {
		if id == 0 || node == "" || byNode[node] {
			return errors.New("加入通信身份重复或无效")
		}
		copyBindings[id] = node
		byNode[node] = true
	}
	for _, peer := range peers {
		host, port, err := net.SplitHostPort(peer.Endpoint)
		if !byNode[peer.NodeUID] || copyPeers[peer.NodeUID].NodeUID != "" || err != nil || host == "" || port == "" || peer.SAN != host || peer.Fingerprint == ([32]byte{}) {
			return errors.New("加入通信pin未完整覆盖原源及目标")
		}
		copyPeers[peer.NodeUID] = peer
	}
	entry := &replicaJoinRoute{route: raftplane.Route{Scope: scope, Bindings: copyBindings}, run: routeRun{id: run, epoch: epoch}, peers: copyPeers, current: current}
	if !current() {
		return errors.New("加入通信来源已过期")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.joining == nil {
		r.joining = make(map[raftplane.GroupScope]*replicaJoinRoute)
	}
	if _, actual := r.routes[scope]; actual {
		return errors.New("实际成员不能回退到出生候选")
	}
	r.joining[scope] = entry
	return nil
}

func (r *routeRegistry) joiningEntry(scope raftplane.GroupScope) (*replicaJoinRoute, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	entry := r.joining[scope]
	_, actual := r.routes[scope]
	r.mu.RUnlock()
	if actual || entry == nil || !entry.current() {
		return nil, false
	}
	return entry, true
}

func (r *routeRegistry) resolve(scope raftplane.GroupScope) (raftplane.Route, bool) {
	if route, ok := r.resolveActual(scope); ok {
		return route, true
	}
	entry, ok := r.joiningEntry(scope)
	if !ok {
		return raftplane.Route{}, false
	}
	route := raftplane.Route{Scope: scope, Bindings: make(map[uint64]string, len(entry.route.Bindings))}
	for id, node := range entry.route.Bindings {
		route.Bindings[id] = node
	}
	return route, true
}

func (r *routeRegistry) current(scope raftplane.GroupScope, run [16]byte, epoch uint64) bool {
	if r.hasActual(scope) {
		return r.currentActual(scope, run, epoch)
	}
	entry, ok := r.joiningEntry(scope)
	return ok && entry.run.id == run && entry.run.epoch == epoch
}

func (r *routeRegistry) dataPeer(scope raftplane.GroupScope, node string) (raftplane.Peer, error) {
	if r.hasActual(scope) {
		return r.dataActualPeer(scope, node)
	}
	if entry, ok := r.joiningEntry(scope); ok {
		if peer, found := entry.peers[node]; found {
			return peer, nil
		}
	}
	return raftplane.Peer{}, errors.New("没有当前实际成员或新鲜加入候选的scope pin")
}

func (r *routeRegistry) hasActual(scope raftplane.GroupScope) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.routes[scope]
	return ok
}
