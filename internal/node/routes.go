package node

import (
	"errors"
	"net"
	"slices"
	"sync"

	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type routeRegistry struct {
	mu        sync.RWMutex
	routes    map[raftplane.GroupScope]raftplane.Route
	runs      map[raftplane.GroupScope]routeRun
	dataPeers map[raftplane.GroupScope]map[string]raftplane.Peer
	joining   map[raftplane.GroupScope]*replicaJoinRoute
}

type routeRun struct {
	id    [16]byte
	epoch uint64
}

func newRouteRegistry() *routeRegistry {
	return &routeRegistry{routes: make(map[raftplane.GroupScope]raftplane.Route), runs: make(map[raftplane.GroupScope]routeRun), dataPeers: make(map[raftplane.GroupScope]map[string]raftplane.Peer), joining: make(map[raftplane.GroupScope]*replicaJoinRoute)}
}

func (r *routeRegistry) publish(scope raftplane.GroupScope, actual raftpb.ConfState, bindings map[uint64]string, run [16]byte, epoch uint64, peers ...raftplane.Peer) error {
	if r == nil {
		return errors.New("route registry为空")
	}
	if err := validateGroupScope(scope); err != nil || run == ([16]byte{}) || epoch == 0 {
		return errors.New("route scope或本机run/epoch无效")
	}
	if storage.ValidateRaftConfState(actual) != nil || len(bindings) == 0 {
		return errors.New("actual ConfState无效或bindings为空")
	}
	// Meta仍只允许固定稳定voter；DATA信任覆盖实际joint成员并集。
	if scope.Kind == "META" && (len(actual.Learners) != 0 || len(actual.VotersOutgoing) != 0 || len(actual.LearnersNext) != 0 || actual.AutoLeave) {
		return errors.New("Meta不允许动态成员配置")
	}
	members := slices.Clone(actual.Voters)
	for _, group := range [][]uint64{actual.Learners, actual.VotersOutgoing, actual.LearnersNext} {
		members = append(members, group...)
	}
	slices.Sort(members)
	members = slices.Compact(members)
	if len(members) != len(bindings) {
		return errors.New("actual ConfState与bindings不完整")
	}
	seen := make(map[string]struct{}, len(bindings))
	for _, id := range members {
		node := bindings[id]
		if node == "" {
			return errors.New("actual voter缺少静态NodeUID绑定")
		}
		if _, exists := seen[node]; exists {
			return errors.New("多个voter绑定到同一NodeUID")
		}
		seen[node] = struct{}{}
	}
	for id, node := range bindings {
		if !slices.Contains(members, id) || node == "" {
			return errors.New("静态binding不属于actual ConfState")
		}
	}
	dataPeers := make(map[string]raftplane.Peer, len(peers))
	if len(peers) > 0 {
		if scope.Kind != "DATA" || len(peers) != len(bindings) {
			return errors.New("DATA证书绑定必须完整对应实际成员")
		}
		for _, peer := range peers {
			host, port, err := net.SplitHostPort(peer.Endpoint)
			if _, member := seen[peer.NodeUID]; !member || err != nil || host == "" || port == "" || peer.SAN != host || peer.Fingerprint == ([32]byte{}) {
				return errors.New("DATA成员证书绑定无效")
			}
			if _, duplicate := dataPeers[peer.NodeUID]; duplicate {
				return errors.New("DATA证书成员重复")
			}
			dataPeers[peer.NodeUID] = peer
		}
	}
	copyBindings := make(map[uint64]string, len(bindings))
	for id, node := range bindings {
		copyBindings[id] = node
	}
	r.mu.Lock()
	r.routes[scope] = raftplane.Route{Scope: scope, Bindings: copyBindings}
	r.runs[scope] = routeRun{id: run, epoch: epoch}
	r.dataPeers[scope] = dataPeers
	delete(r.joining, scope)
	r.mu.Unlock()
	return nil
}

func (r *routeRegistry) resolveActual(scope raftplane.GroupScope) (raftplane.Route, bool) {
	if r == nil {
		return raftplane.Route{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	route, ok := r.routes[scope]
	if !ok {
		return raftplane.Route{}, false
	}
	copyRoute := raftplane.Route{Scope: route.Scope, Bindings: make(map[uint64]string, len(route.Bindings))}
	for id, node := range route.Bindings {
		copyRoute.Bindings[id] = node
	}
	return copyRoute, true
}

func (r *routeRegistry) currentActual(scope raftplane.GroupScope, run [16]byte, epoch uint64) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	current, ok := r.runs[scope]
	return ok && current.id == run && current.epoch == epoch
}

func (r *routeRegistry) remove(scope raftplane.GroupScope) {
	if r == nil {
		return
	}
	r.mu.Lock()
	delete(r.routes, scope)
	delete(r.runs, scope)
	delete(r.dataPeers, scope)
	delete(r.joining, scope)
	r.mu.Unlock()
}

// DATA信任与实际route一起发布、撤销，不读取任意ACTIVE目录节点作为成员。
func (r *routeRegistry) dataActualPeer(scope raftplane.GroupScope, node string) (raftplane.Peer, error) {
	if r == nil || scope.Kind != "DATA" {
		return raftplane.Peer{}, errors.New("不是DATA作用域")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	peer, ok := r.dataPeers[scope][node]
	if !ok {
		return raftplane.Peer{}, errors.New("没有实际DATA成员证书绑定")
	}
	return peer, nil
}

func (r *routeRegistry) dataHandshakePeer(node string) (raftplane.Peer, error) {
	if r == nil {
		return raftplane.Peer{}, errors.New("没有DATA route")
	}
	r.mu.RLock()
	joining := make([]*replicaJoinRoute, 0, len(r.joining))
	for _, entry := range r.joining {
		joining = append(joining, entry)
	}
	var found raftplane.Peer
	for _, peers := range r.dataPeers {
		if peer, ok := peers[node]; ok {
			if found.NodeUID != "" && peer != found {
				r.mu.RUnlock()
				return raftplane.Peer{}, errors.New("DATA成员存在冲突证书绑定")
			}
			found = peer
		}
	}
	r.mu.RUnlock()
	// 新鲜检查可能取得Gate锁；不能在registry锁内调用。
	for _, entry := range joining {
		if !entry.current() {
			continue
		}
		if peer, ok := entry.peers[node]; ok {
			if found.NodeUID != "" && peer != found {
				return raftplane.Peer{}, errors.New("DATA出生候选存在冲突证书绑定")
			}
			found = peer
		}
	}
	if found.NodeUID == "" {
		return raftplane.Peer{}, errors.New("没有DATA握手候选")
	}
	return found, nil
}

func validateGroupScope(scope raftplane.GroupScope) error {
	switch scope.Kind {
	case "META":
		if scope.ClusterUID == "" || scope.MetaGroupUID == "" || scope.QueueUID != "" || scope.PartitionUID != "" || scope.OwnerGroupUID != "" {
			return errors.New("META scope必须且只能包含cluster与meta group")
		}
	case "DATA":
		if scope.ClusterUID == "" || scope.QueueUID == "" || scope.PartitionUID == "" || scope.OwnerGroupUID == "" || scope.MetaGroupUID != "" {
			return errors.New("DATA scope必须包含完整partition且不能包含meta group")
		}
	default:
		return errors.New("未知Raft group kind")
	}
	return nil
}
