package raftplane

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
)

// 握手只确认候选证书；每个实际请求仍须再次核对完整DATA作用域。
func (i Identity) authenticatedTransportPeer(ctx context.Context, state tls.ConnectionState) (Peer, error) {
	if peer, err := i.authenticatedBootstrapPeer(ctx, state); err == nil {
		return peer, nil
	}
	return i.authenticatedResolvedPeer(state, i.ResolveDataHandshakePeer)
}

func (i Identity) dataPeer(scope GroupScope, node string) (Peer, error) {
	if scope.Kind != "DATA" || scope.ClusterUID != i.ClusterUID || i.ResolveDataPeer == nil {
		return Peer{}, errors.New("没有本机DATA作用域信任")
	}
	peer, err := i.ResolveDataPeer(scope, node)
	if err != nil || peer.NodeUID != node || validatePeerBinding(peer) != nil {
		return Peer{}, errors.New("DATA作用域没有当前目标绑定")
	}
	return peer, nil
}

func (i Identity) scopedPeer(h Header) (Peer, error) {
	if peer, fixed := i.peer(h.ToNode); fixed {
		return peer, nil
	}
	return i.dataPeer(h.Scope, h.ToNode)
}

func (i Identity) authenticatedDataNode(state tls.ConnectionState, h Header) (string, error) {
	if node, err := i.authenticatedNode(state); err == nil {
		return node, nil
	}
	peer, err := i.authenticatedResolvedPeer(state, func(node string) (Peer, error) { return i.dataPeer(h.Scope, node) })
	return peer.NodeUID, err
}

const maxDataPeerClients = 64

type dataPeerClient struct {
	peer      Peer
	transport *http.Transport
	client    *http.Client
	active    int
	serial    uint64
}

// 缓存只保留固定数量的目标；仅逐出无在途响应的最旧项，不丢弃真实owner。
func (c *Client) leaseDataClient(peer Peer) (*dataPeerClient, func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, errors.New("RaftPlane client已关闭")
	}
	if c.dataClients == nil {
		c.dataClients = make(map[string]*dataPeerClient)
	}
	entry := c.dataClients[peer.NodeUID]
	if entry != nil && entry.peer != peer {
		if entry.active != 0 {
			return nil, nil, errors.New("旧DATA绑定仍有在途响应")
		}
		entry.transport.CloseIdleConnections()
		delete(c.dataClients, peer.NodeUID)
		entry = nil
	}
	if entry == nil {
		if len(c.dataClients) >= maxDataPeerClients {
			var oldest *dataPeerClient
			for _, candidate := range c.dataClients {
				if candidate.active == 0 && (oldest == nil || candidate.serial < oldest.serial) {
					oldest = candidate
				}
			}
			if oldest == nil {
				return nil, nil, errors.New("DATA目标连接缓存全部在途")
			}
			oldest.transport.CloseIdleConnections()
			delete(c.dataClients, oldest.peer.NodeUID)
		}
		base := c.transports[c.identity.NodeUID]
		if base == nil {
			return nil, nil, errors.New("本机Transport缺失")
		}
		tr := base.Clone()
		tr.TLSClientConfig = base.TLSClientConfig.Clone()
		tr.TLSClientConfig.ServerName = peer.SAN
		tr.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error { return c.identity.verifyPeerState(state, peer) }
		entry = &dataPeerClient{peer: peer, transport: tr, client: &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("DATA禁止HTTP重定向") }}}
		c.dataClients[peer.NodeUID] = entry
	}
	c.dataClientSerial++
	entry.serial, entry.active = c.dataClientSerial, entry.active+1
	release := func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		entry.active--
		if c.closed {
			entry.transport.CloseIdleConnections()
		}
	}
	return entry, release, nil
}

// 连接复用不缓存权限。每次发送和取得响应均重新核当前scope、pin与证书有效期。
func (c *Client) doForScopedPeer(peer Peer, h Header, req *http.Request) (*http.Response, error) {
	if _, fixed := c.identity.peer(peer.NodeUID); fixed {
		return c.doForPeer(peer, req)
	}
	current, err := c.identity.dataPeer(h.Scope, peer.NodeUID)
	if err != nil || current != peer {
		return nil, errors.New("发送前DATA绑定已改变")
	}
	resp, err := c.doForBoundPeer(peer, req)
	if err != nil {
		return nil, err
	}
	current, err = c.identity.dataPeer(h.Scope, peer.NodeUID)
	if err != nil || current != peer {
		return nil, errors.Join(errors.New("DATA响应当前绑定已改变"), resp.Body.Close())
	}
	return resp, nil
}

// peer必须由调用入口从受信Meta事实固定；此函数只验证该确切TLS目标，不建立一般信任。
func (c *Client) doForBoundPeer(peer Peer, req *http.Request) (*http.Response, error) {
	if validatePeerBinding(peer) != nil {
		return nil, errors.New("目标绑定无效")
	}
	if fixed, ok := c.identity.peer(peer.NodeUID); ok {
		if fixed.Endpoint != peer.Endpoint || fixed.SAN != peer.SAN || fixed.Fingerprint != peer.Fingerprint {
			return nil, errors.New("固定目标不得回退动态绑定")
		}
		return c.doForPeer(fixed, req)
	}
	entry, release, err := c.leaseDataClient(peer)
	if err != nil {
		return nil, err
	}
	resp, err := entry.client.Do(req)
	if err != nil {
		release()
		return nil, err
	}
	if resp.TLS == nil || c.identity.verifyPeerState(*resp.TLS, peer) != nil {
		closeErr := resp.Body.Close()
		release()
		return nil, errors.Join(errors.New("DATA响应证书或当前绑定不匹配"), closeErr)
	}
	resp.Body = &completionBody{ReadCloser: resp.Body, finish: release}
	return resp, nil
}
