package raftplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
)

const replicaControlPath = "/node/data-replica/v1"
const replicaControlMaxBytes = 64 << 10

// ReplicaControlRequest显式区分Meta协调身份与DATA副本身份，不借用Meta接收者编号。
type ReplicaControlRequest struct {
	Coordinator               meta.ServiceClaim
	ToNodeUID                 string
	MetaBootstrapDigest       [32]byte
	Nonce                     [16]byte
	Kind                      ControlKind
	Scope                     GroupScope
	AttemptID                 meta.AttemptID
	ReplicaID, PlacementEpoch uint64
}

type ReplicaControlResponse struct {
	Request   ReplicaControlRequest
	BootID    [16]byte
	Readiness *meta.ReplicaReadiness
}

func (r ReplicaControlRequest) Validate() error {
	if r.Coordinator.Validate() != nil || !validBootstrapText(r.ToNodeUID) || r.MetaBootstrapDigest == ([32]byte{}) || r.Nonce == ([16]byte{}) || r.Scope.Kind != "DATA" || r.Scope.ClusterUID != string(r.Coordinator.ClusterUID) || !validBootstrapText(string(r.Scope.QueueUID)) || !validBootstrapText(string(r.Scope.PartitionUID)) || !validBootstrapText(string(r.Scope.OwnerGroupUID)) || r.Scope.MetaGroupUID != "" || r.AttemptID == (meta.AttemptID{}) || r.ReplicaID == 0 || r.PlacementEpoch == 0 || r.Kind != ControlEnsureReplica && r.Kind != ControlReplicaReady {
		return errors.New("DATA副本控制请求身份、目标或种类无效")
	}
	return nil
}

func (r ReplicaControlRequest) ValidateResponse(v ReplicaControlResponse) error {
	if r.Validate() != nil || v.Request != r || v.BootID == ([16]byte{}) {
		return errors.New("DATA副本控制响应未绑定原请求或Boot")
	}
	if r.Kind == ControlEnsureReplica {
		if v.Readiness != nil {
			return errors.New("ENSURE响应混入readiness")
		}
		return nil
	}
	f := v.Readiness
	if f == nil || f.Validate() != nil || f.NodeUID != meta.NodeUID(r.ToNodeUID) || f.Scope.ClusterUID != r.Scope.ClusterUID || f.Scope.QueueUID != r.Scope.QueueUID || f.Scope.PartitionUID != r.Scope.PartitionUID || f.Scope.OwnerGroupUID != r.Scope.OwnerGroupUID || f.AttemptID != r.AttemptID || f.ReplicaID != r.ReplicaID || f.PlacementEpoch != r.PlacementEpoch || f.BootID != v.BootID || f.Nonce != r.Nonce {
		return errors.New("DATA副本readiness未绑定完整目标和原nonce")
	}
	return nil
}

func (c *Client) ReplicaControl(ctx context.Context, peer Peer, request ReplicaControlRequest) (ReplicaControlResponse, error) {
	if ctx == nil || request.Validate() != nil || peer.NodeUID != request.ToNodeUID || request.Coordinator.Instance.NodeUID != meta.NodeUID(c.identity.NodeUID) || request.Coordinator.ClusterUID != meta.ClusterUID(c.identity.ClusterUID) || request.MetaBootstrapDigest != c.identity.MetaBootstrapDigest {
		return ReplicaControlResponse{}, errors.New("DATA副本控制与本机或固定目标不符")
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) > min(replicaControlMaxBytes, int(c.limits.MaxControlBytes)) {
		return ReplicaControlResponse{}, errors.New("DATA副本请求超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return ReplicaControlResponse{}, err
	}
	defer done()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+replicaControlPath, bytes.NewReader(payload))
	if err != nil {
		return ReplicaControlResponse{}, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doForBoundPeer(peer, req)
	if err != nil {
		return ReplicaControlResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ReplicaControlResponse{}, responseError(resp)
	}
	maxBytes := min(replicaControlMaxBytes, int(c.limits.MaxControlBytes))
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return ReplicaControlResponse{}, err
	}
	var value ReplicaControlResponse
	if err := decodeBootstrapJSON(body, maxBytes, &value); err != nil {
		return value, err
	}
	if err := request.ValidateResponse(value); err != nil {
		return value, err
	}
	return value, requestCtx.Err()
}

type ReplicaControlHandler interface {
	HandleReplicaControl(context.Context, Peer, ReplicaControlRequest) (ReplicaControlResponse, error)
}

func (s *Server) serveReplicaControl(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != replicaControlPath || r.URL.EscapedPath() != replicaControlPath || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "invalid replica endpoint", http.StatusNotFound)
		return
	}
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	node, err := s.identity.authenticatedNode(*r.TLS)
	if err != nil {
		http.Error(w, "fixed coordinator required", http.StatusUnauthorized)
		return
	}
	peer, _ := s.identity.peer(node)
	handler, ok := s.handler.(ReplicaControlHandler)
	if !ok {
		http.Error(w, "replica control unavailable", http.StatusNotFound)
		return
	}
	maxBytes := min(replicaControlMaxBytes, int(s.limits.MaxControlBytes))
	if r.ContentLength > int64(maxBytes) {
		http.Error(w, "replica request too large", http.StatusRequestEntityTooLarge)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+1))
	var request ReplicaControlRequest
	if err != nil || decodeBootstrapJSON(body, maxBytes, &request) != nil || request.Validate() != nil || request.Coordinator.Instance.NodeUID != meta.NodeUID(node) || request.ToNodeUID != s.identity.NodeUID || request.Scope.ClusterUID != s.identity.ClusterUID || request.MetaBootstrapDigest != s.identity.MetaBootstrapDigest {
		http.Error(w, "replica request rejected", http.StatusBadRequest)
		return
	}
	value, err := handler.HandleReplicaControl(ctx, peer, request)
	if err != nil || ctx.Err() != nil {
		http.Error(w, "replica control unavailable", http.StatusServiceUnavailable)
		return
	}
	if request.ValidateResponse(value) != nil {
		http.Error(w, "replica response rejected", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(value)
	if err != nil || len(encoded) > maxBytes {
		http.Error(w, "replica response too large", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(encoded)
}
