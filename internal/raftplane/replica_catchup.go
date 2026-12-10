package raftplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/dong123444/RivetMQ/internal/meta"
	"io"
	"net/http"
	"time"
)

const replicaCatchUpPath = "/node/replica-catchup/v1"
const replicaCatchUpMaxBytes = 64 << 10

type replicaCatchUpHandler interface {
	HandleReplicaCatchUp(context.Context, Peer, meta.ReplicaCatchUpRequest) (meta.ReplicaCatchUpReport, error)
}

// ObserveReplicaCatchUp 仅向本次受信目录给出的目标请求已应用成员记录和正文重建事实。
func (c *Client) ObserveReplicaCatchUp(ctx context.Context, peer Peer, q meta.ReplicaCatchUpRequest) (meta.ReplicaCatchUpReport, error) {
	var empty meta.ReplicaCatchUpReport
	if ctx == nil || meta.VerifyReplicaCatchUpRequest(q) != nil || c.identity.ClusterUID != q.Plan.SourceTarget.ClusterUID || c.identity.NodeUID != string(q.Source.Instance.NodeUID) || peer.NodeUID != string(q.Target.Instance.NodeUID) {
		return empty, errors.New("副本追平请求身份无效")
	}
	maxBytes := min(replicaCatchUpMaxBytes, int(c.limits.MaxControlBytes))
	raw, err := json.Marshal(q)
	if err != nil || len(raw) > maxBytes {
		return empty, errors.New("副本追平请求超过预算")
	}
	ctx, cancel := context.WithTimeout(ctx, c.limits.RequestTimeout)
	defer cancel()
	ctx, done, err := c.begin(ctx)
	if err != nil {
		return empty, err
	}
	defer done()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL(peer)+replicaCatchUpPath, bytes.NewReader(raw))
	if err != nil {
		return empty, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doForBoundPeer(peer, req)
	if err != nil {
		return empty, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return empty, responseError(resp)
	}
	raw, err = io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return empty, err
	}
	var report meta.ReplicaCatchUpReport
	if err := decodeBootstrapJSON(raw, maxBytes, &report); err != nil {
		return empty, err
	}
	if err := meta.VerifyReplicaCatchUpReport(q, report); err != nil {
		return empty, err
	}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	return report, nil
}

func (s *Server) serveReplicaCatchUp(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.EscapedPath() != replicaCatchUpPath || r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.NotFound(w, r)
		return
	}
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	if !s.enterWorker(false, w) {
		return
	}
	defer s.leaveWorker(false)
	deadline := time.Now().Add(s.limits.RequestTimeout)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	maxBytes := min(replicaCatchUpMaxBytes, int(s.limits.MaxControlBytes))
	if r.ContentLength > int64(maxBytes) {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+1))
	var q meta.ReplicaCatchUpRequest
	if err != nil || decodeBootstrapJSON(raw, maxBytes, &q) != nil || meta.VerifyReplicaCatchUpRequest(q) != nil || string(q.Target.Instance.NodeUID) != s.identity.NodeUID || q.Plan.SourceTarget.ClusterUID != s.identity.ClusterUID {
		http.Error(w, "invalid observation request", http.StatusBadRequest)
		return
	}
	t := q.Plan.SourceTarget
	scope := GroupScope{Kind: "DATA", ClusterUID: t.ClusterUID, QueueUID: t.QueueUID, PartitionUID: t.PartitionUID, OwnerGroupUID: t.OwnerGroupUID}
	peer, err := s.identity.authenticatedResolvedPeer(*r.TLS, func(node string) (Peer, error) { return s.identity.dataPeer(scope, node) })
	if err != nil || peer.NodeUID != string(q.Source.Instance.NodeUID) {
		http.Error(w, "source authentication failed", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(replicaCatchUpHandler)
	if !ok {
		http.NotFound(w, r)
		return
	}
	report, err := handler.HandleReplicaCatchUp(ctx, peer, q)
	if err != nil || ctx.Err() != nil {
		http.Error(w, "observation unavailable", http.StatusServiceUnavailable)
		return
	}
	if meta.VerifyReplicaCatchUpReport(q, report) != nil {
		http.Error(w, "invalid target observation", http.StatusInternalServerError)
		return
	}
	raw, err = json.Marshal(report)
	if err != nil || len(raw) > maxBytes {
		http.Error(w, "response too large", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}
