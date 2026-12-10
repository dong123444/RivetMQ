package raftplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
	"unicode/utf8"
)

const (
	metaCapabilityPath     = "/raft/meta-format/v1"
	metaCapabilityMaxBytes = 4 << 10
	metaCapabilityTimeout  = 2 * time.Second
)

var (
	// ErrMetaCapabilityEndpointUnavailable 表示已认证的固定对端没有实现新端点。
	ErrMetaCapabilityEndpointUnavailable = errors.New("RaftPlane Meta capability endpoint unavailable")
	// ErrMetaCapabilityInvalidResponse 表示已认证对端返回了无效能力响应。
	ErrMetaCapabilityInvalidResponse = errors.New("RaftPlane Meta capability response invalid")
)

// MetaCapabilityRequest 是独立 Meta 格式观察端点的规范 JSON 请求。
type MetaCapabilityRequest struct {
	ProtocolVersion uint32   `json:"protocol_version"`
	ClusterUID      string   `json:"cluster_uid"`
	MetaGroupUID    string   `json:"meta_group_uid"`
	FromNodeUID     string   `json:"from_node_uid"`
	ToNodeUID       string   `json:"to_node_uid"`
	FromReplicaID   uint64   `json:"from_replica_id"`
	ToReplicaID     uint64   `json:"to_replica_id"`
	FromBootID      [16]byte `json:"from_boot_id"`
	FromRunID       [16]byte `json:"from_run_id"`
	FromEpoch       uint64   `json:"from_epoch"`
	Nonce           [16]byte `json:"nonce"`
}

// MetaCapabilityResponse 是独立 Meta 格式观察端点的规范 JSON 响应。
type MetaCapabilityResponse struct {
	ProtocolVersion            uint32   `json:"protocol_version"`
	ClusterUID                 string   `json:"cluster_uid"`
	MetaGroupUID               string   `json:"meta_group_uid"`
	NodeUID                    string   `json:"node_uid"`
	ReplicaID                  uint64   `json:"replica_id"`
	BootID                     [16]byte `json:"boot_id"`
	RunID                      [16]byte `json:"run_id"`
	Epoch                      uint64   `json:"epoch"`
	Nonce                      [16]byte `json:"nonce"`
	DecodableMetaFrameVersions []uint16 `json:"decodable_meta_frame_versions"`
}

// MetaCapabilityHandler 是可选的专用能力探测接口，不扩展必需的 Handler。
type MetaCapabilityHandler interface {
	HandleMetaCapability(context.Context, string, MetaCapabilityRequest) (MetaCapabilityResponse, error)
}

func validateMetaCapabilityRequest(request MetaCapabilityRequest) error {
	if request.ProtocolVersion != 1 || !validCapabilityText(request.ClusterUID) || !validCapabilityText(request.MetaGroupUID) || !validCapabilityText(request.FromNodeUID) || !validCapabilityText(request.ToNodeUID) {
		return errors.New("Meta capability request scope is invalid")
	}
	if request.FromReplicaID == 0 || request.ToReplicaID == 0 || request.FromBootID == ([16]byte{}) || request.FromRunID == ([16]byte{}) || request.FromEpoch == 0 || request.Nonce == ([16]byte{}) {
		return errors.New("Meta capability request identity is incomplete")
	}
	return nil
}

func validateMetaCapabilityResponse(request MetaCapabilityRequest, response MetaCapabilityResponse) error {
	if response.ProtocolVersion != 1 || response.ClusterUID != request.ClusterUID || response.MetaGroupUID != request.MetaGroupUID || response.NodeUID != request.ToNodeUID || response.ReplicaID != request.ToReplicaID || response.Nonce != request.Nonce {
		return errors.New("Meta capability response binding mismatch")
	}
	if !validCapabilityText(response.NodeUID) || response.BootID == ([16]byte{}) || response.RunID == ([16]byte{}) || response.Epoch == 0 {
		return errors.New("Meta capability response identity is incomplete")
	}
	versions := response.DecodableMetaFrameVersions
	if len(versions) == 0 || len(versions) > 32 || versions[0] != 1 {
		return errors.New("Meta capability versions are invalid")
	}
	for index, version := range versions {
		if version == 0 || (index > 0 && versions[index-1] >= version) {
			return errors.New("Meta capability versions are not strictly increasing")
		}
	}
	return nil
}

func validCapabilityText(value string) bool {
	return value != "" && len(value) <= 128 && utf8.ValidString(value)
}

func decodeMetaCapabilityRequest(data []byte) (MetaCapabilityRequest, error) {
	var request MetaCapabilityRequest
	if err := decodeMetaCapabilityJSON(data, &request); err != nil {
		return MetaCapabilityRequest{}, err
	}
	if err := validateMetaCapabilityRequest(request); err != nil {
		return MetaCapabilityRequest{}, err
	}
	return request, nil
}

func decodeMetaCapabilityResponse(data []byte) (MetaCapabilityResponse, error) {
	var response MetaCapabilityResponse
	if err := decodeMetaCapabilityJSON(data, &response); err != nil {
		return MetaCapabilityResponse{}, err
	}
	return response, nil
}

func decodeMetaCapabilityJSON(data []byte, destination any) error {
	if len(data) == 0 || len(data) > metaCapabilityMaxBytes {
		return errors.New("Meta capability JSON length is invalid")
	}
	return decodeCanonical(data, destination)
}

func (s *Server) serveMetaCapability(w http.ResponseWriter, r *http.Request) {
	if !s.enterWorker(true, w) {
		return
	}
	defer s.leaveWorker(true)
	if r.Method != http.MethodPost || r.URL.Path != metaCapabilityPath || r.URL.RawQuery != "" {
		http.Error(w, "invalid Meta capability endpoint", http.StatusNotFound)
		return
	}
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusUnauthorized)
		return
	}
	peer, err := s.identity.authenticatedNode(*r.TLS)
	if err != nil {
		http.Error(w, "peer authentication failed", http.StatusUnauthorized)
		return
	}
	handler, ok := s.handler.(MetaCapabilityHandler)
	if !ok {
		http.Error(w, "Meta capability endpoint unavailable", http.StatusNotFound)
		return
	}
	if r.ContentLength > metaCapabilityMaxBytes {
		http.Error(w, "Meta capability request too large", http.StatusRequestEntityTooLarge)
		return
	}
	controller := http.NewResponseController(w)
	deadline := time.Now().Add(metaCapabilityTimeout)
	if limit := time.Now().Add(s.limits.RequestTimeout); limit.Before(deadline) {
		deadline = limit
	}
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	body, err := io.ReadAll(io.LimitReader(r.Body, metaCapabilityMaxBytes+1))
	if err != nil || len(body) > metaCapabilityMaxBytes {
		http.Error(w, "invalid or oversized Meta capability request", http.StatusBadRequest)
		return
	}
	request, err := decodeMetaCapabilityRequest(body)
	if err != nil || request.ClusterUID != s.identity.ClusterUID || request.FromNodeUID != peer || request.ToNodeUID != s.identity.NodeUID {
		http.Error(w, "invalid Meta capability request", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	response, err := handler.HandleMetaCapability(ctx, peer, request)
	if err != nil {
		http.Error(w, "Meta capability request unavailable", http.StatusServiceUnavailable)
		return
	}
	if err = validateMetaCapabilityResponse(request, response); err != nil {
		http.Error(w, "Meta capability handler returned invalid response", http.StatusInternalServerError)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil || len(encoded) > metaCapabilityMaxBytes {
		http.Error(w, "Meta capability response exceeds budget", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

// ProbeMetaCapability 使用现有固定 peer client 和请求槽完成一次有界探测。
func (c *Client) ProbeMetaCapability(ctx context.Context, request MetaCapabilityRequest) (MetaCapabilityResponse, error) {
	if ctx == nil {
		return MetaCapabilityResponse{}, errors.New("context不能为空")
	}
	if request.ClusterUID != c.identity.ClusterUID || request.FromNodeUID != c.identity.NodeUID {
		return MetaCapabilityResponse{}, errors.New("Meta capability source identity mismatch")
	}
	peer, ok := c.identity.peer(request.ToNodeUID)
	if !ok || request.ToNodeUID == c.identity.NodeUID {
		return MetaCapabilityResponse{}, errors.New("Meta capability target is not a fixed remote peer")
	}
	if request.Nonce == ([16]byte{}) {
		if _, err := rand.Read(request.Nonce[:]); err != nil {
			return MetaCapabilityResponse{}, fmt.Errorf("generate Meta capability nonce: %w", err)
		}
		if request.Nonce == ([16]byte{}) {
			return MetaCapabilityResponse{}, errors.New("generated Meta capability nonce is zero")
		}
	}
	if err := validateMetaCapabilityRequest(request); err != nil {
		return MetaCapabilityResponse{}, err
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return MetaCapabilityResponse{}, err
	}
	if len(payload) > metaCapabilityMaxBytes {
		return MetaCapabilityResponse{}, errors.New("Meta capability request exceeds budget")
	}
	timeout := metaCapabilityTimeout
	if c.limits.RequestTimeout < timeout {
		timeout = c.limits.RequestTimeout
	}
	if deadline, hasDeadline := ctx.Deadline(); !hasDeadline || time.Until(deadline) > timeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	requestCtx, done, err := c.begin(ctx)
	if err != nil {
		return MetaCapabilityResponse{}, err
	}
	defer done()
	httpRequest, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpointURL(peer)+metaCapabilityPath, bytes.NewReader(payload))
	if err != nil {
		return MetaCapabilityResponse{}, err
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	response, err := c.doForPeer(peer, httpRequest)
	if err != nil {
		return MetaCapabilityResponse{}, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return MetaCapabilityResponse{}, ErrMetaCapabilityEndpointUnavailable
	}
	if response.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(response.Body, 1024))
		// 取消与EOF可同时到达；即使ReadAll没有返回读取错误，也不能丢失请求预算耗尽事实。
		if contextErr := requestCtx.Err(); contextErr != nil {
			return MetaCapabilityResponse{}, contextErr
		}
		if readErr != nil {
			return MetaCapabilityResponse{}, readErr
		}
		return MetaCapabilityResponse{}, fmt.Errorf("RaftPlane HTTP %d: %s", response.StatusCode, bytes.TrimSpace(body))
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, metaCapabilityMaxBytes+1))
	if contextErr := requestCtx.Err(); contextErr != nil {
		return MetaCapabilityResponse{}, contextErr
	}
	if err != nil {
		return MetaCapabilityResponse{}, err
	}
	if len(body) > metaCapabilityMaxBytes {
		return MetaCapabilityResponse{}, fmt.Errorf("%w: response body exceeds budget", ErrMetaCapabilityInvalidResponse)
	}
	decoded, err := decodeMetaCapabilityResponse(body)
	if err != nil {
		return MetaCapabilityResponse{}, fmt.Errorf("%w: %v", ErrMetaCapabilityInvalidResponse, err)
	}
	if err = validateMetaCapabilityResponse(request, decoded); err != nil {
		return MetaCapabilityResponse{}, fmt.Errorf("%w: %v", ErrMetaCapabilityInvalidResponse, err)
	}
	return decoded, nil
}
