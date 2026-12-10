package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// ReplicaFencedReceipt只由旧承载节点在持久化本机封口并等待副本退出后签发。
type ReplicaFencedReceipt struct {
	Claim        ServiceClaim
	ActionID     ActionID
	AttemptID    AttemptID
	PlanDigest   [32]byte
	OldReplicaID uint64
	Cutover      queue.Position
	Nonce        [16]byte
	Signature    []byte
}

func (r ReplicaFencedReceipt) Clone() ReplicaFencedReceipt {
	r.Signature = append([]byte(nil), r.Signature...)
	return r
}

func ReplicaFencedSigningBytes(r ReplicaFencedReceipt) ([]byte, error) {
	if r.Claim.Validate() != nil || validateMetaText(string(r.ActionID), 1, 128) != nil || r.AttemptID == (AttemptID{}) || r.PlanDigest == ([32]byte{}) || r.OldReplicaID == 0 || r.Cutover.Index == 0 || r.Cutover.Ordinal != 0 || r.Nonce == ([16]byte{}) {
		return nil, errors.New("旧副本封口签名来源不完整")
	}
	r.Signature = nil
	return json.Marshal(struct {
		Domain  string
		Receipt ReplicaFencedReceipt
	}{"RivetMQ/replica-fenced/v1", r})
}

func (r ReplicaFencedReceipt) Verify() error {
	b, err := ReplicaFencedSigningBytes(r)
	if err != nil {
		return err
	}
	if !ed25519.Verify(r.Claim.PublicKey[:], b, r.Signature) {
		return errors.New("旧副本封口签名无效")
	}
	return nil
}

func (r ReplicaFencedReceipt) Matches(intent ReplicaReplacementRecord, e ReplacementExecution) bool {
	return r.Claim.ClusterUID == intent.ClusterUID && r.Claim.MetaGroupUID == intent.MetaGroupUID &&
		r.Claim.Instance.NodeUID == intent.OldNodeUID && r.ActionID == intent.ActionID && r.AttemptID == intent.AttemptID &&
		r.PlanDigest == intent.PlanDigest && r.OldReplicaID == intent.OldReplicaID && r.Cutover == e.Position
}
