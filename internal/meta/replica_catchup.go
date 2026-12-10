package meta

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

// ReplicaCatchUpRequest 用一次性随机数将目标的持久观察绑定到当前领导进程的一次读取。
type ReplicaCatchUpRequest struct {
	Plan                                  queue.ReplicaMembershipPlan
	Source, Target                        ServiceClaim
	Phase                                 queue.ReplicaMembershipPhase
	SourceRun                             [16]byte
	SourceEpoch, SourceTerm, MinimumIndex uint64
	Nonce                                 [16]byte
	Signature                             []byte
}

type ReplicaCatchUpReport struct {
	RequestDigest                                                                   [32]byte
	Reporter                                                                        ServiceClaim
	RunID                                                                           [16]byte
	RuntimeEpoch, ReplicaID, AppliedIndex, CommitIndex, PersistedIndex, AppliedTerm uint64
	GenesisDigest                                                                   [32]byte
	Record                                                                          queue.ReplicaMembershipRecord
	Configuration                                                                   raftpb.ConfState
	RebuildComplete                                                                 bool
	Signature                                                                       []byte
}

func (r ReplicaCatchUpRequest) Clone() ReplicaCatchUpRequest {
	r.Signature = slices.Clone(r.Signature)
	return r
}
func (r ReplicaCatchUpReport) Clone() ReplicaCatchUpReport {
	r.Signature = slices.Clone(r.Signature)
	r.Configuration.Voters = slices.Clone(r.Configuration.Voters)
	r.Configuration.Learners = slices.Clone(r.Configuration.Learners)
	r.Configuration.VotersOutgoing = slices.Clone(r.Configuration.VotersOutgoing)
	r.Configuration.LearnersNext = slices.Clone(r.Configuration.LearnersNext)
	return r
}

func replicaAttestationBytes(domain string, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > 32<<10 {
		return nil, errors.New("副本追平签名载荷超出预算")
	}
	digest := sha256.Sum256(raw)
	return append([]byte(domain+"\x00"), digest[:]...), nil
}

func ReplicaCatchUpRequestSigningBytes(r ReplicaCatchUpRequest) ([]byte, error) {
	p := r.Plan
	if p.Validate() != nil || r.Nonce == ([16]byte{}) || r.SourceRun == ([16]byte{}) || r.SourceEpoch == 0 || r.SourceTerm == 0 || r.MinimumIndex < p.GenesisPosition.Index || r.Phase < queue.ReplicaMembershipLearner || r.Phase > queue.ReplicaMembershipSwitched {
		return nil, errors.New("副本观察的合同、阶段或来源位置无效")
	}
	for _, claim := range []ServiceClaim{r.Source, r.Target} {
		if claim.Validate() != nil || string(claim.ClusterUID) != p.SourceTarget.ClusterUID || string(claim.MetaGroupUID) != p.SourceTarget.MetaGroupUID {
			return nil, errors.New("副本观察的进程身份范围无效")
		}
	}
	sourceMember := slices.ContainsFunc(p.Source[:], func(m queue.ReplicaMember) bool { return m.NodeUID == string(r.Source.Instance.NodeUID) })
	if r.Phase == queue.ReplicaMembershipSwitched {
		sourceMember = slices.ContainsFunc(p.Target[:], func(m queue.ReplicaMember) bool { return m.NodeUID == string(r.Source.Instance.NodeUID) })
	}
	if !sourceMember && !(r.Source == r.Target && r.Phase >= queue.ReplicaMembershipJoint) {
		return nil, errors.New("读取方不是该阶段的投票成员")
	}
	if !slices.Contains(p.Target[:], queue.ReplicaMember{NodeUID: string(r.Target.Instance.NodeUID), ReplicaID: p.NewReplicaID}) {
		return nil, errors.New("报告方不是原定新增副本")
	}
	r.Signature = nil
	return replicaAttestationBytes("rivetmq.replica.catchup.request.v1", r)
}

func VerifyReplicaCatchUpRequest(r ReplicaCatchUpRequest) error {
	b, err := ReplicaCatchUpRequestSigningBytes(r)
	if err != nil {
		return err
	}
	if !ed25519.Verify(r.Source.PublicKey[:], b, r.Signature) {
		return errors.New("追平请求签名无效")
	}
	return nil
}

func ReplicaCatchUpReportSigningBytes(q ReplicaCatchUpRequest, r ReplicaCatchUpReport) ([]byte, error) {
	if err := VerifyReplicaCatchUpRequest(q); err != nil {
		return nil, err
	}
	b, _ := ReplicaCatchUpRequestSigningBytes(q)
	if r.RequestDigest != sha256.Sum256(b) || r.Reporter != q.Target || r.ReplicaID != q.Plan.NewReplicaID || r.RunID == ([16]byte{}) || r.RuntimeEpoch == 0 || r.AppliedTerm == 0 || !r.RebuildComplete {
		return nil, errors.New("追平报告未绑定原请求、目标进程或正文状态")
	}
	if r.Record.Validate() != nil || r.Record.Plan != q.Plan || r.Record.Phase != q.Phase || r.AppliedIndex < max(q.MinimumIndex, r.Record.LastPosition().Index) || r.CommitIndex < r.AppliedIndex || r.PersistedIndex < r.AppliedIndex {
		return nil, errors.New("目标未持久追平原合同的要求位置")
	}
	p := q.Plan
	scope := logcodec.Scope{ClusterUID: p.SourceTarget.ClusterUID, QueueUID: p.SourceTarget.QueueUID, PartitionUID: p.SourceTarget.PartitionUID, OwnerGroupUID: p.SourceTarget.OwnerGroupUID}
	genesis, err := GenesisDigest(scope, p.GenesisPeers[:])
	if err != nil || r.GenesisDigest != genesis {
		return nil, errors.New("追平报告原Genesis不一致")
	}
	var old, next [3]uint64
	for i := range old {
		old[i], next[i] = p.Source[i].ReplicaID, p.Target[i].ReplicaID
	}
	expected := raftpb.ConfState{Voters: next[:]}
	switch q.Phase {
	case queue.ReplicaMembershipLearner:
		expected = raftpb.ConfState{Voters: old[:], Learners: []uint64{p.NewReplicaID}}
	case queue.ReplicaMembershipJoint:
		expected.VotersOutgoing = old[:]
	}
	if expected.Equivalent(r.Configuration) != nil {
		return nil, errors.New("报告的实际成员配置与合同阶段不符")
	}
	r.Signature = nil
	return replicaAttestationBytes("rivetmq.replica.catchup.report.v1", r)
}
func VerifyReplicaCatchUpReport(q ReplicaCatchUpRequest, r ReplicaCatchUpReport) error {
	b, err := ReplicaCatchUpReportSigningBytes(q, r)
	if err != nil {
		return err
	}
	if !ed25519.Verify(r.Reporter.PublicKey[:], b, r.Signature) {
		return errors.New("目标持久追平报告签名无效")
	}
	return nil
}
