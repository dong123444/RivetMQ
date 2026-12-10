package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// enrollmentWorker独立于证明续期，每轮只尝试一个JOINING节点，失败后游标仍前进。
func (r *Runtime) enrollmentWorker() {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	var after meta.NodeUID
	for {
		select {
		case <-r.externalCtx.Done():
			return
		case <-tick.C:
		}
		if r.serviceDataPausedForTest.Load() || r.externalSealed.Load() || r.closing.Load() {
			continue
		}
		runner := r.meta.Load()
		if runner == nil || localMetaReplica(r.options) == 0 {
			continue
		}
		state := runner.Status()
		if !state.Ready || !state.Leader || state.LeaderID != localMetaReplica(r.options) {
			continue
		}
		ctx, cancel := context.WithTimeout(r.externalCtx, 2*time.Second)
		proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryClusterNodes}, randomNonce())
		if err == nil {
			nodes := proof.Value.Nodes
			sort.Slice(nodes, func(i, j int) bool { return nodes[i].UID < nodes[j].UID })
			var joining []meta.NodeUID
			for _, node := range nodes {
				if node.State == meta.NodeJoining && r.metaReplica(node.UID) == 0 {
					joining = append(joining, node.UID)
				}
			}
			if len(joining) > 0 {
				index := sort.Search(len(joining), func(i int) bool { return joining[i] > after })
				if index == len(joining) {
					index = 0
				}
				after = joining[index]
				_ = r.reconcileEnrolledNode(ctx, after)
			}
		}
		cancel()
	}
}

func (r *Runtime) reconcileEnrolledNode(ctx context.Context, uid meta.NodeUID) error {
	proof, err := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: uid}, randomNonce())
	if err != nil {
		return err
	}
	view := proof.Value.BootstrapNode
	if !proof.Value.Found || view == nil || view.Validate() != nil || view.Node.State != meta.NodeJoining {
		return errors.New("待加入节点缺少当前JOINING登记")
	}
	peer, err := bootstrapPeer(*view, string(uid))
	if err != nil {
		return err
	}
	request := raftplane.InitRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(uid), ControllerReplicaID: localMetaReplica(r.options), FromBootID: r.bootID, Nonce: randomNonce(), MetaBootstrapDigest: r.options.metaBootstrapDigest(), ExpectedRevision: view.Node.Revision, DiscoverBoot: true}
	response, err := r.client.ProbeNode(ctx, peer, request)
	if err != nil {
		return err
	}
	receipt := response.Receipt
	action := internalActionID("enrollment-activate", string(r.options.ClusterUID), string(r.options.MetaGroupUID), string(view.Operation.OperationID), string(uid), fmt.Sprint(receipt.Revision), hex.EncodeToString(receipt.BootID[:]), receipt.Endpoints.Client, receipt.Endpoints.Admin, receipt.Endpoints.Raft, receipt.Binding.SAN, hex.EncodeToString(receipt.Binding.Fingerprint[:]))
	nonce := sha256.Sum256([]byte("rivetmq/enrollment-activation-nonce/v1/" + string(action)))
	copy(receipt.Nonce[:], nonce[:16])
	// 每轮都重新挑战同一实际Boot；CAS和固定原Action承担崩溃/换主后的幂等恢复。
	result, err := r.ActivateDataNode(ctx, meta.AdminContext{ActionID: action, Principal: "rivetmq-enrollment-coordinator", Reason: "核验已登记DATA节点的当前启动身份"}, receipt)
	if err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		return errors.Join(metaraft.ErrNotAdmitted, fmt.Errorf("激活原动作结果: %s", result.Code))
	}
	return nil
}
