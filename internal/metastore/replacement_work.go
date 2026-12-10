package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

const MaxNodeReplacementWork = 1024

// ReplacementWork 是分配首页的调度提示。实际打开或变更成员时另取原动作的线性证明。
type ReplacementWork struct {
	ActionID      meta.ActionID
	NodeUID       meta.NodeUID
	QueueUID      queue.QueueUID
	PartitionUID  queue.PartitionUID
	OwnerGroupUID queue.OwnerGroupUID
	Joining       bool
	Retiring      bool
	// RetiringJoinedReplicaID 是从原始 Genesis 与正式切换证明推导的精确旧出生 ID；
	// 零值表示旧副本本身属于 Genesis。它仅提示盘点目录，不授予打开权限。
	RetiringJoinedReplicaID uint64
}

func readReplacementWork(tx *bolt.Tx, node meta.NodeUID) ([]ReplacementWork, error) {
	active := tx.Bucket(bucketActiveReplicaReplacements)
	if active == nil {
		return nil, errors.New("缺少活动替换索引")
	}
	c := active.Cursor()
	var result []ReplacementWork
	count := 0
	for part, action := c.First(); part != nil; part, action = c.Next() {
		count++
		if count > MaxNodeReplacementWork {
			return nil, errors.New("活动替换超过目录容量")
		}
		var record meta.ReplicaReplacementRecord
		found, err := readStateValue(tx.Bucket(bucketReplicaReplacements), action, &record)
		if err != nil {
			return nil, err
		}
		if !found || record.Validate() != nil || string(record.PartitionUID) != string(part) || string(record.ActionID) != string(action) {
			return nil, errors.New("活动替换索引与原意图不一致")
		}
		joining := record.TargetNodeUID == node
		involved := joining
		for _, src := range record.SourceReplicas {
			involved = involved || src.NodeUID == node
		}
		if involved {
			view := &boltReadView{tx: tx}
			e, found := view.ReplacementExecution(record.ActionID)
			_, fenced := view.ReplacementFenced(record.ActionID)
			if err := view.Error(); err != nil {
				return nil, err
			}
			switched := found && e.Evidence.Report.Record.Phase == queue.ReplicaMembershipSwitched
			if fenced || switched && node != record.OldNodeUID {
				continue
			}
			var retiringJoinedReplicaID uint64
			if switched && node == record.OldNodeUID {
				genesis, ok := view.ReplacementGenesis(record)
				if !ok || genesis.Validate() != nil || !e.MatchesIntent(record, genesis) {
					return nil, errors.Join(view.Error(), errors.New("缺少有效的旧副本退役 Genesis 身份证明"))
				}
				foundGenesisIdentity := false
				for _, member := range genesis.Replicas {
					if member.ReplicaID == record.OldReplicaID {
						if member.NodeUID != record.OldNodeUID {
							return nil, errors.New("旧 ReplicaID 与原 Genesis 节点身份冲突")
						}
						foundGenesisIdentity = true
						break
					}
				}
				if !foundGenesisIdentity {
					retiringJoinedReplicaID = record.OldReplicaID
				}
			}
			result = append(result, ReplacementWork{ActionID: record.ActionID, NodeUID: node, QueueUID: record.QueueUID, PartitionUID: record.PartitionUID, OwnerGroupUID: record.OwnerGroupUID, Joining: joining, Retiring: switched, RetiringJoinedReplicaID: retiringJoinedReplicaID})
		}
	}
	return result, nil
}
