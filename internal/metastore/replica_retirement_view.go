package metastore

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

const QueryOwnReplicaRetirement QueryKind = "OWN_REPLICA_RETIREMENT"

type ReplicaRetirementView struct {
	Cutover ReplicaCutoverView
	Genesis meta.DataGenesisOrigin
}

func (v ReplicaRetirementView) Clone() ReplicaRetirementView {
	return ReplicaRetirementView{Cutover: v.Cutover.Clone(), Genesis: v.Genesis.Clone()}
}

func (v ReplicaRetirementView) Validate(action meta.ActionID, node meta.NodeUID, read uint64) error {
	i, e := v.Cutover.Intent, v.Cutover.Execution
	if i.ActionID != action || i.OldNodeUID != node || e.Validate() != nil || !e.MatchesIntent(i, v.Genesis) || e.Evidence.Report.Record.Phase != queue.ReplicaMembershipSwitched || e.Position.Index > read {
		return errors.New("退役投影不是本机旧副本的已提交切换")
	}
	return nil
}

func readOwnReplicaRetirement(v *boltReadView, node meta.NodeUID, action meta.ActionID) (*ReplicaRetirementView, error) {
	intent, found := v.ReplicaReplacement(action)
	if !found || intent.OldNodeUID != node {
		return nil, v.Error()
	}
	execution, found := v.ReplacementExecution(action)
	if !found || execution.Evidence.Report.Record.Phase != queue.ReplicaMembershipSwitched {
		return nil, v.Error()
	}
	genesis, found := v.ReplacementGenesis(intent)
	if !found {
		return nil, errors.Join(v.Error(), errors.New("缺少退役原 Genesis"))
	}
	out := ReplicaRetirementView{Cutover: ReplicaCutoverView{Intent: intent, Execution: execution}, Genesis: genesis}
	if err := out.Validate(action, node, v.meta.AppliedPosition.Index); err != nil {
		return nil, err
	}
	return &out, nil
}
