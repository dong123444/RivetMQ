package meta

import (
	"errors"
	"slices"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// DataGenesisOrigin描述原组出生事实，不随后续副本放置变化，也不授予加入权限。
type DataGenesisOrigin struct {
	Scope          logcodec.Scope
	AttemptID      AttemptID
	PlacementEpoch uint64
	Position       queue.Position
	Digest         [32]byte
	Replicas       []ReplicaPlacement
}

func (o DataGenesisOrigin) Clone() DataGenesisOrigin {
	o.Replicas = slices.Clone(o.Replicas)
	return o
}

func (o DataGenesisOrigin) Validate() error {
	if o.AttemptID == (AttemptID{}) || o.PlacementEpoch == 0 || o.Position.Index == 0 || o.Position.Ordinal != 0 || (len(o.Replicas) != 1 && len(o.Replicas) != 3) {
		return errors.New("原Genesis头不完整")
	}
	peers := make([]uint64, len(o.Replicas))
	nodes := make(map[NodeUID]bool, len(o.Replicas))
	for i, r := range o.Replicas {
		if validateMetaText(string(r.NodeUID), 1, 128) != nil || nodes[r.NodeUID] || r.ReplicaID == 0 || i > 0 && o.Replicas[i-1].ReplicaID >= r.ReplicaID {
			return errors.New("原Genesis成员映射无效")
		}
		nodes[r.NodeUID] = true
		peers[i] = r.ReplicaID
	}
	digest, err := GenesisDigest(o.Scope, peers)
	if err != nil || digest != o.Digest {
		return errors.New("原Genesis语义摘要不一致")
	}
	return nil
}

// DataGenesisFromReadiness仅接受完整同源原始回执；当前placement不参与原始身份推导。
func DataGenesisFromReadiness(scope logcodec.Scope, attempt AttemptID, receipts []ReplicaReadiness) (DataGenesisOrigin, error) {
	if len(receipts) != 1 && len(receipts) != 3 {
		return DataGenesisOrigin{}, errors.New("原Genesis回执必须完整覆盖RF1或RF3")
	}
	first := receipts[0]
	origin := DataGenesisOrigin{Scope: scope, AttemptID: attempt, PlacementEpoch: first.PlacementEpoch, Position: first.GenesisPosition, Digest: first.GenesisDigest, Replicas: make([]ReplicaPlacement, len(receipts))}
	for i, r := range receipts {
		if r.Validate() != nil || r.Scope != scope || r.AttemptID != attempt || r.GenesisPosition != origin.Position || r.GenesisDigest != origin.Digest || r.PlacementEpoch != origin.PlacementEpoch {
			return DataGenesisOrigin{}, errors.New("原Genesis回执来源不一致")
		}
		origin.Replicas[i] = ReplicaPlacement{NodeUID: r.NodeUID, ReplicaID: r.ReplicaID}
	}
	slices.SortFunc(origin.Replicas, func(a, b ReplicaPlacement) int {
		if a.ReplicaID < b.ReplicaID {
			return -1
		}
		if a.ReplicaID > b.ReplicaID {
			return 1
		}
		return 0
	})
	if err := origin.Validate(); err != nil {
		return DataGenesisOrigin{}, err
	}
	for _, r := range receipts {
		if len(r.ConfState.Voters) != len(origin.Replicas) {
			return DataGenesisOrigin{}, errors.New("原Genesis回执成员不完整")
		}
		for i, replica := range origin.Replicas {
			if r.ConfState.Voters[i] != replica.ReplicaID {
				return DataGenesisOrigin{}, errors.New("原Genesis回执成员集合不一致")
			}
		}
	}
	return origin, nil
}
