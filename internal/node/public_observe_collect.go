package node

import (
	"context"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
)

const (
	publicTaskQueriesPerTick = 4
	publicTaskCountsTTL      = 15 * time.Second
	publicTaskReadTimeout    = 2 * time.Second
)

type observedTaskCounts struct {
	counts     dataquery.PartitionCounts
	observedAt time.Time
}

// sampleTaskCounts在唯一后台采集worker中串行执行固定的、最终一致的六态查询。
// 每个ReadData持有节点读取预算直到owner真实返回；调用方取消不会提前归还预算。
func (o *publicObserver) sampleTaskCounts(r *Runtime, parent context.Context, groups []*managedGroup) map[observationScope]observedTaskCounts {
	if o == nil || r == nil || parent == nil || len(groups) == 0 {
		return nil
	}
	counts := make(map[observationScope]observedTaskCounts, len(groups))
	query := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual}
	for _, group := range groups {
		if group == nil || group.runner == nil || parent.Err() != nil {
			continue
		}
		release, err := r.reserveDataRead()
		if err != nil {
			// 节点读取预算满时本轮样本保持未知，避免与业务查询争用更多资源。
			break
		}
		ctx, cancel := context.WithTimeout(parent, publicTaskReadTimeout)
		observedAt := time.Now()
		proof, readErr := group.runner.ReadData(ctx, query)
		cancel()
		release()
		if readErr != nil || proof.Scope != group.plan.scope || proof.Consistency != dataquery.ConsistencyEventual || proof.Value.Outcome != dataquery.OutcomeOK {
			continue
		}
		counts[observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}] = observedTaskCounts{
			counts: proof.Value.PartitionCounts, observedAt: observedAt,
		}
	}
	return counts
}
