package node

import (
	"context"
	"time"

	"github.com/dong123444/RivetMQ/internal/storage"
)

const (
	publicPhysicalUsagePerTick = 4
	publicPhysicalUsageTTL     = 15 * time.Second
	publicPhysicalUsageTimeout = 250 * time.Millisecond
)

type observedPhysicalUsage struct {
	usage      storage.PhysicalUsage
	observedAt time.Time
}

func publicObservationFresh(now, observedAt time.Time, ttl time.Duration) bool {
	return !observedAt.IsZero() && !now.Before(observedAt) && now.Sub(observedAt) < ttl
}

// samplePartitionPhysicalUsage只在唯一后台观测worker中串行采样有限分区。
func (o *publicObserver) samplePartitionPhysicalUsage(parent context.Context, groups []*managedGroup) map[observationScope]observedPhysicalUsage {
	if o == nil || parent == nil || len(groups) == 0 {
		return nil
	}
	samples := make(map[observationScope]observedPhysicalUsage, len(groups))
	limits := storage.PhysicalUsageLimits{MaxEntries: 65536, MaxDepth: 3, MaxPathBytes: 4096, Timeout: publicPhysicalUsageTimeout}
	for _, group := range groups {
		if group == nil || group.runner == nil || parent.Err() != nil {
			continue
		}
		startedAt := time.Now()
		ctx, cancel := context.WithTimeout(parent, publicPhysicalUsageTimeout)
		usage, err := group.runner.ObservePhysicalUsage(ctx, limits)
		cancel()
		if !usage.StartedAt.IsZero() {
			startedAt = usage.StartedAt
		}
		if err != nil {
			usage = storage.PhysicalUsage{StartedAt: startedAt, FinishedAt: time.Now()}
		}
		scope := observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}
		samples[scope] = observedPhysicalUsage{usage: usage, observedAt: startedAt}
	}
	return samples
}
