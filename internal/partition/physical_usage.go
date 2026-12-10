package partition

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/storage"
)

// ObservePhysicalUsage只短暂读取活动store身份与路径；文件系统IO在bodyStoreMu锁外执行。
func (r *Runner) ObservePhysicalUsage(ctx context.Context, limits storage.PhysicalUsageLimits) (storage.PhysicalUsage, error) {
	if r == nil || r.directory == nil || ctx == nil {
		return storage.PhysicalUsage{}, storage.ErrPhysicalUsageArgument
	}
	r.bodyStoreMu.RLock()
	state, body := r.state, r.body
	active := storage.ActiveUsagePaths{}
	if state != nil {
		active.StatePath = state.PhysicalPath()
	}
	if body != nil {
		active.BodyDir = body.Directory()
	}
	r.bodyStoreMu.RUnlock()
	usage, err := r.directory.ObservePhysicalUsage(ctx, active, limits)
	if err != nil {
		return usage, err
	}
	r.bodyStoreMu.RLock()
	stateChanged, bodyChanged := r.state != state, r.body != body
	r.bodyStoreMu.RUnlock()
	if stateChanged {
		usage.ActiveState = storage.UsageValue{}
	}
	if bodyChanged {
		usage.LiveBody = storage.UsageValue{}
	}
	return usage, nil
}
