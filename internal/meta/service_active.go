package meta

// ServiceActiveBudgetView 是 apply 侧对活动闭包预算的只读检查接口。
// 实现者须按持久化视图和候选原子 mutation 计算最终活动闭包，不能按历史总量计数。
type ServiceActiveBudgetView interface {
	CheckActiveServiceBudget(MutationBatch) (bool, error)
}

// CheckActiveServiceBudget 在候选写集落盘前核对活动闭包预算；普通历史视图可不实现该接口。
func CheckActiveServiceBudget(view ReadView, batch MutationBatch) (bool, error) {
	bv, ok := view.(ServiceActiveBudgetView)
	if !ok {
		return true, nil
	}
	return bv.CheckActiveServiceBudget(batch)
}
