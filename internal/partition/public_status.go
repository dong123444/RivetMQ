package partition

// AdmissionRejectReason 是低基数的最近一次准入拒绝原因。
type AdmissionRejectReason uint8

const (
	AdmissionRejectNone AdmissionRejectReason = iota
	AdmissionRejectPendingEntries
	AdmissionRejectPendingBytes
	AdmissionRejectApplyLagSoft
	AdmissionRejectApplyLagHard
	AdmissionRejectNodePublishBytes
)

// ResourceStatus 是 owner 已发布资源快照的只读视图，不触发存储查询。
type ResourceStatus = Status
