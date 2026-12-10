package metastore

import "github.com/dong123444/RivetMQ/internal/meta"

const (
	QueryServiceDirectory     QueryKind = "SERVICE_DIRECTORY"
	QueryServiceQueueTopology QueryKind = "SERVICE_QUEUE_TOPOLOGY"
	QueryServiceQueueName     QueryKind = "SERVICE_QUEUE_NAME"
)

func IsServiceDiscoveryQuery(kind QueryKind) bool {
	return kind == QueryServiceDirectory || kind == QueryServiceQueueTopology || kind == QueryServiceQueueName
}

// 发现来源和返回对象共享原生事务；管理发现不授予DATA职责，也不限制结果为本机承载队列。
func validateServiceDiscoverySource(view *boltReadView, claim meta.ServiceClaim) error {
	node, found := view.Node(claim.Instance.NodeUID)
	if view.Error() != nil {
		return view.Error()
	}
	if !found || node.State != meta.NodeActive {
		return ErrManagementReadStale
	}
	attributes, found := view.CatalogAttributes(node.UID)
	if view.Error() != nil {
		return view.Error()
	}
	if !found || attributes.NodeRevision != node.Revision || attributes.Roles&meta.NodeRoleData == 0 {
		return ErrManagementReadStale
	}
	return nil
}
