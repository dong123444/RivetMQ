package meta

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"

	"github.com/dong123444/RivetMQ/internal/queue"
)

const adminFingerprintDomain = "rivetmq.meta.admin.v1"
const creationFingerprintDomain = "rivetmq.meta.creation.v2"
const replicaReplacementFingerprintDomain = "rivetmq.meta.replica-replacement.v1"
const catalogAttributesFingerprintDomain = "rivetmq/catalog-attributes/v1"
const catalogActionFingerprintDomain = "rivetmq.meta.control-catalog.v1"
const enrollmentFingerprintDomain = "rivetmq.meta.enrollment.v1"

type fingerprintEncoder struct {
	hash hash.Hash
}

func newFingerprintEncoder() *fingerprintEncoder { return &fingerprintEncoder{hash: sha256.New()} }

func (e *fingerprintEncoder) bytes(value []byte) {
	_, _ = e.hash.Write(value)
}

func (e *fingerprintEncoder) u8(value uint8) { e.bytes([]byte{value}) }

func (e *fingerprintEncoder) u32(value uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], value)
	e.bytes(b[:])
}

func (e *fingerprintEncoder) u64(value uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], value)
	e.bytes(b[:])
}

func (e *fingerprintEncoder) i64(value int64) { e.u64(uint64(value)) }

func (e *fingerprintEncoder) text(value string) {
	e.u64(uint64(len(value)))
	e.bytes([]byte(value))
}

func (e *fingerprintEncoder) boolean(value bool) {
	if value {
		e.u8(1)
	} else {
		e.u8(0)
	}
}

func (e *fingerprintEncoder) policy(policy queue.TaskPolicySnapshot) {
	e.u64(policy.PolicyVersion)
	e.u32(policy.MaxDeliveryAttempts)
	e.i64(int64(policy.LeaseDuration))
	e.text(policy.RetryAlgorithm)
	e.i64(int64(policy.RetryBaseDelay))
	e.u32(policy.RetryMultiplier)
	e.i64(int64(policy.RetryMaxDelay))
	e.i64(int64(policy.TerminalResultRetention))
	e.i64(int64(policy.RedriveCooldown))
	e.u32(policy.MaxMessageBytes)
}

func (e *fingerprintEncoder) binding(binding CertificateBinding) {
	e.text(binding.SAN)
	e.bytes(binding.Fingerprint[:])
}

func (e *fingerprintEncoder) endpoints(endpoints EndpointSet) {
	e.text(endpoints.Client)
	e.text(endpoints.Admin)
	e.text(endpoints.Raft)
}

func (e *fingerprintEncoder) node(node NodeRecord) {
	e.text(string(node.UID))
	e.u64(node.Revision)
	e.endpoints(node.Endpoints)
	e.binding(node.Binding)
	e.text(string(node.State))
}

func (e *fingerprintEncoder) queueDefinition(definition QueueDefinition) {
	e.text(string(definition.UID))
	e.text(definition.Name)
	e.u64(definition.Revision)
	e.policy(definition.Policy)
	e.u8(definition.RF)
	e.boolean(definition.DevelopmentSingleNode)
	e.u64(definition.LifecycleEpoch)
	e.text(string(definition.Mode))
	e.u64(uint64(len(definition.Partitions)))
	for _, partitionUID := range definition.Partitions {
		e.text(string(partitionUID))
	}
}

func (e *fingerprintEncoder) partitionDefinition(partition PartitionDefinition) {
	e.text(string(partition.UID))
	e.text(string(partition.QueueUID))
	e.text(string(partition.OwnerGroupUID))
	e.u64(partition.PlacementEpoch)
	e.text(string(partition.State))
	e.u64(uint64(len(partition.Replicas)))
	for _, replica := range partition.Replicas {
		e.text(string(replica.NodeUID))
		e.u64(replica.ReplicaID)
	}
}

// AdminFingerprint 对已校验的管理命令计算稳定语义摘要。
func AdminFingerprint(cmd Command) ([32]byte, error) {
	if err := cmd.Validate(); err != nil {
		return [32]byte{}, err
	}
	if cmd.Kind == CmdRecordServiceTarget {
		return serviceTargetRecordFingerprint(cmd)
	}
	if cmd.Kind == CmdGrantServiceData {
		message, err := ServiceDataGrantSigningBytes(*cmd.Admin, *cmd.GrantServiceData)
		if err != nil {
			return [32]byte{}, err
		}
		h := sha256.New()
		writeClaimText(h, "rivetmq.meta.grant-action.v1")
		writeClaimBytes(h, message)
		writeClaimBytes(h, cmd.GrantServiceData.Signature)
		var fp [32]byte
		copy(fp[:], h.Sum(nil))
		return fp, nil
	}
	if isSecurityCommand(cmd.Kind) || isServiceCommand(cmd.Kind) || isPolicyWorkflowCommand(cmd.Kind) {
		return SecurityFingerprint(cmd)
	}
	if cmd.Kind == CmdGenesis || cmd.Admin == nil {
		return [32]byte{}, errors.New("Genesis 没有管理员语义摘要")
	}
	if cmd.Kind == CmdBeginReplicaReplacement {
		in := cmd.BeginReplicaReplacement
		e := newFingerprintEncoder()
		e.text(replicaReplacementFingerprintDomain)
		e.text(string(cmd.Kind))
		e.text(string(cmd.ClusterUID))
		e.text(string(cmd.MetaGroupUID))
		e.text(string(cmd.Admin.ActionID))
		e.text(cmd.Admin.Principal)
		e.text(cmd.Admin.Reason)
		e.text(string(in.QueueUID))
		e.text(string(in.PartitionUID))
		e.text(string(in.OwnerGroupUID))
		e.u64(in.ExpectedQueueRevision)
		e.u64(in.ExpectedLifecycleEpoch)
		e.u64(in.ExpectedPlacementEpoch)
		e.text(string(in.OldNodeUID))
		e.u64(in.OldReplicaID)
		e.text(string(in.TargetNodeUID))
		e.u64(in.ExpectedTargetNodeRevision)
		e.u64(in.TargetReplicaID)
		e.bytes(in.AttemptID[:])
		var result [32]byte
		copy(result[:], e.hash.Sum(nil))
		return result, nil
	}
	if cmd.Kind == CmdEnableControlCatalog {
		in := cmd.EnableControlCatalog
		e := newFingerprintEncoder()
		e.text(catalogActionFingerprintDomain)
		e.text(string(cmd.Kind))
		e.text(string(cmd.ClusterUID))
		e.text(string(cmd.MetaGroupUID))
		e.text(string(cmd.Admin.ActionID))
		e.text(cmd.Admin.Principal)
		e.text(cmd.Admin.Reason)
		e.u64(in.ExpectedFeatureRevision)
		e.u64(uint64(len(in.Attributes)))
		for _, attr := range in.Attributes {
			e.text(string(attr.NodeUID))
			e.u64(attr.NodeRevision)
			e.u8(uint8(attr.Roles))
			e.text(attr.FaultDomain)
		}
		var result [32]byte
		copy(result[:], e.hash.Sum(nil))
		return result, nil
	}
	if cmd.Kind == CmdEnrollDataNode {
		in := cmd.EnrollDataNode
		e := newFingerprintEncoder()
		e.text(enrollmentFingerprintDomain)
		e.text(string(cmd.Kind))
		e.text(string(cmd.ClusterUID))
		e.text(string(cmd.MetaGroupUID))
		e.text(string(cmd.Admin.ActionID))
		e.text(cmd.Admin.Principal)
		e.text(cmd.Admin.Reason)
		e.text(string(in.NodeUID))
		e.endpoints(in.Endpoints)
		e.binding(in.Binding)
		e.text(in.FaultDomain)
		var result [32]byte
		copy(result[:], e.hash.Sum(nil))
		return result, nil
	}
	if isCreationCommand(cmd.Kind) {
		var payload any
		switch cmd.Kind {
		case CmdActivateNode:
			payload = cmd.ActivateNode
		case CmdBeginQueueCreation:
			payload = cmd.BeginQueueCreation
		case CmdRecordReplicaReady:
			payload = cmd.RecordReplicaReady
		case CmdActivateQueueCreation:
			payload = cmd.ActivateQueueCreation
		}
		data, err := json.Marshal(struct {
			Domain       string
			Kind         CommandKind
			ClusterUID   ClusterUID
			MetaGroupUID MetaGroupUID
			ActionID     ActionID
			Principal    string
			Reason       string
			Payload      any
		}{creationFingerprintDomain, cmd.Kind, cmd.ClusterUID, cmd.MetaGroupUID, cmd.Admin.ActionID, cmd.Admin.Principal, cmd.Admin.Reason, payload})
		if err != nil {
			return [32]byte{}, err
		}
		return sha256.Sum256(data), nil
	}
	e := newFingerprintEncoder()
	e.text(adminFingerprintDomain)
	e.text(string(cmd.Kind))
	e.text(string(cmd.ClusterUID))
	e.text(string(cmd.MetaGroupUID))
	e.text(string(cmd.Admin.ActionID))
	e.text(cmd.Admin.Principal)
	e.text(cmd.Admin.Reason)
	switch cmd.Kind {
	case CmdRegisterNode:
		e.node(cmd.RegisterNode.Node)
	case CmdUpdateNodeEndpoints:
		e.text(string(cmd.UpdateNodeEndpoints.NodeUID))
		e.u64(cmd.UpdateNodeEndpoints.ExpectedRevision)
		e.endpoints(cmd.UpdateNodeEndpoints.Endpoints)
		e.binding(cmd.UpdateNodeEndpoints.Binding)
	case CmdCreateQueue:
		e.queueDefinition(cmd.CreateQueue.Definition)
		e.u64(uint64(len(cmd.CreateQueue.Partitions)))
		for _, partition := range cmd.CreateQueue.Partitions {
			e.partitionDefinition(partition)
		}
	case CmdUpdateQueuePolicy:
		e.text(string(cmd.UpdateQueuePolicy.QueueUID))
		e.u64(cmd.UpdateQueuePolicy.ExpectedRevision)
		e.policy(cmd.UpdateQueuePolicy.Policy)
	default:
		return [32]byte{}, errors.New("未知管理命令种类")
	}
	var result [32]byte
	copy(result[:], e.hash.Sum(nil))
	return result, nil
}

// CatalogAttributesDigest 为按 NodeUID 排序的目录属性计算带域隔离的稳定摘要。
func CatalogAttributesDigest(attributes []NodeAttributes) ([32]byte, error) {
	if len(attributes) == 0 || len(attributes) > 1024 {
		return [32]byte{}, errors.New("目录属性数量必须为 1 到 1024")
	}
	e := newFingerprintEncoder()
	e.text(catalogAttributesFingerprintDomain)
	e.u64(uint64(len(attributes)))
	var previous NodeUID
	for i, attr := range attributes {
		if err := attr.Validate(); err != nil {
			return [32]byte{}, err
		}
		if i > 0 && attr.NodeUID <= previous {
			return [32]byte{}, errors.New("目录属性必须按 NodeUID 严格升序且唯一")
		}
		previous = attr.NodeUID
		e.text(string(attr.NodeUID))
		e.u64(attr.NodeRevision)
		e.u8(uint8(attr.Roles))
		e.text(attr.FaultDomain)
	}
	var result [32]byte
	copy(result[:], e.hash.Sum(nil))
	return result, nil
}

func isCreationCommand(kind CommandKind) bool {
	switch kind {
	case CmdActivateNode, CmdBeginQueueCreation, CmdRecordReplicaReady, CmdActivateQueueCreation:
		return true
	default:
		return false
	}
}
