package meta

import (
	"errors"
	"fmt"
	"net"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// NodeRole 是控制目录中的持久节点角色声明。
type NodeRole uint8

const (
	NodeRoleController NodeRole = 1 << 0
	NodeRoleData       NodeRole = 1 << 1
)

const catalogKnownRoles = NodeRoleController | NodeRoleData

// InitialCatalogMember 是 Genesis 固化的一个初始节点身份。
type InitialCatalogMember struct {
	NodeUID     NodeUID
	ReplicaID   uint64
	Endpoint    string
	SAN         string
	Fingerprint [32]byte
	FaultDomain string
	Roles       NodeRole
}

// InitialCatalog 是 Genesis 时固定的预期初始成员集合。
type InitialCatalog struct {
	ClusterUID            ClusterUID
	MetaGroupUID          MetaGroupUID
	DevelopmentSingleNode bool
	DevelopmentSingleHost bool
	Members               []InitialCatalogMember
}

func (c InitialCatalog) Clone() InitialCatalog {
	clone := c
	clone.Members = append([]InitialCatalogMember(nil), c.Members...)
	return clone
}

func (c InitialCatalog) Validate() error {
	if err := validateMetaText(string(c.ClusterUID), 1, 128); err != nil {
		return fmt.Errorf("InitialCatalog ClusterUID 无效: %w", err)
	}
	if err := validateMetaText(string(c.MetaGroupUID), 1, 128); err != nil {
		return fmt.Errorf("InitialCatalog MetaGroupUID 无效: %w", err)
	}
	if len(c.Members) != 1 && len(c.Members) != 3 {
		return errors.New("InitialCatalog 必须包含 1 或 3 个成员")
	}
	if (len(c.Members) == 1) != c.DevelopmentSingleNode {
		return errors.New("InitialCatalog 成员数与 DevelopmentSingleNode 不匹配")
	}
	seenUID, seenEndpoint := map[NodeUID]bool{}, map[string]bool{}
	var previous uint64
	for i, member := range c.Members {
		if err := validateMetaText(string(member.NodeUID), 1, 128); err != nil {
			return fmt.Errorf("InitialCatalog NodeUID 无效: %w", err)
		}
		if member.ReplicaID == 0 || i > 0 && member.ReplicaID <= previous {
			return errors.New("InitialCatalog ReplicaID 必须按严格升序且非零")
		}
		previous = member.ReplicaID
		if err := validateEndpoint(member.Endpoint, true); err != nil {
			return fmt.Errorf("InitialCatalog Raft endpoint 无效: %w", err)
		}
		host, _, _ := net.SplitHostPort(member.Endpoint)
		if member.SAN != host {
			return errors.New("InitialCatalog SAN 必须与 Raft endpoint 主机一致")
		}
		if err := (CertificateBinding{SAN: member.SAN, Fingerprint: member.Fingerprint}).Validate(); err != nil {
			return err
		}
		if err := validateMetaText(member.FaultDomain, 1, 128); err != nil {
			return fmt.Errorf("InitialCatalog FaultDomain 无效: %w", err)
		}
		if member.Roles != catalogKnownRoles {
			return errors.New("InitialCatalog 首轮角色必须精确为 Controller|Data")
		}
		if seenUID[member.NodeUID] || seenEndpoint[member.Endpoint] {
			return errors.New("InitialCatalog NodeUID 和 Raft endpoint 必须唯一")
		}
		seenUID[member.NodeUID], seenEndpoint[member.Endpoint] = true, true
	}
	return nil
}

func (c InitialCatalog) Digest() ([32]byte, error) {
	if err := c.Validate(); err != nil {
		return [32]byte{}, err
	}
	e := newFingerprintEncoder()
	e.text("rivetmq/initial-catalog/v1")
	e.text(string(c.ClusterUID))
	e.text(string(c.MetaGroupUID))
	e.boolean(c.DevelopmentSingleNode)
	e.boolean(c.DevelopmentSingleHost)
	e.u64(uint64(len(c.Members)))
	for _, member := range c.Members {
		e.text(string(member.NodeUID))
		e.u64(member.ReplicaID)
		e.text(member.Endpoint)
		e.text(member.SAN)
		e.bytes(member.Fingerprint[:])
		e.text(member.FaultDomain)
		e.u8(uint8(member.Roles))
	}
	var digest [32]byte
	copy(digest[:], e.hash.Sum(nil))
	return digest, nil
}

// NodeAttributes 保存与 NodeRecord 分离的目录属性。
type NodeAttributes struct {
	NodeUID      NodeUID
	NodeRevision uint64
	Roles        NodeRole
	FaultDomain  string
}

// NodeAttributesSource 标记节点目录属性的权威来源。
type NodeAttributesSource string

const (
	NodeAttributesInitialCatalog NodeAttributesSource = "INITIAL_CATALOG"
	NodeAttributesControlCatalog NodeAttributesSource = "CONTROL_CATALOG"
)

// NodeDirectoryAttributes 将节点属性与其权威来源组合返回。
type NodeDirectoryAttributes struct {
	Attributes NodeAttributes
	Source     NodeAttributesSource
}

func (a NodeDirectoryAttributes) Validate() error {
	if err := a.Attributes.Validate(); err != nil {
		return err
	}
	switch a.Source {
	case NodeAttributesInitialCatalog:
		if a.Attributes.FaultDomain == "" {
			return errors.New("INITIAL_CATALOG FaultDomain 不能为空")
		}
	case NodeAttributesControlCatalog:
	default:
		return errors.New("节点属性来源无效")
	}
	return nil
}

func (a NodeAttributes) Validate() error {
	if err := validateMetaText(string(a.NodeUID), 1, 128); err != nil {
		return errors.New("Node UID 无效: " + err.Error())
	}
	if a.NodeRevision == 0 {
		return errors.New("NodeRevision 必须大于零")
	}
	if a.Roles == 0 || a.Roles & ^catalogKnownRoles != 0 {
		return errors.New("Roles 必须包含已知目录角色且不能为零")
	}
	if a.FaultDomain != "" {
		if !utf8.ValidString(a.FaultDomain) || len(a.FaultDomain) > 128 {
			return errors.New("FaultDomain 必须为空或最多 128 字节的 UTF-8 文本")
		}
		if err := validateMetaText(a.FaultDomain, 1, 128); err != nil {
			return errors.New("FaultDomain 无效: " + err.Error())
		}
	}
	return nil
}

func (in EnableControlCatalogInput) Validate() error {
	if len(in.Attributes) == 0 || len(in.Attributes) > 1024 {
		return errors.New("目录属性数量必须为 1 到 1024")
	}
	var previous NodeUID
	for i, attr := range in.Attributes {
		if err := attr.Validate(); err != nil {
			return errors.New("目录属性无效: " + err.Error())
		}
		if i > 0 && attr.NodeUID <= previous {
			return errors.New("目录属性必须按 NodeUID 严格升序且唯一")
		}
		previous = attr.NodeUID
	}
	return nil
}

func (in EnableControlCatalogInput) Clone() EnableControlCatalogInput {
	clone := in
	if in.Attributes != nil {
		clone.Attributes = append([]NodeAttributes(nil), in.Attributes...)
	}
	return clone
}

// CatalogFeature 标记一次目录启用及其提交身份。
type CatalogFeature struct {
	Revision       uint64
	EnableActionID ActionID
	CommitPosition queue.Position
	AttributesHash [32]byte
}

// CatalogAuditSummary 只保存目录摘要，不复制节点端点或证书信息。
type CatalogAuditSummary struct {
	Revision       uint64
	NodeCount      uint32
	AttributesHash [32]byte
}

type CatalogNode struct {
	Node       NodeRecord
	Attributes NodeAttributes
}

type CatalogSnapshot struct {
	Feature CatalogFeature
	State   CatalogState
	Nodes   []CatalogNode
}

// CatalogBootstrapSnapshot 保留目录启用时的不可变初始属性快照。
type CatalogBootstrapSnapshot struct {
	Attributes []NodeAttributes
}

func (s CatalogBootstrapSnapshot) Clone() CatalogBootstrapSnapshot {
	clone := s
	if s.Attributes != nil {
		clone.Attributes = append([]NodeAttributes(nil), s.Attributes...)
	}
	return clone
}

func (s CatalogBootstrapSnapshot) Validate() error {
	if len(s.Attributes) == 0 || len(s.Attributes) > 1024 {
		return errors.New("Catalog bootstrap 属性数量必须为 1 到 1024")
	}
	var previous NodeUID
	for i, attr := range s.Attributes {
		if err := attr.Validate(); err != nil {
			return err
		}
		if i > 0 && attr.NodeUID <= previous {
			return errors.New("Catalog bootstrap 属性必须按 NodeUID 严格升序且唯一")
		}
		previous = attr.NodeUID
	}
	return nil
}

// CatalogState 描述当前目录版本及其完整内容摘要。
type CatalogState struct {
	Revision       uint64
	NodeCount      uint32
	ContentDigest  [32]byte
	LastActionID   ActionID
	CommitPosition queue.Position
}

func (s CatalogState) Validate() error {
	if s.Revision == 0 || s.NodeCount == 0 || s.NodeCount > 1024 || s.ContentDigest == ([32]byte{}) {
		return errors.New("CatalogState revision、节点数或内容摘要无效")
	}
	if s.LastActionID == "" {
		if s.Revision != 1 {
			return errors.New("只有 revision 1 CatalogState 可省略 LastActionID")
		}
	} else if err := validateMetaText(string(s.LastActionID), 1, 128); err != nil {
		return errors.New("CatalogState LastActionID 无效")
	}
	if s.CommitPosition.Index == 0 || s.CommitPosition.Ordinal != 0 {
		return errors.New("CatalogState CommitPosition 无效")
	}
	return nil
}

// CatalogCurrentDigest 计算按 NodeUID 升序排列的当前目录完整内容摘要。
func CatalogCurrentDigest(nodes []CatalogNode) ([32]byte, error) {
	if len(nodes) == 0 || len(nodes) > 1024 {
		return [32]byte{}, errors.New("当前目录节点数量必须为 1 到 1024")
	}
	e := newFingerprintEncoder()
	e.text("rivetmq/catalog-current/v1")
	e.u64(uint64(len(nodes)))
	var previous NodeUID
	for i, entry := range nodes {
		if err := entry.Node.Validate(); err != nil {
			return [32]byte{}, err
		}
		if err := entry.Attributes.Validate(); err != nil {
			return [32]byte{}, err
		}
		if entry.Attributes.NodeUID != entry.Node.UID || entry.Attributes.NodeRevision != entry.Node.Revision {
			return [32]byte{}, errors.New("当前目录 NodeRecord 与 NodeAttributes 身份或 revision 不匹配")
		}
		if i > 0 && entry.Node.UID <= previous {
			return [32]byte{}, errors.New("当前目录必须按 NodeUID 严格升序且唯一")
		}
		previous = entry.Node.UID
		e.text(string(entry.Node.UID))
		e.u64(entry.Node.Revision)
		e.endpoints(entry.Node.Endpoints)
		e.binding(entry.Node.Binding)
		e.text(string(entry.Node.State))
		e.u8(uint8(entry.Attributes.Roles))
		e.text(entry.Attributes.FaultDomain)
	}
	var digest [32]byte
	copy(digest[:], e.hash.Sum(nil))
	return digest, nil
}

func (s CatalogSnapshot) Clone() CatalogSnapshot {
	clone := s
	if s.Nodes != nil {
		clone.Nodes = append([]CatalogNode(nil), s.Nodes...)
		for i := range clone.Nodes {
			clone.Nodes[i].Node = s.Nodes[i].Node.Clone()
		}
	}
	return clone
}

// CatalogView 是启用目录所需的最小只读状态视图。
type CatalogView interface {
	ReadView
	CatalogFeature() (CatalogFeature, bool)
	CatalogBootstrap() (CatalogBootstrapSnapshot, bool)
	CatalogState() (CatalogState, bool)
	CatalogAttributes(NodeUID) (NodeAttributes, bool)
	CatalogNodes() ([]NodeRecord, error)
	CatalogCurrentNodes() ([]CatalogNode, error)
	MetaVoterNodes() ([]NodeUID, error)
}

// InitialCatalogView 暴露 Genesis 原始目录，用于将 revision 1 状态绑定到创建事实。
type InitialCatalogView interface {
	InitialCatalog() (InitialCatalog, bool)
}
