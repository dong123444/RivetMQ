package meta

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type ClusterUID string
type NodeUID string
type MetaGroupUID string
type ActionID string
type NodeState string

const (
	NodeJoining  NodeState = "JOINING"
	NodeActive   NodeState = "ACTIVE"
	NodeCordoned NodeState = "CORDONED"
	NodeDraining NodeState = "DRAINING"
	NodeRemoved  NodeState = "REMOVED"
)

type EndpointSet struct {
	Client string
	Admin  string
	Raft   string
}

type CertificateBinding struct {
	SAN         string
	Fingerprint [32]byte
}

type NodeRecord struct {
	UID       NodeUID
	Revision  uint64
	Endpoints EndpointSet
	Binding   CertificateBinding
	State     NodeState
}

type StateMeta struct {
	FormatVersion         uint16
	ClusterUID            ClusterUID
	MetaGroupUID          MetaGroupUID
	BootstrapDigest       [32]byte
	InitialCatalogPresent bool
	GenesisPosition       queue.Position
	AppliedPosition       queue.Position
	AuditSequence         uint64
}

type ApplyContext struct {
	ClusterUID   ClusterUID
	MetaGroupUID MetaGroupUID
	Position     queue.Position
}

func validateMetaText(value string, minBytes, maxBytes int) error {
	if !utf8.ValidString(value) {
		return errors.New("文本必须是合法 UTF-8")
	}
	if len(value) < minBytes || len(value) > maxBytes {
		return errors.New("文本字节长度超出允许范围")
	}
	if strings.TrimSpace(value) != value {
		return errors.New("文本不能以空白字符开头或结尾")
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return errors.New("文本不能包含控制字符")
		}
	}
	return nil
}

func validateEndpoint(value string, required bool) error {
	if value == "" && !required {
		return nil
	}
	if err := validateMetaText(value, 1, 512); err != nil {
		return err
	}
	for _, r := range value {
		if unicode.IsSpace(r) {
			return errors.New("端点不能包含空白字符")
		}
	}
	if strings.ContainsAny(value, "/\\") {
		return errors.New("端点不能包含路径")
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return errors.New("端点必须为有效的 host:port 格式")
	}
	if host == "" {
		return errors.New("端点主机不能为空")
	}
	if port == "" {
		return errors.New("端口不能为空")
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return errors.New("端口必须为十进制数字")
		}
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 || portNumber > 65535 {
		return errors.New("端口必须在 1 到 65535 之间")
	}
	return nil
}

// Validate 校验节点声明的客户端、管理和 Raft 端点格式。
func (e EndpointSet) Validate() error {
	if err := validateEndpoint(e.Client, false); err != nil {
		return errors.New("Client 端点无效: " + err.Error())
	}
	if err := validateEndpoint(e.Admin, false); err != nil {
		return errors.New("Admin 端点无效: " + err.Error())
	}
	if err := validateEndpoint(e.Raft, true); err != nil {
		return errors.New("Raft 端点无效: " + err.Error())
	}
	return nil
}

// Validate 校验证书 SAN 声明与 SHA-256 指纹。
func (b CertificateBinding) Validate() error {
	if err := validateMetaText(b.SAN, 1, 256); err != nil {
		return errors.New("证书 SAN 无效: " + err.Error())
	}
	if b.Fingerprint == ([32]byte{}) {
		return errors.New("证书指纹不能全零")
	}
	return nil
}

// Validate 校验节点身份、revision、端点、绑定和声明状态。
func (n NodeRecord) Validate() error {
	if err := validateMetaText(string(n.UID), 1, 128); err != nil {
		return errors.New("节点 UID 无效: " + err.Error())
	}
	if n.Revision == 0 {
		return errors.New("节点 revision 必须大于零")
	}
	if err := n.Endpoints.Validate(); err != nil {
		return err
	}
	if err := n.Binding.Validate(); err != nil {
		return err
	}
	switch n.State {
	case NodeJoining, NodeActive, NodeCordoned, NodeDraining, NodeRemoved:
		return nil
	default:
		return errors.New("未知节点状态")
	}
}

// Clone 返回节点记录的值复制。
func (n NodeRecord) Clone() NodeRecord { return n }

// Validate 校验未初始化零值或完整初始化后的元状态。
func (m StateMeta) Validate() error {
	if m == (StateMeta{}) {
		return nil
	}
	if m.FormatVersion != 1 {
		return errors.New("Meta 格式版本必须为 1")
	}
	if err := validateMetaText(string(m.ClusterUID), 1, 128); err != nil {
		return errors.New("Cluster UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(m.MetaGroupUID), 1, 128); err != nil {
		return errors.New("MetaGroup UID 无效: " + err.Error())
	}
	if m.GenesisPosition.Index == 0 || m.GenesisPosition.Ordinal != 0 {
		return errors.New("Genesis 位置索引必须大于零且 ordinal 必须为零")
	}
	if m.AppliedPosition.Ordinal != 0 || m.AppliedPosition.Compare(m.GenesisPosition) < 0 {
		return errors.New("Applied 位置必须不早于 Genesis 且 ordinal 必须为零")
	}
	return nil
}

// Validate 校验应用范围和单条 Meta 命令的位置。
func (c ApplyContext) Validate() error {
	if err := validateMetaText(string(c.ClusterUID), 1, 128); err != nil {
		return errors.New("Cluster UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(c.MetaGroupUID), 1, 128); err != nil {
		return errors.New("MetaGroup UID 无效: " + err.Error())
	}
	if c.Position.Index == 0 || c.Position.Ordinal != 0 {
		return errors.New("应用位置索引必须大于零且 ordinal 必须为零")
	}
	return nil
}
