package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
)

const maxBootstrapJSON = 1 << 20
const maxPEMFileBytes = 256 << 10

// Options 是受信任的本机节点启动参数；密钥材料不从Options JSON内联读取。
type Options struct {
	ClusterUID            meta.ClusterUID   `json:"cluster_uid"`
	NodeUID               meta.NodeUID      `json:"node_uid"`
	MetaGroupUID          meta.MetaGroupUID `json:"meta_group_uid"`
	MetaPeers             []metastore.Peer  `json:"meta_peers"`
	Peers                 []raftplane.Peer  `json:"peers"`
	DataDir               string            `json:"data_dir"`
	ListenAddress         string            `json:"listen_address"`
	DevelopmentSingleNode bool              `json:"development_single_node"`
	DevelopmentSingleHost bool              `json:"development_single_host"`
	Limits                raftplane.Limits  `json:"limits"`
	Public                *PublicOptions    `json:"public,omitempty"`
	// 快照周期维护开关：间隔<=0或阈值==0时关闭本节点的周期性快照+压缩+代际退休。
	MetaCapacityMultiplier       int           `json:"meta_capacity_multiplier,omitempty"`
	SnapshotMaintenanceInterval  time.Duration `json:"snapshot_maintenance_interval"`
	SnapshotMaintenanceThreshold uint64        `json:"snapshot_maintenance_threshold"`
	// RaftElectionTick放宽Meta与数据分区的选举超时（tick数，100ms/tick）；0=沿用默认10。
	// 共享小机器上GC/CPU抖动容易超过1秒默认值，触发误判失联的选主风暴与发布长尾。
	RaftElectionTick int    `json:"raft_election_tick"`
	CA               []byte `json:"-"`
	Certificate      []byte `json:"-"`
	Key              []byte `json:"-"`
}

type bootstrapDescription struct {
	ClusterUID                   meta.ClusterUID      `json:"cluster_uid"`
	NodeUID                      meta.NodeUID         `json:"node_uid"`
	MetaGroupUID                 meta.MetaGroupUID    `json:"meta_group_uid"`
	MetaPeers                    []bootstrapMetaPeer  `json:"meta_peers"`
	Peers                        []bootstrapTrustPeer `json:"peers"`
	DataDir                      string               `json:"data_dir"`
	ListenAddress                string               `json:"listen_address"`
	DevelopmentSingleNode        bool                 `json:"development_single_node"`
	DevelopmentSingleHost        bool                 `json:"development_single_host"`
	Limits                       bootstrapLimits      `json:"limits"`
	Public                       *PublicOptions       `json:"public,omitempty"`
	MetaCapacityMultiplier       int                  `json:"meta_capacity_multiplier,omitempty"`
	SnapshotMaintenanceInterval  time.Duration        `json:"snapshot_maintenance_interval"`
	SnapshotMaintenanceThreshold uint64               `json:"snapshot_maintenance_threshold"`
	RaftElectionTick             int                  `json:"raft_election_tick"`
	CAFile                       string               `json:"ca_file"`
	CertificateFile              string               `json:"certificate_file"`
	KeyFile                      string               `json:"key_file"`
}

type bootstrapMetaPeer struct {
	NodeUID   meta.NodeUID `json:"node_uid"`
	ReplicaID uint64       `json:"replica_id"`
}

type bootstrapTrustPeer struct {
	NodeUID     string   `json:"node_uid"`
	Endpoint    string   `json:"endpoint"`
	SAN         string   `json:"san"`
	FaultDomain string   `json:"fault_domain"`
	Fingerprint []uint16 `json:"fingerprint"`
}

type bootstrapLimits struct {
	MaxConnections    int           `json:"max_connections"`
	MaxHandlers       int           `json:"max_handlers"`
	MaxRecordBytes    uint64        `json:"max_record_bytes"`
	MaxControlBytes   uint64        `json:"max_control_bytes"`
	MaxHeaderBytes    uint32        `json:"max_header_bytes"`
	MaxQueueMessages  int           `json:"max_queue_messages"`
	MaxQueueBytes     uint64        `json:"max_queue_bytes"`
	MaxNodeQueueBytes uint64        `json:"max_node_queue_bytes"`
	MaxSnapshotChunk  uint32        `json:"max_snapshot_chunk"`
	HandshakeTimeout  time.Duration `json:"handshake_timeout"`
	HeaderTimeout     time.Duration `json:"header_timeout"`
	RequestTimeout    time.Duration `json:"request_timeout"`
}

func (l bootstrapLimits) raftLimits() raftplane.Limits {
	return raftplane.Limits{MaxConnections: l.MaxConnections, MaxHandlers: l.MaxHandlers, MaxRecordBytes: l.MaxRecordBytes, MaxControlBytes: l.MaxControlBytes, MaxHeaderBytes: l.MaxHeaderBytes, MaxQueueMessages: l.MaxQueueMessages, MaxQueueBytes: l.MaxQueueBytes, MaxNodeQueueBytes: l.MaxNodeQueueBytes, MaxSnapshotChunk: l.MaxSnapshotChunk, HandshakeTimeout: l.HandshakeTimeout, HeaderTimeout: l.HeaderTimeout, RequestTimeout: l.RequestTimeout}
}

// DecodeBootstrap读取有界、无重复/未知字段的启动JSON，再只读装载PEM文件。
func DecodeBootstrap(r io.Reader, configDir string) (Options, error) {
	if r == nil {
		return Options{}, errors.New("bootstrap reader不能为空")
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBootstrapJSON+1))
	if err != nil {
		return Options{}, err
	}
	if len(data) == 0 || len(data) > maxBootstrapJSON {
		return Options{}, errors.New("bootstrap JSON为空或超过1MiB")
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return Options{}, err
	}
	if err := validateBootstrapKeys(data); err != nil {
		return Options{}, err
	}
	var description bootstrapDescription
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&description); err != nil {
		return Options{}, fmt.Errorf("bootstrap JSON无效: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Options{}, errors.New("bootstrap JSON包含尾随内容")
	}
	if !filepath.IsAbs(configDir) {
		return Options{}, errors.New("bootstrap配置目录必须是绝对路径")
	}
	readPEM := func(path string) ([]byte, error) {
		if path == "" || len(path) > 32768 || !utf8.ValidString(path) {
			return nil, errors.New("PEM文件路径无效")
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(configDir, path)
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, err
		}
		if !sameCleanPath(path, resolved) {
			return nil, errors.New("PEM路径不能经过符号链接或reparse point")
		}
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 1 || info.Size() > maxPEMFileBytes {
			return nil, errors.New("PEM必须是1..256KiB的普通文件")
		}
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		contents, err := io.ReadAll(io.LimitReader(file, maxPEMFileBytes+1))
		after, statErr := file.Stat()
		closeErr := file.Close()
		if err != nil || statErr != nil || !os.SameFile(info, after) || len(contents) == 0 || len(contents) > maxPEMFileBytes {
			return nil, errors.Join(errors.New("PEM文件超过上限、发生替换或读取失败"), err, statErr, closeErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("关闭PEM文件失败: %w", closeErr)
		}
		return contents, nil
	}
	ca, err := readPEM(description.CAFile)
	if err != nil {
		return Options{}, fmt.Errorf("读取CA文件失败: %w", err)
	}
	cert, err := readPEM(description.CertificateFile)
	if err != nil {
		return Options{}, fmt.Errorf("读取节点证书失败: %w", err)
	}
	key, err := readPEM(description.KeyFile)
	if err != nil {
		return Options{}, fmt.Errorf("读取节点私钥失败: %w", err)
	}
	metaPeers := make([]metastore.Peer, len(description.MetaPeers))
	for i, peer := range description.MetaPeers {
		metaPeers[i] = metastore.Peer{NodeUID: peer.NodeUID, ReplicaID: peer.ReplicaID}
	}
	peers := make([]raftplane.Peer, len(description.Peers))
	for i, peer := range description.Peers {
		if len(peer.Fingerprint) != 32 {
			return Options{}, fmt.Errorf("bootstrap peers[%d].fingerprint必须恰为32字节", i)
		}
		var fingerprint [32]byte
		for index, value := range peer.Fingerprint {
			if value > 255 {
				return Options{}, fmt.Errorf("bootstrap peers[%d].fingerprint[%d]超出byte范围", i, index)
			}
			fingerprint[index] = byte(value)
		}
		peers[i] = raftplane.Peer{NodeUID: peer.NodeUID, Endpoint: peer.Endpoint, SAN: peer.SAN, FaultDomain: peer.FaultDomain, Fingerprint: fingerprint}
	}
	options := Options{ClusterUID: description.ClusterUID, NodeUID: description.NodeUID, MetaGroupUID: description.MetaGroupUID, MetaPeers: metaPeers, Peers: peers, DataDir: description.DataDir, ListenAddress: description.ListenAddress, DevelopmentSingleNode: description.DevelopmentSingleNode, DevelopmentSingleHost: description.DevelopmentSingleHost, Limits: description.Limits.raftLimits(), Public: description.Public, MetaCapacityMultiplier: description.MetaCapacityMultiplier, SnapshotMaintenanceInterval: description.SnapshotMaintenanceInterval, SnapshotMaintenanceThreshold: description.SnapshotMaintenanceThreshold, RaftElectionTick: description.RaftElectionTick, CA: ca, Certificate: cert, Key: key}
	if err := options.Validate(); err != nil {
		return Options{}, err
	}
	return options, nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	var consume func(int) error
	consume = func(depth int) error {
		if depth > 64 {
			return errors.New("bootstrap JSON嵌套深度超过64")
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]struct{})
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return errors.New("JSON object key必须是字符串")
				}
				folded := strings.ToLower(key)
				if _, exists := seen[folded]; exists {
					return fmt.Errorf("bootstrap JSON存在重复字段 %q", key)
				}
				seen[folded] = struct{}{}
				if err := consume(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		case '[':
			for decoder.More() {
				if err := consume(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		default:
			return errors.New("JSON结构分隔符无效")
		}
	}
	if err := consume(0); err != nil {
		return fmt.Errorf("bootstrap JSON结构无效: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("bootstrap JSON包含多个顶层值")
	}
	return nil
}

func validateBootstrapKeys(data []byte) error {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(data, &root); err != nil {
		return err
	}
	check := func(object map[string]json.RawMessage, allowed map[string]struct{}, label string) error {
		for key := range object {
			if _, ok := allowed[key]; !ok {
				return fmt.Errorf("bootstrap %s字段必须使用精确snake_case名称: %s", label, key)
			}
		}
		return nil
	}
	if raw, ok := root["meta_capacity_multiplier"]; ok {
		var scale int
		if err := json.Unmarshal(raw, &scale); err != nil || scale < 1 || scale > 4 {
			return errors.New("meta_capacity_multiplier 必须是 1 至 4 的整数")
		}
	}
	if err := check(root, keySet("cluster_uid", "node_uid", "meta_group_uid", "meta_peers", "peers", "data_dir", "listen_address", "development_single_node", "development_single_host", "limits", "public", "snapshot_maintenance_interval", "snapshot_maintenance_threshold", "meta_capacity_multiplier", "raft_election_tick", "ca_file", "certificate_file", "key_file"), "root"); err != nil {
		return err
	}
	for _, field := range []string{"meta_peers", "peers"} {
		var rows []map[string]json.RawMessage
		if raw := root[field]; len(raw) != 0 {
			if err := json.Unmarshal(raw, &rows); err != nil {
				return fmt.Errorf("bootstrap %s必须是对象数组: %w", field, err)
			}
		}
		allowed := keySet("node_uid", "replica_id")
		if field == "peers" {
			allowed = keySet("node_uid", "endpoint", "san", "fault_domain", "fingerprint")
		}
		for _, row := range rows {
			if err := check(row, allowed, field); err != nil {
				return err
			}
		}
	}
	if raw := root["limits"]; len(raw) != 0 && string(raw) != "null" {
		var limits map[string]json.RawMessage
		if err := json.Unmarshal(raw, &limits); err != nil {
			return fmt.Errorf("bootstrap limits必须是对象: %w", err)
		}
		if err := check(limits, keySet("max_connections", "max_handlers", "max_record_bytes", "max_control_bytes", "max_header_bytes", "max_queue_messages", "max_queue_bytes", "max_node_queue_bytes", "max_snapshot_chunk", "handshake_timeout", "header_timeout", "request_timeout"), "limits"); err != nil {
			return err
		}
	}
	if raw := root["public"]; len(raw) != 0 && string(raw) != "null" {
		var public map[string]json.RawMessage
		if err := json.Unmarshal(raw, &public); err != nil {
			return fmt.Errorf("bootstrap public必须是对象: %w", err)
		}
		if err := check(public, keySet("client", "admin", "http", "observability"), "public"); err != nil {
			return err
		}
		for _, name := range []string{"client", "admin", "http"} {
			var listener map[string]json.RawMessage
			if rawListener := public[name]; len(rawListener) != 0 {
				if err := json.Unmarshal(rawListener, &listener); err != nil {
					return fmt.Errorf("bootstrap public.%s必须是对象: %w", name, err)
				}
			}
			if err := check(listener, keySet("listen_address", "advertise_endpoint", "limits"), "public."+name); err != nil {
				return err
			}
			if rawLimits := listener["limits"]; len(rawLimits) != 0 && string(rawLimits) != "null" {
				var limits map[string]json.RawMessage
				if err := json.Unmarshal(rawLimits, &limits); err != nil {
					return fmt.Errorf("bootstrap public.%s.limits必须是对象: %w", name, err)
				}
				if err := check(limits, keySet("max_connections", "max_handlers", "max_recv_msg_bytes", "max_send_msg_bytes", "max_metadata_bytes", "max_in_flight_bytes", "p1_reserve_handlers", "p1_reserve_bytes", "p2_reserve_handlers", "p2_reserve_bytes"), "public."+name+".limits"); err != nil {
					return err
				}
			}
		}
		if rawObservation := public["observability"]; len(rawObservation) != 0 && string(rawObservation) != "null" {
			var observation map[string]json.RawMessage
			if err := json.Unmarshal(rawObservation, &observation); err != nil {
				return fmt.Errorf("bootstrap public.observability必须是对象: %w", err)
			}
			if err := check(observation, keySet("environment", "otlp_http_endpoint", "queue_capacity", "series_limit", "sample_ratio"), "public.observability"); err != nil {
				return err
			}
		}
	}
	return nil
}

func keySet(keys ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		set[key] = struct{}{}
	}
	return set
}

func sameCleanPath(a, b string) bool {
	cleanA, cleanB := filepath.Clean(a), filepath.Clean(b)
	if filepath.Separator == '\\' {
		return strings.EqualFold(cleanA, cleanB)
	}
	return cleanA == cleanB
}

func validateDataRootPath(root string) error {
	if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root || strings.IndexByte(root, 0) >= 0 {
		return errors.New("数据根目录必须是本地规范绝对路径")
	}
	// 在创建节点文件前为最深的快照安装临时文件预留路径空间。
	id := strings.Repeat("0", 32)
	longest := filepath.Join(root, "data", "p-"+id, "derived", id, "install-"+id, "body", ".tmp-restore-"+id+".seg-"+id)
	if runtime.GOOS == "linux" {
		if len(longest) >= 4096 {
			return errors.New("数据根目录过长，快照安装临时路径将达到 Linux 的 4096 字节上限")
		}
		for _, component := range strings.Split(root, "/") {
			if len(component) > 255 {
				return errors.New("Linux 数据根目录组件不能超过 255 字节")
			}
		}
		return nil
	}
	if strings.HasPrefix(root, `\\`) || len(utf16.Encode([]rune(root))) > 120 {
		return errors.New("数据根目录必须是小于等于120 UTF-16单元的本地规范绝对路径")
	}
	if len(utf16.Encode([]rune(longest))) >= 260 {
		return errors.New("数据根目录过长，快照安装临时路径将达到260 UTF-16单元；请使用更短的本地根")
	}
	return nil
}

func (o Options) metaStoreLimits() metastore.Limits {
	l := metastore.DefaultLimits()
	scale := max(1, o.MetaCapacityMultiplier)
	l.MaxLogEntries *= scale
	l.MaxLogBytes *= int64(scale)
	l.MaxRecoveryBytes *= int64(scale)
	l.MaxWALSegments *= scale
	l.MaxRuns *= scale
	return l
}

func (o Options) Validate() error {
	if o.MetaCapacityMultiplier < 0 || o.MetaCapacityMultiplier > 4 {
		return errors.New("meta_capacity_multiplier 超出范围")
	}
	if !validUID(string(o.ClusterUID)) || !validUID(string(o.NodeUID)) || !validUID(string(o.MetaGroupUID)) {
		return errors.New("cluster/node/metagroup UID无效")
	}
	if err := validateDataRootPath(o.DataDir); err != nil {
		return err
	}
	if err := validateListenAddress(o.ListenAddress); err != nil {
		return err
	}
	if err := o.Public.Validate(); err != nil {
		return err
	}
	// RaftElectionTick为0时沿用runner默认；置位必须显著大于心跳并留出合理上界。
	if o.RaftElectionTick != 0 && (o.RaftElectionTick < 3 || o.RaftElectionTick > 200) {
		return errors.New("raft_election_tick必须为0或3至200之间的tick数")
	}
	if len(o.MetaPeers) != 1 && len(o.MetaPeers) != 3 {
		return errors.New("固定Meta初始成员必须为1或3个voters")
	}
	localMeta := localMetaReplica(o) != 0
	expectedPeers := len(o.MetaPeers)
	if !localMeta {
		expectedPeers++
	}
	if len(o.Peers) != expectedPeers {
		return errors.New("固定TLS节点必须精确包含Meta voters及非controller本机")
	}
	if len(o.MetaPeers) == 1 && !o.DevelopmentSingleNode || len(o.MetaPeers) == 3 && o.DevelopmentSingleNode {
		return errors.New("RF1必须显式开发单节点，RF3不能标记该选项")
	}
	metaPeers := o.MetaPeers
	peerByNode := make(map[meta.NodeUID]raftplane.Peer, len(o.Peers))
	endpointSet := make(map[string]struct{}, len(o.Peers))
	for _, peer := range o.Peers {
		if !validUID(peer.NodeUID) {
			return errors.New("静态TLS peer NodeUID无效")
		}
		if _, exists := peerByNode[meta.NodeUID(peer.NodeUID)]; exists {
			return errors.New("静态TLS peer NodeUID重复")
		}
		peerByNode[meta.NodeUID(peer.NodeUID)] = peer
		if _, exists := endpointSet[peer.Endpoint]; exists {
			return errors.New("静态TLS peer endpoint重复")
		}
		endpointSet[peer.Endpoint] = struct{}{}
	}
	metaNodeSet := make(map[meta.NodeUID]struct{}, len(metaPeers))
	for index, peer := range metaPeers {
		if peer.NodeUID == "" || peer.ReplicaID == 0 || index > 0 && metaPeers[index-1].ReplicaID >= peer.ReplicaID {
			return errors.New("Meta初始成员必须按ReplicaID严格递增且不为空")
		}
		if _, duplicate := metaNodeSet[peer.NodeUID]; duplicate {
			return errors.New("Meta初始成员NodeUID重复")
		}
		metaNodeSet[peer.NodeUID] = struct{}{}
		if _, exists := peerByNode[peer.NodeUID]; !exists {
			return errors.New("Meta初始成员缺少固定TLS peer绑定")
		}
	}
	for node := range peerByNode {
		if _, exists := metaNodeSet[node]; !exists {
			if localMeta || node != o.NodeUID {
				return errors.New("固定TLS peer集合只允许Meta初始成员及非controller本机")
			}
		}
	}
	if err := o.initialCatalog().Validate(); err != nil {
		return fmt.Errorf("初始目录无效: %w", err)
	}
	if localMeta {
		if err := o.MetaIdentity().Validate(); err != nil {
			return err
		}
	}
	_, ok := peerByNode[o.NodeUID]
	if !ok {
		return errors.New("本机必须存在固定peer地址")
	}
	identity := raftplane.Identity{ClusterUID: string(o.ClusterUID), NodeUID: string(o.NodeUID), CA: o.CA, Certificate: o.Certificate, Key: o.Key, Peers: append([]raftplane.Peer(nil), o.Peers...)}
	if err := identity.Validate(); err != nil {
		return err
	}
	return nil
}

// validateRuntimeInventory只读检查节点根目录的可信库存布局，不创建或删除任何路径。
func validateRuntimeInventory(root string) error {
	return validateRuntimeInventoryForRole(root, false)
}

func validateRuntimeInventoryForRole(root string, dataOnly bool) error {
	info, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("检查节点根目录库存失败: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("节点根目录必须是普通目录")
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil || !sameCleanPath(root, resolvedRoot) {
		return errors.Join(errors.New("节点根目录不能经过符号链接或reparse point"), err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == dataNodeStateName && dataOnly {
			path := filepath.Join(root, entry.Name())
			stat, err := os.Lstat(path)
			if err != nil {
				return err
			}
			resolved, err := filepath.EvalSymlinks(path)
			if err != nil || !sameCleanPath(path, resolved) || !stat.Mode().IsRegular() || stat.Size() == 0 || stat.Size() > 8<<20 {
				return errors.Join(errors.New("数据节点状态库必须是8MiB内的普通非空文件且不能经过reparse point"), err)
			}
			continue
		}
		if entry.Name() != "meta" && entry.Name() != "data" {
			return fmt.Errorf("节点根目录包含未知库存 %q", entry.Name())
		}
		path := filepath.Join(root, entry.Name())
		child, statErr := os.Lstat(path)
		if statErr != nil {
			return statErr
		}
		if !child.IsDir() || child.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("节点库存 %q 必须是普通目录", entry.Name())
		}
		resolvedChild, resolveErr := filepath.EvalSymlinks(path)
		if resolveErr != nil || !sameCleanPath(path, resolvedChild) {
			return errors.Join(fmt.Errorf("节点库存 %q 不能经过reparse point", entry.Name()), resolveErr)
		}
		if entry.Name() == "data" {
			partitions, readErr := os.ReadDir(path)
			if readErr != nil {
				return readErr
			}
			if len(partitions) > maxManagedGroups {
				return errors.New("本机data目录库存超过1024个分区")
			}
			for _, partition := range partitions {
				name := partition.Name()
				if !partition.IsDir() || !validPhysicalPartitionDirectoryName(name) {
					return fmt.Errorf("data目录包含未知或无效scope库存 %q", name)
				}
				partitionPath := filepath.Join(path, name)
				if stat, statErr := os.Lstat(partitionPath); statErr != nil || !stat.IsDir() || stat.Mode()&os.ModeSymlink != 0 {
					return fmt.Errorf("data库存 %q不是普通目录", name)
				}
				resolvedPartition, resolveErr := filepath.EvalSymlinks(partitionPath)
				if resolveErr != nil || !sameCleanPath(partitionPath, resolvedPartition) {
					return errors.Join(fmt.Errorf("data库存 %q不能经过reparse point", name), resolveErr)
				}
			}
		}
	}
	return nil
}

func validPhysicalPartitionDirectoryName(name string) bool {
	if len(name) == 34 && strings.HasPrefix(name, "p-") {
		return isLowerHex(name[2:])
	}
	const suffix = "-r-"
	if len(name) != 34+len(suffix)+20 || !strings.HasPrefix(name, "p-") || !isLowerHex(name[2:34]) || name[34:37] != suffix {
		return false
	}
	raw := name[37:]
	for _, c := range raw {
		if c < '0' || c > '9' {
			return false
		}
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	return err == nil && id != 0 && fmt.Sprintf("%020d", id) == raw
}

// validateDataOnlyInventory保留Meta/未知库存拒绝；已有WAL等待当前自身布局核验后才打开。
func validateDataOnlyInventory(root string) error {
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("读取data-only节点库存失败: %w", err)
	}
	for _, entry := range entries {
		switch entry.Name() {
		case dataNodeStateName:
			// 普通文件、尺寸及reparse检查已由外层库存验证完成。
		case "meta":
			return errors.New("data-only Runtime 不能打开已有Meta库存")
		case "data":
			partitions, err := os.ReadDir(filepath.Join(root, "data"))
			if err != nil {
				return fmt.Errorf("读取data-only数据库存失败: %w", err)
			}
			for _, part := range partitions {
				hasWAL, err := hasAuthoritativeWAL(filepath.Join(root, "data", part.Name()))
				if err != nil || !hasWAL {
					return errors.Join(errors.New("data-only库存缺少可核验的权威WAL"), err)
				}
			}
		default:
			return fmt.Errorf("data-only节点根目录包含未知库存 %q", entry.Name())
		}
	}
	return nil
}

const dataNodeStateName = "node-state.db"

// openDataNodeState 以同一文件持有根目录运行锁和持久身份，不恢复boot或权限。
func openDataNodeState(options Options) (*bbolt.DB, error) {
	root := options.DataDir
	// 根尚不存在时也要检查最近的既存祖先，避免MkdirAll先穿过junction写入。
	for path := root; ; path = filepath.Dir(path) {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) && filepath.Dir(path) != path {
			continue
		}
		if err != nil {
			return nil, err
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !sameCleanPath(path, resolved) {
			return nil, errors.Join(errors.New("数据节点根及祖先必须是普通目录且不能经过reparse point"), err)
		}
		break
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	if err := validateRuntimeInventoryForRole(root, true); err != nil {
		return nil, err
	}
	path := filepath.Join(root, dataNodeStateName)
	// 仅原子创建成功者可初始化；等待者不能把前一进程留下的空库当作全新库。
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	created := err == nil
	if created {
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("关闭新状态库预留文件失败: %w", err)
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	deadline := time.Now().Add(2 * time.Second)
	open := func(readOnly bool) (*bbolt.DB, error) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, bbolt.ErrTimeout
		}
		return bbolt.Open(path, 0600, &bbolt.Options{ReadOnly: readOnly, Timeout: remaining})
	}
	if !created {
		// 读写Open可能整理freelist或扩展映射，必须先只读拒绝不可信库存。
		read, err := open(true)
		if err != nil {
			return nil, fmt.Errorf("只读打开数据节点状态库失败: %w", err)
		}
		_, checkErr := validateDataNodeState(read, options, false)
		if err := errors.Join(checkErr, read.Close()); err != nil {
			return nil, err
		}
	}
	db, err := open(false)
	if err != nil {
		return nil, fmt.Errorf("取得数据节点目录独占失败: %w", err)
	}
	reject := func(err error) (*bbolt.DB, error) { return nil, errors.Join(err, db.Close()) }
	if err := validateRuntimeInventoryForRole(root, true); err != nil {
		return reject(err)
	}
	if err := validateDataOnlyInventory(root); err != nil {
		return reject(err)
	}
	initialize, err := validateDataNodeState(db, options, created)
	if err != nil {
		return reject(err)
	}
	if initialize {
		identity, err := dataNodeIdentity(options)
		if err != nil {
			return reject(err)
		}
		if err := db.Update(func(tx *bbolt.Tx) error {
			bucket, err := tx.CreateBucket([]byte("node"))
			if err != nil {
				return err
			}
			return bucket.Put([]byte("identity"), identity)
		}); err != nil {
			return reject(fmt.Errorf("提交数据节点持久身份失败: %w", err))
		}
	}
	return db, nil
}

func dataNodeIdentity(options Options) ([]byte, error) {
	return json.Marshal(struct {
		Format       uint32            `json:"format"`
		Role         string            `json:"role"`
		ClusterUID   meta.ClusterUID   `json:"cluster_uid"`
		MetaGroupUID meta.MetaGroupUID `json:"meta_group_uid"`
		NodeUID      meta.NodeUID      `json:"node_uid"`
		Bootstrap    [32]byte          `json:"bootstrap_digest"`
	}{1, "data-only", options.ClusterUID, options.MetaGroupUID, options.NodeUID, options.metaBootstrapDigest()})
}

// validateDataNodeState 不写文件；RO预检和取得RW独占后的重验使用同一合同。
func validateDataNodeState(db *bbolt.DB, options Options, created bool) (bool, error) {
	identity, err := dataNodeIdentity(options)
	if err != nil {
		return false, err
	}
	initialize := false
	err = db.View(func(tx *bbolt.Tx) error {
		var checkErr error
		for err := range tx.Check() {
			checkErr = errors.Join(checkErr, err)
		}
		if checkErr != nil {
			return fmt.Errorf("数据节点状态库结构损坏: %w", checkErr)
		}
		cursor := tx.Cursor()
		key, _ := cursor.First()
		if key == nil && created {
			initialize = true
			return nil
		}
		if !bytes.Equal(key, []byte("node")) {
			return errors.New("数据节点状态库缺少身份或包含未知库存")
		}
		if next, _ := cursor.Next(); next != nil {
			if !bytes.Equal(next, []byte(dataServiceJournalBucket)) {
				return errors.New("数据节点状态库包含未知bucket")
			}
			if next, _ := cursor.Next(); next != nil {
				return errors.New("数据节点状态库包含未知bucket")
			}
		}
		bucket := tx.Bucket([]byte("node"))
		if bucket == nil {
			return errors.New("数据节点身份bucket损坏")
		}
		values := bucket.Cursor()
		key, value := values.First()
		if !bytes.Equal(key, []byte("identity")) || !bytes.Equal(value, identity) {
			return errors.New("数据节点持久身份与启动参数不符或记录损坏")
		}
		if next, _ := values.Next(); next != nil {
			return errors.New("数据节点身份bucket包含未知记录")
		}
		if _, err := readDataServiceJournal(tx.Bucket([]byte(dataServiceJournalBucket)), options); err != nil {
			return err
		}
		return nil
	})
	return initialize, err
}

func isLowerHex(value string) bool {
	for _, r := range value {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return value != ""
}

func (o Options) MetaIdentity() metastore.Identity {
	return metastore.Identity{FormatVersion: 1, ClusterUID: o.ClusterUID, MetaGroupUID: o.MetaGroupUID, NodeUID: o.NodeUID, ReplicaID: localMetaReplica(o), InitialPeers: append([]metastore.Peer(nil), o.MetaPeers...), DevelopmentSingleNode: o.DevelopmentSingleNode}
}

func localMetaReplica(o Options) uint64 {
	for _, peer := range o.MetaPeers {
		if peer.NodeUID == o.NodeUID {
			return peer.ReplicaID
		}
	}
	return 0
}

func (o Options) RaftIdentity() raftplane.Identity {
	return raftplane.Identity{ClusterUID: string(o.ClusterUID), NodeUID: string(o.NodeUID), MetaBootstrapDigest: o.metaBootstrapDigest(), CA: bytes.Clone(o.CA), Certificate: bytes.Clone(o.Certificate), Key: bytes.Clone(o.Key), Peers: slices.Clone(o.Peers)}
}

// initialCatalog构造包含全部固定Meta voter身份的不可变初始目录快照。
func (o Options) initialCatalog() *meta.InitialCatalog {
	peerByNode := make(map[meta.NodeUID]raftplane.Peer, len(o.Peers))
	for _, peer := range o.Peers {
		peerByNode[meta.NodeUID(peer.NodeUID)] = peer
	}
	catalog := &meta.InitialCatalog{
		ClusterUID: o.ClusterUID, MetaGroupUID: o.MetaGroupUID,
		DevelopmentSingleNode: o.DevelopmentSingleNode,
		DevelopmentSingleHost: o.DevelopmentSingleHost,
		Members:               make([]meta.InitialCatalogMember, 0, len(o.MetaPeers)),
	}
	for _, member := range o.MetaPeers {
		peer := peerByNode[member.NodeUID]
		catalog.Members = append(catalog.Members, meta.InitialCatalogMember{
			NodeUID: member.NodeUID, ReplicaID: member.ReplicaID, Endpoint: peer.Endpoint,
			SAN: peer.SAN, Fingerprint: peer.Fingerprint, FaultDomain: peer.FaultDomain,
			Roles: meta.NodeRoleController | meta.NodeRoleData,
		})
	}
	slices.SortFunc(catalog.Members, func(a, b meta.InitialCatalogMember) int {
		if a.ReplicaID < b.ReplicaID {
			return -1
		}
		if a.ReplicaID > b.ReplicaID {
			return 1
		}
		return 0
	})
	return catalog
}

// metaBootstrapDigest返回共享Meta初始目录的规范摘要；本机信息和后续数据节点不参与。
func (o Options) metaBootstrapDigest() [32]byte {
	digest, _ := o.initialCatalog().Digest()
	return digest
}

func validateListenAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return errors.New("ListenAddress必须是host:port")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("ListenAddress端口必须在1..65535之间")
	}
	if strings.TrimSpace(address) != address {
		return errors.New("ListenAddress不能包含首尾空白")
	}
	return nil
}

func validUID(value string) bool {
	return len(value) > 0 && len(value) <= 128 && utf8.ValidString(value) && strings.TrimSpace(value) == value
}
