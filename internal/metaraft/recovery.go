package metaraft

import (
	"errors"
	"fmt"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"go.etcd.io/raft/v3/raftpb"
	"reflect"
)

// validateReadyEntries 在 Ready 写入 WAL 前校验静态 Raft 成员变更。
func validateReadyEntries(id metastore.Identity, entries []raftpb.Entry) error {
	peers := id.PeerIDs()
	for _, entry := range entries {
		switch entry.Type {
		case raftpb.EntryConfChange:
			if entry.Index == 0 || entry.Index > uint64(len(peers)) || entry.Term != 1 {
				return errors.New("MetaRaft Ready 含固定 bootstrap 范围外的 ConfChange")
			}
			var change raftpb.ConfChange
			if err := change.Unmarshal(entry.Data); err != nil {
				return err
			}
			if change.ID != 0 || change.Type != raftpb.ConfChangeAddNode || change.NodeID != peers[entry.Index-1] || len(change.Context) != 0 {
				return errors.New("MetaRaft Ready bootstrap ConfChange 非法")
			}
		case raftpb.EntryConfChangeV2:
			return errors.New("MetaRaft Ready 不支持 ConfChangeV2")
		case raftpb.EntryNormal:
		default:
			return errors.New("MetaRaft Ready 含未知 entry 类型")
		}
	}
	return nil
}

// validateRecoveredBootstrap 将已提交 Genesis 与本机启动清单精确绑定。
func validateRecoveredBootstrap(recovered metastore.RecoveredLog, expected [32]byte) error {
	limit := recovered.HardState.Commit
	for _, entry := range recovered.Entries {
		if entry.Index > limit {
			break
		}
		if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		frame, err := metalog.Decode(entry.Data)
		if err != nil {
			return err
		}
		if frame.Command.Kind == meta.CmdGenesis && frame.Command.Genesis.BootstrapDigest != expected {
			return ErrBootstrapMismatch
		}
	}
	return nil
}

func validateInitialCatalogForIdentity(catalog meta.InitialCatalog, identity metastore.Identity, expected [32]byte) error {
	if err := catalog.Validate(); err != nil {
		return ErrBootstrapMismatch
	}
	if catalog.ClusterUID != identity.ClusterUID || catalog.MetaGroupUID != identity.MetaGroupUID || catalog.DevelopmentSingleNode != identity.DevelopmentSingleNode || len(catalog.Members) != len(identity.InitialPeers) {
		return ErrBootstrapMismatch
	}
	digest, err := catalog.Digest()
	if err != nil || digest != expected {
		return ErrBootstrapMismatch
	}
	for i, member := range catalog.Members {
		peer := identity.InitialPeers[i]
		if member.NodeUID != peer.NodeUID || member.ReplicaID != peer.ReplicaID {
			return ErrBootstrapMismatch
		}
	}
	return nil
}

// validateRecoveredInitialCatalog 仅在已提交目录启用命令时允许重放预置目录。
// 返回 true 时，必须另外校验完整重放后的权威目录，才能发布副本。
func validateRecoveredInitialCatalog(recovered metastore.RecoveredLog, expected *meta.InitialCatalog, identity metastore.Identity, digest [32]byte) (bool, error) {
	if expected == nil {
		return false, nil
	}
	var sawGenesis, prepared, sawEnable bool
	limit := recovered.HardState.Commit
	for _, entry := range recovered.Entries {
		if entry.Index > limit {
			break
		}
		if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		frame, err := metalog.Decode(entry.Data)
		if err != nil {
			return false, err
		}
		switch frame.Command.Kind {
		case meta.CmdGenesis:
			catalog := frame.Command.Genesis.InitialCatalog
			withoutCatalog := catalog == nil
			if sawGenesis && prepared != withoutCatalog {
				return false, ErrBootstrapMismatch
			}
			sawGenesis, prepared = true, withoutCatalog
			if catalog != nil && (validateInitialCatalogForIdentity(*catalog, identity, digest) != nil || !reflect.DeepEqual(catalog, expected)) {
				return false, ErrBootstrapMismatch
			}
		case meta.CmdEnableControlCatalog:
			sawEnable = sawEnable || prepared
		}
	}
	if prepared && !sawEnable {
		return false, ErrBootstrapMismatch
	}
	return prepared, nil
}

// validatePreparedControlCatalog 核对重放后已生效的目录。角色来自已提交事实，固定 voter 的传输身份仍必须精确匹配。
func validatePreparedControlCatalog(store *metastore.StateStore, expected meta.InitialCatalog) error {
	_, read, err := store.Query(metastore.Query{Kind: metastore.QueryControlCatalog})
	if err != nil {
		return err
	}
	catalog := read.Catalog
	if !read.Found || catalog == nil || catalog.Feature.EnableActionID == "" {
		return ErrBootstrapMismatch
	}
	remaining := make(map[meta.NodeUID]meta.InitialCatalogMember, len(expected.Members))
	for _, member := range expected.Members {
		remaining[member.NodeUID] = member
	}
	controllerOnly := false
	for _, current := range catalog.Nodes {
		node, attributes := current.Node, current.Attributes
		member, fixed := remaining[node.UID]
		if !fixed {
			if attributes.Roles&meta.NodeRoleController != 0 {
				return ErrBootstrapMismatch
			}
			continue
		}
		if node.State != meta.NodeActive || node.Endpoints.Raft != member.Endpoint || node.Binding.SAN != member.SAN || node.Binding.Fingerprint != member.Fingerprint ||
			attributes.NodeUID != node.UID || attributes.NodeRevision != node.Revision || attributes.Roles&meta.NodeRoleController == 0 || attributes.FaultDomain != member.FaultDomain {
			return ErrBootstrapMismatch
		}
		controllerOnly = controllerOnly || attributes.Roles == meta.NodeRoleController
		delete(remaining, node.UID)
	}
	if len(remaining) != 0 || !controllerOnly {
		return ErrBootstrapMismatch
	}
	return nil
}

// validateRecoveredLog 在创建本次派生数据库前检查完整日志语义。
func validateRecoveredLog(id metastore.Identity, recovered metastore.RecoveredLog) error {
	if recovered.New {
		if len(recovered.Entries) != 0 || recovered.HardState != (raftpb.HardState{}) {
			return errors.New("新 MetaRaft WAL 含有既有事实")
		}
		return nil
	}
	lastTerm := uint64(0)
	bootstrap := 0
	genesis := false
	for i, entry := range recovered.Entries {
		if entry.Index != uint64(i+1) {
			return fmt.Errorf("MetaRaft WAL index 不从 1 连续: %d", entry.Index)
		}
		if entry.Term == 0 || entry.Term < lastTerm {
			return fmt.Errorf("MetaRaft WAL term 非法: index=%d", entry.Index)
		}
		lastTerm = entry.Term
		switch entry.Type {
		case raftpb.EntryConfChange:
			if genesis {
				return errors.New("Genesis 后出现成员变更")
			}
			var cc raftpb.ConfChange
			if err := cc.Unmarshal(entry.Data); err != nil {
				return err
			}
			peers := id.PeerIDs()
			if bootstrap >= len(peers) || entry.Index != uint64(bootstrap+1) || entry.Term != 1 || cc.ID != 0 || cc.Type != raftpb.ConfChangeAddNode || cc.NodeID != peers[bootstrap] || len(cc.Context) != 0 {
				return errors.New("WAL ConfChange 与固定 bootstrap 序列不匹配")
			}
			bootstrap++
		case raftpb.EntryConfChangeV2:
			return errors.New("MetaRaft WAL 不支持 ConfChangeV2")
		case raftpb.EntryNormal:
			if len(entry.Data) == 0 {
				continue
			}
			frame, err := metalog.Decode(entry.Data)
			if err != nil {
				return err
			}
			if frame.Scope.ClusterUID != id.ClusterUID || frame.Scope.MetaGroupUID != id.MetaGroupUID {
				return errors.New("MetaRaft WAL frame scope 不匹配")
			}
			if frame.Command.Kind == meta.CmdGenesis {
				if frame.Origin != (metalog.Origin{}) || !equalReplicaIDs(frame.InitialPeers, id.PeerIDs()) || bootstrap != len(id.InitialPeers) {
					return errors.New("Genesis 与固定初始成员不匹配")
				}
				genesis = true
			} else {
				if !genesis {
					return errors.New("首个 Genesis 前出现业务提议")
				}
				knownOrigin := false
				for _, peer := range id.InitialPeers {
					if frame.Origin.ReplicaID == peer.ReplicaID {
						knownOrigin = true
						break
					}
				}
				if !knownOrigin || frame.Origin.RunID == ([16]byte{}) || frame.Origin.Sequence == 0 || len(frame.InitialPeers) != 0 {
					return errors.New("WAL 提议 Origin 或成员字段无效")
				}
			}
			if err = frame.Command.Validate(); err != nil {
				return err
			}
		default:
			return errors.New("MetaRaft WAL 含未知 entry 类型")
		}
	}
	lastIndex := uint64(len(recovered.Entries))
	hs := recovered.HardState
	if hs.Commit > lastIndex || hs.Term < lastTerm {
		return errors.New("MetaRaft WAL HardState 超出日志事实")
	}
	if hs.Vote != 0 {
		known := false
		for _, peer := range id.PeerIDs() {
			if peer == hs.Vote {
				known = true
				break
			}
		}
		if !known {
			return errors.New("MetaRaft WAL Vote 不属于初始成员")
		}
	}
	if hs.Commit > 0 && bootstrap != len(id.InitialPeers) {
		return errors.New("已提交日志缺少完整 bootstrap ConfChange")
	}
	return nil
}
