package metastore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

// StateMeta 是 Meta 逻辑应用位置与实际 Raft 配置状态的持久化视图。
type StateMeta struct {
	AppliedIndex uint64
	AppliedTerm  uint64
	ConfState    raftpb.ConfState
}

// StateStore 是 Meta 派生状态的本地持久化存储。
type StateStore struct {
	bootstrapCandidates       atomic.Pointer[bootstrapCandidateSnapshot]
	bootstrapCandidatesClosed atomic.Bool
	path                      string
	db                        *bolt.DB
	dir                       *Directory
	hook                      Hook
	identity                  Identity
	mu                        sync.RWMutex
	dbClosed                  bool
	released                  bool
	readValidationMu          sync.Mutex
	validatedReadDB           *bolt.DB
	validatedReadTx           int
	readValidated             bool
	trustedStateTx            atomic.Int64
}

// OpenFreshState 创建一个仅供当前 Run 使用的新状态数据库。
func OpenFreshState(path string, id Identity, hook Hook) (*StateStore, error) {
	if err := id.Validate(); err != nil {
		return nil, fmt.Errorf("状态身份无效: %w", err)
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("状态路径必须是绝对路径")
	}
	path = filepath.Clean(path)
	if err := rejectNativePath(path); err != nil {
		return nil, stateFault(FaultUnsupported, err)
	}
	if err := validateNativeRoot(filepath.Dir(path)); err != nil {
		return nil, stateFault(FaultUnsupported, err)
	}
	directory, err := directoryForState(path, id)
	if err != nil {
		return nil, stateFault(FaultStopped, err)
	}
	releaseOnFailure := true
	defer func() {
		if releaseOnFailure && directory != nil {
			directory.releaseResource()
		}
	}()

	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, stateFault(FaultIO, err)
	}
	if err := file.Close(); err != nil {
		if directory != nil {
			directory.poisonResource(err)
			releaseOnFailure = false
		}
		return nil, stateFault(FaultIO, err)
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		if closeErr := verifyNativeClosed(path); closeErr != nil && directory != nil {
			directory.poisonResource(closeErr)
			releaseOnFailure = false
		}
		return nil, stateFault(FaultIO, err)
	}
	store := &StateStore{path: path, db: db, dir: directory, hook: hook, identity: id.Clone()}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range fixedStateBuckets {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		if err := putStateValue(tx.Bucket(bucketStoreMeta), stateHeaderKey, newStateHeader()); err != nil {
			return err
		}
		if err := putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, meta.StateMeta{}); err != nil {
			return err
		}
		store.trustCommit(tx)
		return nil
	}); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			if directory != nil {
				directory.poisonResource(closeErr)
				releaseOnFailure = false
			}
			return nil, stateFault(FaultIO, errors.Join(err, closeErr))
		}
		store.dbClosed = true
		if closeErr := verifyNativeClosed(path); closeErr != nil {
			if directory != nil {
				directory.poisonResource(closeErr)
				releaseOnFailure = false
			}
			return nil, stateFault(FaultIO, errors.Join(err, closeErr))
		}
		return nil, stateFault(FaultIO, err)
	}
	releaseOnFailure = false
	return store, nil
}

// ApplyCommand 在一个事务中应用 Meta 命令及其完整派生状态。
func (s *StateStore) ApplyCommand(index, term uint64, cmd meta.Command) (meta.Result, error) {
	if s == nil {
		return meta.Result{}, stateFault(FaultStopped, errors.New("状态存储未打开"))
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return meta.Result{}, stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	var result meta.Result
	var candidates *bootstrapCandidateSnapshot
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := validateFixedBuckets(tx); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		current, err := loadStoreHeader(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if s.trustedStateTx.Load() != int64(tx.ID()-1) {
			if err := validateLogicalAndStore(current, tx, s.identity.InitialPeers); err != nil {
				return stateFault(FaultCorrupt, err)
			}
		}
		if index == 0 || current.AppliedIndex == ^uint64(0) || index != current.AppliedIndex+1 || term == 0 || term < current.AppliedTerm {
			return stateFault(FaultApply, errors.New("Meta 应用位置不连续或 term 回退"))
		}
		view := newBoltReadView(tx, s.identity)
		if view.Error() != nil {
			return stateFault(FaultCorrupt, view.Error())
		}
		batch, commandResult, reduceErr := meta.Reduce(view, cmd.Clone(), meta.ApplyContext{
			ClusterUID: s.identity.ClusterUID, MetaGroupUID: s.identity.MetaGroupUID,
			Position: queue.Position{Index: index},
		})
		if view.Error() != nil {
			return stateFault(FaultCorrupt, view.Error())
		}
		if reduceErr != nil {
			return stateFault(FaultApply, reduceErr)
		}
		if err := validateMutationState(tx, view, batch, current, index, term); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		var active []activeServiceEntry
		updateActive := len(batch.ServiceSessionWrites)+len(batch.ServiceWrites)+len(batch.EnforcementWrites) != 0 || batch.ServiceLifecycle != nil || batch.ServiceRetirement != nil
		if updateActive {
			active, err = prepareActiveServiceMutation(view, batch)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
		}
		if err := writeMutation(tx, batch); err != nil {
			return stateFault(FaultIO, err)
		}
		if updateActive {
			if err := writeActiveServiceMutation(tx, active); err != nil {
				return stateFault(FaultIO, err)
			}
		}
		next := current
		next.AppliedIndex, next.AppliedTerm = index, term
		if err := putStateValue(tx.Bucket(bucketStoreMeta), stateHeaderKey, next); err != nil {
			return stateFault(FaultIO, err)
		}
		if isServiceHistoryCommand(cmd.Kind) {
			// 上面的原始写集、关联工作和活动索引检查限定了本次可写的全部键。
			if persisted, err := loadLogicalMeta(tx); err != nil || persisted != *batch.MetaWrite {
				return stateFault(FaultCorrupt, errors.Join(err, errors.New("服务事务写入后逻辑位置或范围不符")))
			}
		} else if err := validateLogicalAndStore(next, tx, s.identity.InitialPeers); err != nil {
			return stateFault(FaultCorrupt, fmt.Errorf("候选事务写入后状态校验失败: %w", err))
		}
		candidates = s.buildBootstrapCandidates(tx)
		if s.hook != nil {
			if err := s.hook(BeforeDBCommit); err != nil {
				return stateFault(FaultApply, err)
			}
		}
		result = commandResult
		s.trustCommit(tx)
		return nil
	})
	if err != nil {
		return meta.Result{}, translateBoltError(err)
	}
	s.publishBootstrapCandidates(candidates)
	if s.hook != nil {
		if err := s.hook(AfterDBCommit); err != nil {
			return meta.Result{}, stateFault(FaultApply, err)
		}
	}
	return result, nil
}

// Advance 推进已应用位置，并在需要时更新实际 Raft 配置状态。
func (s *StateStore) Advance(index, term uint64, conf *raftpb.ConfState) error {
	if s == nil {
		return stateFault(FaultStopped, errors.New("状态存储未打开"))
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	if conf != nil {
		if err := validateConfState(*conf); err != nil {
			return stateFault(FaultApply, err)
		}
	}
	var candidates *bootstrapCandidateSnapshot
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := validateFixedBuckets(tx); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		current, err := loadStoreHeader(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if s.trustedStateTx.Load() != int64(tx.ID()-1) {
			if err := validateLogicalAndStore(current, tx, s.identity.InitialPeers); err != nil {
				return stateFault(FaultCorrupt, err)
			}
		}
		if index == 0 || current.AppliedIndex == ^uint64(0) || index != current.AppliedIndex+1 || term == 0 || term < current.AppliedTerm {
			return stateFault(FaultApply, errors.New("Meta applied index 必须连续且 term 不能回退"))
		}
		next := current
		next.AppliedIndex, next.AppliedTerm = index, term
		if conf != nil {
			next.ConfState = cloneConfState(*conf)
		}
		if logical != (meta.StateMeta{}) {
			logical.AppliedPosition = queue.Position{Index: index}
			if err := logical.Validate(); err != nil {
				return stateFault(FaultCorrupt, err)
			}
			if err := putStateValue(tx.Bucket(bucketLogicalMeta), stateHeaderKey, logical); err != nil {
				return stateFault(FaultIO, err)
			}
		}
		if err := putStateValue(tx.Bucket(bucketStoreMeta), stateHeaderKey, next); err != nil {
			return stateFault(FaultIO, err)
		}
		candidates = s.buildBootstrapCandidates(tx)
		if s.hook != nil {
			if err := s.hook(BeforeDBCommit); err != nil {
				return stateFault(FaultApply, err)
			}
		}
		s.trustCommit(tx)
		return nil
	})
	if err != nil {
		return translateBoltError(err)
	}
	s.publishBootstrapCandidates(candidates)
	if s.hook != nil {
		if err := s.hook(AfterDBCommit); err != nil {
			return stateFault(FaultApply, err)
		}
	}
	return nil
}

// Meta 返回当前已应用位置和实际配置状态的克隆。
func (s *StateStore) Meta() (StateMeta, error) {
	if s == nil {
		return StateMeta{}, stateFault(FaultStopped, errors.New("状态存储未打开"))
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return StateMeta{}, stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	var value StateMeta
	err := s.db.View(func(tx *bolt.Tx) error {
		if err := validateFixedBuckets(tx); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		header, err := loadStoreHeader(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if err := s.validateReadSnapshot(tx, header, logical); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if err := validateCreationState(tx, logical); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		value = cloneStateMeta(header.StateMeta)
		return nil
	})
	if err != nil {
		return StateMeta{}, translateBoltError(err)
	}
	return value, nil
}

// Query 在同一个只读事务中读取逻辑 header 和指定对象。
func (s *StateStore) Query(query Query) (StateMeta, ReadValue, error) {
	if err := query.Validate(); err != nil {
		return StateMeta{}, ReadValue{}, err
	}
	if s == nil {
		return StateMeta{}, ReadValue{}, stateFault(FaultStopped, errors.New("状态存储未打开"))
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return StateMeta{}, ReadValue{}, stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	if s.hook != nil {
		if err := s.hook(BeforeReadQuery); err != nil {
			return StateMeta{}, ReadValue{}, stateFault(FaultApply, err)
		}
	}
	var storeMeta StateMeta
	var value ReadValue
	var queryErr error
	err := s.db.View(func(tx *bolt.Tx) error {
		if err := validateFixedBuckets(tx); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		header, err := loadStoreHeader(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		logical, err := loadLogicalMeta(tx)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if err := s.validateReadSnapshot(tx, header, logical); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		storeMeta = cloneStateMeta(header.StateMeta)
		value.Meta = logical
		view := newBoltReadView(tx, s.identity)
		view.meta = logical
		if query.ManagementClaim != (meta.ServiceClaim{}) {
			if err := validateManagementReadClaim(view, query.ManagementClaim); err != nil {
				queryErr = err
				return err
			}
		}
		if IsServiceDiscoveryQuery(query.Kind) {
			if err := validateServiceDiscoverySource(view, query.ManagementClaim); err != nil {
				queryErr = err
				return err
			}
		}
		if query.Kind == QueryMeta {
			value.Found = logical != (meta.StateMeta{})
			return nil
		}
		switch query.Kind {
		case QueryNodeBootstrap:
			bootstrap, found, err := readNodeBootstrap(view, query.NodeUID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				copy := bootstrap.Clone()
				value.BootstrapNode = &copy
			}
		case QueryNode:
			node, found := view.Node(query.NodeUID)
			value.Found = found
			if found {
				clone := node.Clone()
				value.Node = &clone
			}
		case QueryClusterNodes, QueryServiceDirectory:
			var serializedBytes int
			value.Nodes, serializedBytes, queryErr = readClusterNodesWithBytes(tx)
			if queryErr != nil {
				if errors.Is(queryErr, errClusterNodesResource) {
					queryErr = stateFault(FaultResource, queryErr)
					return queryErr
				}
				queryErr = stateFault(FaultCorrupt, queryErr)
				return queryErr
			}
			value.NodeAttributes, queryErr = readClusterNodeAttributes(tx, view, logical, value.Nodes, serializedBytes)
			if queryErr != nil {
				if errors.Is(queryErr, errClusterNodesResource) {
					queryErr = stateFault(FaultResource, queryErr)
					return queryErr
				}
				queryErr = stateFault(FaultCorrupt, queryErr)
				return queryErr
			}
			value.Found = true
		case QueryQueue:
			definition, found := view.Queue(query.QueueUID)
			value.Found = found
			if found {
				clone := definition.Clone()
				value.Queue = &clone
			}
		case QueryPartition:
			definition, found := view.Partition(query.PartitionUID)
			value.Found = found
			if found {
				clone := definition.Clone()
				value.Partition = &clone
			}
		case QueryQueueName, QueryServiceQueueName:
			uid, found := view.QueueByName(query.Name)
			value.Found, value.QueueUID = found, uid
		case QueryAction:
			receipt, found := view.Action(query.ActionID)
			if found {
				if err := validateStoredAction(tx, logical, query.ActionID, receipt); err != nil {
					view.setError(err)
				}
				clone := receipt
				value.Action = &clone
			}
			value.Found = found
		case QueryOperation:
			operation, found, err := readOperation(view, query.ActionID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				copy := operation.Clone()
				value.Operation = &copy
			}
		case QueryControlCatalog:
			catalog, found, err := view.controlCatalogSnapshot()
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				copy := catalog.Clone()
				value.Catalog = &copy
			}
		case QueryInitialCatalog:
			catalog, found, err := readInitialCatalog(tx, logical)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				copy := catalog.Clone()
				value.InitialCatalog = &copy
			}
		case QueryAudit:
			audit, found := view.Audit(query.AuditSequence)
			if found {
				if err := validateAuditRecord(audit, logical); err != nil {
					view.setError(err)
				}
				clone := audit.Clone()
				value.Audit = &clone
			}
			value.Found = found
		case QueryQueueTopology, QueryServiceQueueTopology:
			topology, found, err := readQueueTopology(tx, query.QueueUID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				value.Topology = ptrQueueTopology(topology)
				// 分区可全部位于DATA节点；观测Meta节点需由同一事务另行给出。
				observer, exists := view.Node(s.identity.NodeUID)
				if view.Error() != nil {
					return stateFault(FaultCorrupt, view.Error())
				}
				if exists {
					copy := observer.Clone()
					value.Node = &copy
				}
			}
		case QueryQueueDataRoute:
			route, found, err := readQueueDataRoute(view, query.QueueUID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				value.Topology = &route
			}
		case QueryPartitionCatalog:
			partitions, err := readPartitionPage(tx, "", query.Cursor, query.Limit, true)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found, value.Assignments = true, ptrNodeAssignments(partitions)
		case QueryNodeAssignments:
			node, found := view.Node(query.NodeUID)
			if view.Error() != nil {
				return stateFault(FaultCorrupt, view.Error())
			}
			value.Found = found
			if found {
				assignments, err := readNodeAssignments(tx, node.UID, query.Cursor, query.Limit)
				if err != nil {
					return stateFault(FaultCorrupt, err)
				}
				value.Assignments = ptrNodeAssignments(assignments)
			}
		case QueryOwnDataAssignments, QueryOwnDataTopology, QueryOwnDataControl, QueryOwnDataPolicy, QueryOwnReplicaReplacement, QueryOwnReplicaRetirement:
			layout, err := readOwnDataLayout(tx, view, query)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			layout.Meta = value.Meta
			value = layout
		case QueryAuthSnapshot:
			snapshot, found, err := readAuthSnapshot(tx, logical, query.Authority)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				value.AuthSnapshot = &snapshot
			}
		case QueryCredential:
			x, found := view.Credential(query.KeyID)
			value.Found = found
			if found {
				value.Credential = &x
			}
		case QueryRole:
			x, found := view.Role(query.RoleID)
			value.Found = found
			if found {
				value.Role = &x
			}
		case QueryServiceDataPlan:
			plan, err := readCurrentServiceDataPlan(view, query.Instance)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = plan != nil
			value.ServiceDataPlan = plan
		case QueryServiceRetirement, QueryPendingServiceRetirement:
			status, err := readServiceRetirementStatus(view, query.Instance, query.Kind == QueryPendingServiceRetirement)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found, value.ServiceRetirement = status != nil, status
		case QueryServiceSession:
			session, found := view.ServiceSession(query.NodeUID)
			if view.Error() != nil {
				return stateFault(FaultCorrupt, view.Error())
			}
			value.Found = found
			if found {
				copy := session
				value.ServiceSession = &copy
			}
		case QueryService:
			x, found := view.ServiceInstance(query.Instance)
			value.Found = found
			if found {
				value.Service = &x
			}
		case QueryEnforcement:
			x, found := view.Enforcement(query.ActionID)
			value.Found = found
			if found {
				value.EnforcementRetirements, err = readEnforcementRetirementDetails(view, x)
				if err != nil {
					return stateFault(FaultCorrupt, err)
				}
				if query.Limit == 0 {
					value.Enforcement = &x
				} else {
					value.EnforcementPage, queryErr = enforcementPage(x, logical.AppliedPosition.Index, query.Limit, query.WorkflowCursor)
				}
			}
		case QueryPolicyRollout:
			x, found := view.PolicyRollout(query.ActionID)
			value.Found = found
			if found {
				if query.Limit == 0 {
					value.PolicyRollout = &x
				} else {
					value.PolicyRolloutPage, queryErr = policyRolloutPage(x, logical.AppliedPosition.Index, query.Limit, query.WorkflowCursor)
				}
			}
		case QueryPendingEnforcements:
			x, err := view.PendingEnforcements()
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.PendingEnforcements = x
			value.Found = true
		case QueryPendingPolicyRollouts:
			x, err := view.PendingPolicyRollouts()
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.PendingPolicyRollouts = x
			value.Found = true
		case QueryReplicaReplacement:
			record, found, err := readReplicaReplacement(tx, logical, query.ActionID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				value.ReplicaReplacement = &record
			}
		case QueryActiveReplicaReplacement:
			record, found, err := readActiveReplicaReplacement(tx, logical, query.PartitionUID)
			if err != nil {
				return stateFault(FaultCorrupt, err)
			}
			value.Found = found
			if found {
				value.ReplicaReplacement = &record
			}
		case QueryPendingReplicaReplacements:
			page, err := readPendingReplicaReplacementPage(tx, logical, query.Limit, query.ReplacementCursor)
			if err != nil {
				if errors.Is(err, ErrStaleWorkflowCursor) {
					queryErr = err
				} else {
					queryErr = stateFault(FaultCorrupt, err)
				}
				return queryErr
			}
			value.ReplicaReplacementPage = page
			value.Found = true
		}
		if view.Error() != nil {
			return stateFault(FaultCorrupt, view.Error())
		}
		return nil
	})
	if queryErr != nil {
		return StateMeta{}, ReadValue{}, queryErr
	}
	if err != nil {
		return StateMeta{}, ReadValue{}, translateBoltError(err)
	}
	return storeMeta, value.Clone(), nil
}

func ptrQueueTopology(value QueueTopology) *QueueTopology { cloned := value.Clone(); return &cloned }
func ptrNodeAssignments(value NodeAssignments) *NodeAssignments {
	cloned := value.Clone()
	return &cloned
}

// Close 关闭状态数据库。
func (s *StateStore) Close() error {
	if s == nil {
		return nil
	}
	s.bootstrapCandidatesClosed.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	if !s.dbClosed {
		if err := s.db.Close(); err != nil {
			if s.dir != nil {
				s.dir.poisonResource(err)
			}
			return stateFault(FaultIO, err)
		}
		s.dbClosed = true
	}
	if err := verifyNativeClosed(s.path); err != nil {
		if s.dir != nil {
			s.dir.poisonResource(err)
		}
		return stateFault(FaultIO, err)
	}
	if s.dir != nil && !s.released {
		s.dir.releaseResource()
		s.released = true
	}
	return nil
}

func cloneStateMeta(value StateMeta) StateMeta {
	value.ConfState = cloneConfState(value.ConfState)
	return value
}

// validateReadSnapshot保留读取全局校验接缝，用于验证实际原生事务的校验次数。
func (s *StateStore) validateReadSnapshot(tx *bolt.Tx, header storedStateHeader, logical meta.StateMeta) error {
	// bbolt只读事务是不可变提交快照；资格只属于同一DB句柄的同一原生TxID。
	// 每次仍原生读取header/logical和所查询对象，不缓存业务事实或quorum。
	s.readValidationMu.Lock()
	defer s.readValidationMu.Unlock()
	if s.readValidated && s.validatedReadDB == tx.DB() && s.validatedReadTx == tx.ID() {
		return nil
	}
	if s.hook != nil {
		if err := s.hook(Point("BEFORE_READ_VALIDATION")); err != nil {
			return err
		}
	}
	if s.trustedStateTx.Load() != int64(tx.ID()) {
		if err := validationProgress(nil).validateLogicalMetaPosition(tx, header, logical, s.identity.InitialPeers); err != nil {
			return err
		}
	}
	s.validatedReadDB, s.validatedReadTx, s.readValidated = tx.DB(), tx.ID(), true
	return nil
}

func isServiceHistoryCommand(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdBeginServiceTakeover, meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop,
		meta.CmdGrantServiceData, meta.CmdRecordServiceTarget, meta.CmdRecordServiceRetirement:
		return true
	default:
		return false
	}
}

// 只信任当前句柄通过校验且真实提交的 native transaction ID。
func (s *StateStore) trustCommit(tx *bolt.Tx) {
	id := int64(tx.ID())
	tx.OnCommit(func() {
		for old := s.trustedStateTx.Load(); id > old; old = s.trustedStateTx.Load() {
			if s.trustedStateTx.CompareAndSwap(old, id) {
				return
			}
		}
	})
}

// ValidateRecovery 在 WAL 恢复已提交前缀后独立逐游标验证完整派生状态。
func (s *StateStore) ValidateRecovery() error {
	return s.ValidateRecoveryWithProgress(nil)
}

// validationProgress 仅在当前只读事务中传递，不与其他读写事务共享。
type validationProgress func()

func (p validationProgress) completed() {
	if p != nil {
		p()
	}
}

func (p validationProgress) forEach(bucket *bolt.Bucket, check func(k, v []byte) error) error {
	if p == nil {
		return bucket.ForEach(check)
	}
	return bucket.ForEach(func(k, v []byte) error {
		if err := check(k, v); err != nil {
			return err
		}
		p()
		return nil
	})
}

// ValidateRecoveryWithProgress 在同一快照下校验，完成记录后通知调用方，不会跳过任何历史。
func (s *StateStore) ValidateRecoveryWithProgress(advance func()) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	return translateBoltError(s.db.View(func(tx *bolt.Tx) error {
		if err := validateFixedBuckets(tx); err != nil {
			return stateFault(FaultCorrupt, err)
		}
		header, err := loadStoreHeader(tx)
		if err == nil {
			err = validationProgress(advance).validateLogicalAndStore(header, tx, s.identity.InitialPeers)
		}
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		return nil
	}))
}

func (p validationProgress) validateLogicalMetaPosition(tx *bolt.Tx, header storedStateHeader, logical meta.StateMeta, initialPeers []Peer) error {
	if err := validateInitialCatalogState(tx, logical, initialPeers); err != nil {
		return err
	}
	if logical == (meta.StateMeta{}) {
		for _, name := range [][]byte{
			bucketNodes, bucketQueues, bucketPartitions, bucketNames, bucketUsedIDs,
			bucketOwnerPartitions, bucketReplicaParts, bucketActions, bucketAudits, bucketCreationAttempts, bucketReplicaReadiness,
			bucketSecurity, bucketCredentials, bucketRoles, bucketEpochs, bucketServices, bucketServiceSessions, bucketEnforcements, bucketPolicyRollouts,
			bucketServiceLedgers, bucketServiceDataGrants, bucketServiceRetirements,
			bucketReplicaReplacements, bucketReplacementExecutions, bucketActiveReplicaReplacements, bucketReplicaCutoverHead, bucketReplicaBirths, bucketCatalog, bucketCatalogAttributes,
			bucketCatalogBootstrap, bucketCatalogCurrentState, bucketEnrollmentIntents, bucketEnrollmentExecutions, bucketEnrollmentNodeIndexes,
			bucketInitialCatalog,
			bucketServiceActive, bucketServiceRetirementProofs, bucketServiceRetirementProgress, bucketPendingServiceRetirements, bucketReplicaCutovers,
		} {
			bucket := tx.Bucket(name)
			if bucket == nil {
				return fmt.Errorf("Genesis 前缺少状态 bucket %q", name)
			}
			if key, _ := bucket.Cursor().First(); key != nil {
				return fmt.Errorf("Genesis 前业务 bucket %q 含有残留记录", name)
			}
		}
		return validateCatalogState(tx, logical, initialPeers)
	}
	if logical.AppliedPosition.Index != header.AppliedIndex || logical.AppliedPosition.Ordinal != 0 {
		return errors.New("logical 与 store applied 位置不一致")
	}
	if err := p.validateServiceLifecycleStorage(tx, logical); err != nil {
		return err
	}
	if err := p.validateSecurityStorage(tx, logical); err != nil {
		return err
	}
	if err := validateReplacementExecutionState(tx, logical); err != nil {
		return err
	}
	if err := p.validateServiceRetirementProofHistory(tx, logical, initialPeers); err != nil {
		return err
	}
	if err := p.validateServiceActiveIndex(tx, logical); err != nil {
		return err
	}
	if err := validateReplicaReplacementState(tx, logical, initialPeers); err != nil {
		return err
	}
	if err := validateCatalogState(tx, logical, initialPeers); err != nil {
		return err
	}
	return validateEnrollmentStorage(tx, logical, initialPeers)
}

func validateLogicalAndStore(header storedStateHeader, tx *bolt.Tx, initialPeers []Peer) error {
	return validationProgress(nil).validateLogicalAndStore(header, tx, initialPeers)
}

func (p validationProgress) validateLogicalAndStore(header storedStateHeader, tx *bolt.Tx, initialPeers []Peer) error {
	logical, err := loadLogicalMeta(tx)
	if err != nil {
		return err
	}
	if err := p.validateLogicalMetaPosition(tx, header, logical, initialPeers); err != nil {
		return err
	}
	if err := validateCreationState(tx, logical); err != nil {
		return err
	}
	return nil
}

func validateAuditRecord(audit meta.AuditRecord, logical meta.StateMeta) error {
	if audit.Sequence == 0 || audit.Sequence > logical.AuditSequence || audit.Position.Index <= logical.GenesisPosition.Index || audit.Position.Index > logical.AppliedPosition.Index || audit.Position.Ordinal != 0 {
		return errors.New("Audit 序号或应用位置无效")
	}
	if audit.ServiceRequest != nil {
		if _, err := audit.ServiceControlCommand(logical.ClusterUID, logical.MetaGroupUID); err != nil {
			return errors.Join(errors.New("服务原请求审计不属于当前Meta域"), err)
		}
	}
	return validateAuditSemantics(audit)
}

func translateBoltError(err error) error {
	if err == nil {
		return nil
	}
	var fault *Fault
	if errors.As(err, &fault) {
		return err
	}
	return stateFault(FaultIO, err)
}
