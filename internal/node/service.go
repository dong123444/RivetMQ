package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
)

const dataFirstInstallKey = "data-first-install"

const (
	dataServiceJournalBucket        = "service-journal"
	maxDataServiceJournalEntries    = 64
	maxDataServiceJournalEntryBytes = 8 << 10
)

type DataServiceOperationState string

const (
	DataServiceUnknown  DataServiceOperationState = "UNKNOWN"
	DataServiceResolved DataServiceOperationState = "RESOLVED"
)

// DataServiceOperation 是本机原操作的事实报告，不赋予当前boot任何服务权限。
type DataServiceOperation struct {
	ActionID       meta.ActionID
	Kind           meta.CommandKind
	Instance       meta.ServiceInstanceID
	Fingerprint    [32]byte
	State          DataServiceOperationState
	Result         *meta.Result
	ObservedAbsent bool
	ReadIndex      uint64
}

type dataServiceJournalEntry struct {
	Sequence uint64
	Command  meta.Command
	Result   *meta.Result
	Checksum [32]byte
}

func dataServiceJournalChecksum(entry dataServiceJournalEntry) ([32]byte, error) {
	entry.Checksum = [32]byte{}
	raw, err := json.Marshal(entry)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

func validateDataServiceResult(command meta.Command, result meta.Result) error {
	return raftplane.ValidateServiceActionResult(command, result)
}

// readDataServiceJournal 在RO预检及运行期间使用同一有界、规范记录验证。
func readDataServiceJournal(bucket *bbolt.Bucket, options Options) ([]dataServiceJournalEntry, error) {
	if bucket == nil {
		return nil, nil
	}
	var entries []dataServiceJournalEntry
	sequences := make(map[uint64]struct{})
	err := bucket.ForEach(func(key, value []byte) error {
		if value == nil || len(value) == 0 || len(value) > maxDataServiceJournalEntryBytes || len(entries) >= maxDataServiceJournalEntries {
			return errors.New("服务操作日志存在嵌套或超过预算")
		}
		var entry dataServiceJournalEntry
		if err := json.Unmarshal(value, &entry); err != nil {
			return err
		}
		canonical, err := json.Marshal(entry)
		if err != nil || !bytes.Equal(canonical, value) || entry.Sequence == 0 || entry.Sequence > bucket.Sequence() || entry.Command.Admin == nil || string(key) != string(entry.Command.Admin.ActionID) {
			return errors.New("服务操作日志格式、序号或键不匹配")
		}
		checksum, err := dataServiceJournalChecksum(entry)
		if err != nil || entry.Checksum == ([32]byte{}) || entry.Checksum != checksum {
			return errors.New("服务操作日志完整性校验失败")
		}
		if _, exists := sequences[entry.Sequence]; exists {
			return errors.New("服务操作日志序号重复")
		}
		sequences[entry.Sequence] = struct{}{}
		if _, err := raftplane.ValidateServiceAction(entry.Command, options.ClusterUID, options.MetaGroupUID, options.NodeUID); err != nil {
			return err
		}
		if entry.Result != nil {
			if err := validateDataServiceResult(entry.Command, *entry.Result); err != nil {
				return err
			}
		}
		entries = append(entries, entry)
		return nil
	})
	sort.Slice(entries, func(i, j int) bool { return entries[i].Sequence < entries[j].Sequence })
	return entries, err
}

func putDataServiceJournalEntry(bucket *bbolt.Bucket, entry dataServiceJournalEntry) error {
	checksum, err := dataServiceJournalChecksum(entry)
	if err != nil {
		return err
	}
	entry.Checksum = checksum
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	if len(raw) > maxDataServiceJournalEntryBytes {
		return auth.ErrResourceLimit
	}
	return bucket.Put([]byte(entry.Command.Admin.ActionID), raw)
}

func (r *Runtime) prepareDataServiceCommand(command meta.Command) (*meta.Result, error) {
	r.dataJournalMu.Lock()
	defer r.dataJournalMu.Unlock()
	if r.dataJournalErr != nil {
		return nil, r.dataJournalErr
	}
	if r.dataState == nil {
		return nil, errors.New("数据节点服务写入缺少持久日志")
	}
	if _, err := raftplane.ValidateServiceAction(command, r.options.ClusterUID, r.options.MetaGroupUID, r.options.NodeUID); err != nil {
		return nil, err
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return nil, err
	}
	var cached *meta.Result
	var logicalErr error
	err = r.dataState.Update(func(tx *bbolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(dataServiceJournalBucket))
		if err != nil {
			return err
		}
		entries, err := readDataServiceJournal(bucket, r.options)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Command.Admin.ActionID != command.Admin.ActionID {
				continue
			}
			previous, err := meta.AdminFingerprint(entry.Command)
			if err != nil {
				return err
			}
			if previous != fingerprint {
				logicalErr = errors.New("同Action的服务操作原命令冲突")
				return logicalErr
			}
			if entry.Result != nil {
				result := *entry.Result
				cached = &result
			}
			return nil
		}
		if len(entries) >= maxDataServiceJournalEntries {
			removed := false
			for _, entry := range entries {
				if entry.Result != nil {
					if err := bucket.Delete([]byte(entry.Command.Admin.ActionID)); err != nil {
						return err
					}
					removed = true
					break
				}
			}
			if !removed {
				logicalErr = auth.ErrResourceLimit
				return logicalErr
			}
		}
		if bucket.Sequence() == ^uint64(0) {
			logicalErr = auth.ErrResourceLimit
			return logicalErr
		}
		sequence, err := bucket.NextSequence()
		if err != nil {
			return err
		}
		err = putDataServiceJournalEntry(bucket, dataServiceJournalEntry{Sequence: sequence, Command: command.Clone()})
		if errors.Is(err, auth.ErrResourceLimit) {
			logicalErr = err
		}
		return err
	})
	if err != nil && logicalErr == nil {
		r.dataJournalErr = fmt.Errorf("服务日志事务结果不明: %w", err)
		return nil, r.dataJournalErr
	}
	return cached, err
}

func (r *Runtime) recordDataServiceResult(command meta.Command, result meta.Result) error {
	if err := validateDataServiceResult(command, result); err != nil {
		return err
	}
	r.dataJournalMu.Lock()
	defer r.dataJournalMu.Unlock()
	if r.dataJournalErr != nil {
		return r.dataJournalErr
	}
	if r.dataState == nil {
		return errors.New("数据节点服务结果缺少持久日志")
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return err
	}
	err = r.dataState.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(dataServiceJournalBucket))
		entries, err := readDataServiceJournal(bucket, r.options)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Command.Admin.ActionID != command.Admin.ActionID {
				continue
			}
			previous, err := meta.AdminFingerprint(entry.Command)
			if err != nil || previous != fingerprint {
				return errors.New("服务确认与持久原命令不符")
			}
			if entry.Result != nil {
				// 查询返回首次结果，重发可能返回AlreadyApplied；永久保留首次明确记录。
				if entry.Result.AuditSequence != result.AuditSequence || entry.Result.AppliedPosition != result.AppliedPosition || entry.Result.Code != result.Code && !(entry.Result.Code == meta.CodeApplied && result.Code == meta.CodeAlreadyApplied || entry.Result.Code == meta.CodeAlreadyApplied && result.Code == meta.CodeApplied) {
					return errors.New("同服务操作出现不一致的明确结果")
				}
				return nil
			}
			entry.Result = &result
			return putDataServiceJournalEntry(bucket, entry)
		}
		return errors.New("服务确认缺少原持久记录")
	})
	if err != nil {
		r.dataJournalErr = fmt.Errorf("服务结果日志事务结果不明: %w", err)
		return r.dataJournalErr
	}
	return nil
}

func (r *Runtime) loadDataServiceJournal() ([]dataServiceJournalEntry, error) {
	r.dataJournalMu.Lock()
	defer r.dataJournalMu.Unlock()
	if localMetaReplica(r.options) != 0 || r.dataState == nil {
		return nil, errors.New("服务操作日志仅供持有状态库的纯数据节点")
	}
	var entries []dataServiceJournalEntry
	err := r.dataState.View(func(tx *bbolt.Tx) error {
		var err error
		entries, err = readDataServiceJournal(tx.Bucket([]byte(dataServiceJournalBucket)), r.options)
		return err
	})
	return entries, err
}

func dataServiceOperation(entry dataServiceJournalEntry) DataServiceOperation {
	instance, _ := raftplane.ValidateServiceAction(entry.Command, entry.Command.ClusterUID, entry.Command.MetaGroupUID, dataServiceCommandInstance(entry.Command).NodeUID)
	fingerprint, _ := meta.AdminFingerprint(entry.Command)
	operation := DataServiceOperation{ActionID: entry.Command.Admin.ActionID, Kind: entry.Command.Kind, Instance: instance, Fingerprint: fingerprint, State: DataServiceUnknown}
	if entry.Result != nil {
		result := *entry.Result
		operation.State, operation.Result = DataServiceResolved, &result
	}
	return operation
}

func dataServiceCommandInstance(command meta.Command) meta.ServiceInstanceID {
	switch command.Kind {
	case meta.CmdRegisterService:
		return command.RegisterService.Instance
	case meta.CmdRecordServiceInstall:
		return command.RecordServiceInstall.Receipt.Instance
	case meta.CmdRecordServiceStop:
		return command.RecordServiceStop.Receipt.Instance
	case meta.CmdRecordPolicyObservation:
		return command.RecordPolicyObservation.Observation.Claim.Instance
	}
	return meta.ServiceInstanceID{}
}

// DataServiceOperations 只列举本地事实，不发网络请求或恢复当前服务资格。
func (r *Runtime) DataServiceOperations(ctx context.Context) ([]DataServiceOperation, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	entries, err := r.loadDataServiceJournal()
	if err != nil {
		return nil, err
	}
	operations := make([]DataServiceOperation, 0, len(entries))
	for _, entry := range entries {
		operations = append(operations, dataServiceOperation(entry))
	}
	return operations, nil
}

// ResolveDataServiceOperation 显式查询原Action，查无仍为UNKNOWN，绝不重发旧写入。
func (r *Runtime) ResolveDataServiceOperation(ctx context.Context, actionID meta.ActionID) (DataServiceOperation, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return DataServiceOperation{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	select {
	case r.dataServiceSlots <- struct{}{}:
		defer func() { <-r.dataServiceSlots }()
	default:
		return DataServiceOperation{}, auth.ErrResourceLimit
	}
	entries, err := r.loadDataServiceJournal()
	if err != nil {
		return DataServiceOperation{}, err
	}
	for _, entry := range entries {
		if entry.Command.Admin.ActionID != actionID {
			continue
		}
		operation := dataServiceOperation(entry)
		if entry.Result != nil {
			return operation, nil
		}
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return operation, err
		}
		response, err := r.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlServiceAction, Nonce: nonce, ServiceAction: &entry.Command})
		if err != nil {
			return operation, err
		}
		if response.Proof == nil {
			return operation, errors.New("服务操作查询缺少线性证明")
		}
		operation.ReadIndex = response.Proof.ReadIndex
		if !response.Proof.Value.Found {
			operation.ObservedAbsent = true
			return operation, nil
		}
		if response.Proof.Value.Action == nil {
			return operation, errors.New("服务操作查询缺少原回执")
		}
		result := response.Proof.Value.Action.FirstResult
		if err := r.recordDataServiceResult(entry.Command, result); err != nil {
			return operation, err
		}
		entry.Result = &result
		resolved := dataServiceOperation(entry)
		resolved.ReadIndex = operation.ReadIndex
		return resolved, nil
	}
	return DataServiceOperation{}, errors.New("本地服务日志中没有该Action")
}

// BootstrapDataService 显式确认数据节点自身的登记和安装，再开启同版本只读续期。
func (r *Runtime) BootstrapDataService(ctx context.Context) error {
	if r == nil {
		return metaraft.ErrClosed
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	if localMetaReplica(r.options) != 0 || r.meta.Load() != nil || r.client == nil {
		return errors.New("仅data-only Runtime可显式引导自身服务")
	}
	if r.externalSealed.Load() || r.closing.Load() {
		return ErrExternalSealed
	}
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	stopExternal := context.AfterFunc(r.externalCtx, cancel)
	defer stopExternal()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	select {
	case r.dataServiceSlots <- struct{}{}:
		defer func() { <-r.dataServiceSlots }()
	default:
		return auth.ErrResourceLimit
	}
	checkOpen := func() error {
		if r.externalSealed.Load() || r.closing.Load() {
			return ErrExternalSealed
		}
		return ctx.Err()
	}
	if err := checkOpen(); err != nil {
		return err
	}
	if !r.registered.Load() {
		if err := r.registerService(ctx); err != nil {
			return err
		}
	}
	if err := checkOpen(); err != nil {
		return err
	}
	r.resourceMu.Lock()
	pending, found := r.pendingInstallCommands[dataFirstInstallKey]
	pending = pending.Clone()
	r.resourceMu.Unlock()
	if found {
		if pending.RecordServiceInstall == nil {
			return errors.New("数据节点待确认安装命令缺少原始回执")
		}
		if err := r.recordDataInstall(ctx, pending.RecordServiceInstall.Receipt); err != nil {
			return err
		}
		if err := checkOpen(); err != nil {
			return err
		}
		// 本次只确认原回执，不刷新原proof；Gate仍独立检查TTL。
		r.authInstalled.Store(true)
		r.dataRenewEnabled.Store(true)
		return nil
	}
	if err := r.refreshAuthority(ctx); err != nil {
		return err
	}
	if err := checkOpen(); err != nil {
		return err
	}
	r.dataRenewEnabled.Store(true)
	return nil
}

func (r *Runtime) registerService(ctx context.Context) error {
	if r.sessionSigner == nil || r.authGate.Load() == nil {
		return auth.ErrAuthorityUnavailable
	}
	// 节点和当前属性来自同一线性读取，避免 JOINING 阶段消耗同 boot 的首次登记回执。
	var localNode *meta.NodeRecord
	var err error
	if localMetaReplica(r.options) == 0 {
		response, readErr := r.ReadNodeBootstrap(ctx)
		if readErr != nil {
			return readErr
		}
		if response.Proof == nil || !response.Proof.Value.Found || response.Proof.Value.BootstrapNode == nil {
			return auth.ErrAuthorityUnavailable
		}
		view := response.Proof.Value.BootstrapNode.Clone()
		if view.Validate() != nil || view.Node.UID != r.options.NodeUID || view.Attributes.Attributes.Roles != meta.NodeRoleData {
			return auth.ErrAuthorityUnavailable
		}
		localNode = &view.Node
	} else {
		query := metastore.Query{Kind: metastore.QueryClusterNodes}
		proof, readErr := r.readMetaWithID(ctx, query, r.registrationNonce)
		if readErr != nil {
			return readErr
		}
		if !proof.Value.Found || len(proof.Value.Nodes) == 0 || len(proof.Value.Nodes) > metastore.MaxClusterNodes || len(proof.Value.NodeAttributes) != len(proof.Value.Nodes) {
			return auth.ErrAuthorityUnavailable
		}
		for i := range proof.Value.Nodes {
			node := &proof.Value.Nodes[i]
			attribute := proof.Value.NodeAttributes[i]
			if node.Validate() != nil || attribute.Validate() != nil || attribute.Source != meta.NodeAttributesControlCatalog || attribute.Attributes.NodeUID != node.UID || attribute.Attributes.NodeRevision != node.Revision || i > 0 && proof.Value.Nodes[i-1].UID >= node.UID {
				return auth.ErrAuthorityUnavailable
			}
			if node.UID == r.options.NodeUID {
				localNode = node
			}
		}
	}
	trusted, ok := r.trustedPeer(string(r.options.NodeUID))
	if localNode == nil || localNode.State != meta.NodeActive || !ok || localNode.Endpoints.Raft != trusted.Endpoint || localNode.Binding.SAN != trusted.SAN || localNode.Binding.Fingerprint != trusted.Fingerprint {
		// 资格尚未满足时只等待，不创建登记命令，也不改变稳定 nonce 或 action。
		return auth.ErrAuthorityUnavailable
	}
	r.resourceMu.Lock()
	if r.pendingRegistration == nil {
		claim := r.serviceClaim.Load()
		if claim == nil {
			r.resourceMu.Unlock()
			return auth.ErrAuthorityUnavailable
		}
		input := meta.RegisterServiceInput{Claim: *claim, Instance: securityInstance(r), ProofNonce: r.registrationNonce}
		input, err = r.sessionSigner.SignRegistration(r.options.ClusterUID, input)
		if err != nil {
			r.resourceMu.Unlock()
			return err
		}
		copyInput := cloneRegisterServiceInput(input)
		r.pendingRegistration = &copyInput
	}
	input := cloneRegisterServiceInput(*r.pendingRegistration)
	r.resourceMu.Unlock()
	result, err := r.proposeTypedControl(ctx, raftplane.ControlRegisterService, raftplane.ControlRequest{Nonce: r.registrationNonce, Registration: &input})
	if err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		return fmt.Errorf("服务登记被Meta拒绝: %s", result.Code)
	}
	r.registered.Store(true)
	r.resourceMu.Lock()
	r.pendingRegistration = nil
	r.resourceMu.Unlock()
	if hook := securityTestHooks.AfterServiceRegistration; hook != nil {
		hook(securityInstance(r))
	}
	return nil
}

func cloneRegisterServiceInput(in meta.RegisterServiceInput) meta.RegisterServiceInput {
	in.ProofSignature = append([]byte(nil), in.ProofSignature...)
	return in
}

func (r *Runtime) refreshAuthority(ctx context.Context) error {
	return r.refreshAuthorityMode(ctx, true)
}

// refreshAuthorityMode 对数据节点只允许显式调用确认新版本，后台只能刷新已确认版本。
func (r *Runtime) refreshAuthorityMode(ctx context.Context, allowWrite bool) error {
	if err := r.externalReadyRegistered(); err != nil {
		return err
	}
	if ctx == nil || r.managementProofSlot == nil {
		return auth.ErrAuthorityUnavailable
	}
	// 同步调用仍受refreshSlots限制；此槽让有限调用者等待同一用途的在途确认，
	// 避免后续proof覆盖尚在确认的安装。等待沿用原context预算，不增加重试或续TTL。
	select {
	case r.managementProofSlot <- struct{}{}:
		defer func() { <-r.managementProofSlot }()
	case <-ctx.Done():
		return ctx.Err()
	case <-r.externalCtx.Done():
		return ErrExternalSealed
	}
	gate := r.authGate.Load()
	if gate == nil {
		return auth.ErrAuthorityUnavailable
	}
	uids, err := r.authorityQueueUIDs()
	if err != nil {
		return err
	}
	dataOnly := localMetaReplica(r.options) == 0
	request, err := gate.BeginProof(uids)
	if err != nil {
		return err
	}
	defer gate.CancelProof(request)
	nonce := request.ID()
	claim := r.serviceClaim.Load()
	if claim == nil {
		return auth.ErrAuthorityUnavailable
	}
	control := raftplane.AuthorityRequest{Claim: *claim, Use: meta.AuthorityManagement, Instance: securityInstance(r), PublicKey: r.sessionSigner.PublicKey(), QueueUIDs: uids}
	proof, err := r.readAuthority(ctx, nonce, control)
	if err != nil {
		return err
	}
	snapshot, err := convertAuthSnapshot(proof.Value.AuthSnapshot)
	if err != nil {
		return err
	}
	if !proof.Value.Found || proof.Value.AuthSnapshot == nil {
		return auth.ErrAuthorityUnavailable
	}
	covered := dataOnly && r.dataInstallCoversAuthority(snapshot, proof.ReadIndex)
	if !allowWrite && !covered {
		// 必须先验证Meta已有安装确认，再触碰Gate，避免后台隐式接受新版本。
		return auth.ErrAuthorityUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if dataOnly && !covered {
		// 新版本必须重新取得持久安装确认，不能沿用旧版本的确认标志。
		r.authInstalled.Store(false)
	}
	gateProof := auth.AuthorityProof{Claim: *claim, Use: meta.AuthorityManagement, RequestID: nonce, ClusterUID: proof.ClusterUID, MetaGroupUID: proof.MetaGroupUID,
		ReplicaID: proof.ReplicaID, RunID: proof.RunID, ReadIndex: proof.ReadIndex, ObservedTerm: proof.ObservedTerm,
		CommitIndex: proof.CommitIndex, AppliedIndex: proof.AppliedIndex, Snapshot: snapshot}
	receipt, err := gate.Install(request, gateProof)
	if err != nil {
		return err
	}
	r.rememberAuthorityProjection(snapshot, proof.ReadIndex)
	if covered {
		// 此次仅更新有界内存proof，不签发新安装回执或提交Meta。
		r.authInstalled.Store(true)
		return nil
	}
	receipt, err = r.sessionSigner.SignInstall(receipt)
	if err != nil {
		return err
	}
	if hook := securityTestHooks.AfterGateInstallBeforeAck; hook != nil {
		hook(receipt.SecurityEpoch, receipt.SecurityDigest)
	}
	if err := r.recordInstall(ctx, receipt); err != nil {
		return err
	}
	r.authInstalled.Store(true)
	return nil
}

// dataInstallCoversAuthority 仅认可本机同一boot和公钥已确认的空资源安全版本。
func (r *Runtime) dataInstallCoversAuthority(snapshot auth.Snapshot, readIndex uint64) bool {
	if r.sessionSigner == nil || snapshot.ClusterUID != r.options.ClusterUID || snapshot.Instance.ClusterUID != r.options.ClusterUID || snapshot.Instance.ID != securityInstance(r) || snapshot.Instance.PublicKey != r.sessionSigner.PublicKey() || snapshot.Instance.Stop != nil || snapshot.Instance.Installation(snapshot.Use) == nil {
		return false
	}
	installed := snapshot.Instance.Installation(snapshot.Use)
	if snapshot.Use == meta.AuthorityData && (snapshot.DataGrant == nil || installed.ReadIndex < snapshot.DataGrant.Position.Index) {
		return false
	}
	return meta.VerifyServiceInstallReceipt(*installed) == nil && installed.Use == snapshot.Use && installed.Claim == snapshot.Claim && installed.ClusterUID == r.options.ClusterUID && installed.Instance == securityInstance(r) && installed.PublicKey == r.sessionSigner.PublicKey() && installed.SecurityEpoch == snapshot.Security.Epoch && installed.SecurityDigest == snapshot.Security.Digest && installed.ReadIndex <= readIndex
}

func (r *Runtime) externalReadyRegistered() error {
	if r == nil || r.sessionSigner == nil || r.externalSealed.Load() {
		return ErrExternalSealed
	}
	if r.authGate.Load() == nil {
		return ErrExternalSealed
	}
	if !r.registered.Load() {
		return ErrExternalNotReady
	}
	return nil
}

func (r *Runtime) readAuthority(ctx context.Context, nonce [16]byte, request raftplane.AuthorityRequest) (metaraft.ReadProof, error) {
	if localMetaReplica(r.options) == 0 {
		response, err := r.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlAuthority, Nonce: nonce, Authority: &request})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		if response.Proof == nil || response.BootID == ([16]byte{}) || response.Nonce != nonce {
			return metaraft.ReadProof{}, errors.New("数据节点AUTHORITY响应缺少绑定的ReadProof")
		}
		if response.Proof.Value.AuthSnapshot == nil || !response.Proof.Value.AuthSnapshot.Security.Initialized {
			return metaraft.ReadProof{}, fmt.Errorf("集群安全状态尚未初始化: %w", auth.ErrAuthorityUnavailable)
		}
		query := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: request.Claim, Use: request.Use, Instance: request.Instance, PublicKey: request.PublicKey, QueueUIDs: request.QueueUIDs}}
		// 此处只校验共享scope，不能把无Meta的本机伪装为Meta replica。
		scope := metastore.Identity{ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID}
		return validateReadProof(*response.Proof, nonce, scope, query)
	}
	status := r.MetaStatus()
	if !status.Enabled || !status.Ready || status.LeaderID == 0 || status.RunID == ([16]byte{}) {
		return metaraft.ReadProof{}, metaraft.ErrNotLeader
	}
	if status.Leader && r.peerForReplica(status.LeaderID) == string(r.options.NodeUID) {
		query := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: request.Claim, Use: request.Use, Instance: request.Instance, PublicKey: request.PublicKey, QueueUIDs: request.QueueUIDs}}
		proof, err := r.meta.Load().ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: nonce, Query: query})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		return validateReadProof(proof, nonce, r.options.MetaIdentity(), query)
	}
	target := r.peerForReplica(status.LeaderID)
	header, err := r.controlHeader(target, nonce)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	response, err := r.client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlAuthority, Nonce: nonce, Authority: &request})
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if response.Proof == nil || response.BootID == ([16]byte{}) || response.Nonce != nonce {
		return metaraft.ReadProof{}, errors.New("AUTHORITY 响应缺少绑定的ReadProof")
	}
	proof, err := validateReadProof(*response.Proof, nonce, r.options.MetaIdentity(), metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: request.Claim, Use: request.Use, Instance: request.Instance, PublicKey: request.PublicKey, QueueUIDs: request.QueueUIDs}})
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	if proof.ReplicaID != status.LeaderID {
		return metaraft.ReadProof{}, errors.New("AUTHORITY proof不是当前Meta leader")
	}
	return proof, nil
}

func convertAuthSnapshot(in *metastore.AuthSnapshot) (auth.Snapshot, error) {
	if in == nil {
		return auth.Snapshot{}, auth.ErrAuthorityUnavailable
	}
	if err := in.Validate(); err != nil {
		return auth.Snapshot{}, err
	}
	out := auth.Snapshot{Claim: in.Claim, Use: in.Use, ClusterUID: in.ClusterUID, Security: in.Security, Credentials: in.Credentials, Roles: in.Roles, Instance: in.Instance, ServiceSession: in.ServiceSession, DataGrant: in.DataGrant, Resources: make([]auth.AuthResource, len(in.Resources))}
	for i, r := range in.Resources {
		mapped := auth.AuthResource{QueueUID: r.QueueUID, Found: r.Found, LifecycleEpoch: r.LifecycleEpoch, Mode: r.Mode, Tombstone: r.Tombstone, OwnerGroups: append([]queue.OwnerGroupUID(nil), r.OwnerGroups...), Bindings: make([]auth.OwnerBinding, len(r.Bindings))}
		for j, b := range r.Bindings {
			mapped.Bindings[j] = auth.OwnerBinding{PartitionUID: b.PartitionUID, OwnerGroupUID: b.OwnerGroupUID}
		}
		out.Resources[i] = mapped
	}
	return out.Clone(), nil
}

func (r *Runtime) recordInstall(ctx context.Context, receipt meta.ServiceInstallReceipt) error {
	if localMetaReplica(r.options) == 0 {
		return r.recordDataInstall(ctx, receipt)
	}
	local, err := r.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryPendingEnforcements})
	if err != nil {
		return err
	}
	if !local.Value.Found || len(local.Value.PendingEnforcements) > 64 {
		return errors.New("pending enforcement枚举不完整")
	}
	r.prunePendingInstallCommands(local.Value.PendingEnforcements)
	needsAck := false
	for _, record := range local.Value.PendingEnforcements {
		if err := record.Validate(); err != nil {
			return err
		}
		for _, target := range record.Targets {
			if target.Instance != receipt.Instance || !target.Requires(receipt.Use) || target.Installation(receipt.Use) != nil || target.Stopped != nil {
				continue
			}
			if receipt.SecurityEpoch < record.SecurityEpoch || receipt.ReadIndex < record.CommitPosition.Index || receipt.SecurityEpoch == record.SecurityEpoch && receipt.SecurityDigest != record.SecurityDigest {
				continue
			}
			needsAck = true
		}
	}
	r.rememberInstallReceipt(receipt)
	cacheKey := installReceiptCacheKey(receipt)
	if !needsAck {
		r.resourceMu.Lock()
		delete(r.pendingInstallCommands, cacheKey)
		r.resourceMu.Unlock()
		return nil
	}
	r.resourceMu.Lock()
	cmd, ok := r.pendingInstallCommands[cacheKey]
	commandKey := cacheKey
	if !ok {
		for key, cached := range r.pendingInstallCommands {
			if cached.RecordServiceInstall.Receipt.Use == receipt.Use && installReceiptCoversPending(cached.RecordServiceInstall.Receipt, local.Value.PendingEnforcements, receipt.Instance) {
				cmd, ok = cached.Clone(), true
				commandKey = key
				break
			}
		}
	}
	if !ok {
		if len(r.pendingInstallCommands) >= maxPendingInstallCommands {
			r.resourceMu.Unlock()
			return auth.ErrResourceLimit
		}
		cmd = meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID,
			Admin:                securityAdmin("service-install", receipt.Instance, fmt.Sprintf("安装 epoch %d", receipt.SecurityEpoch)),
			RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: receipt.Clone()}}
		cmd.Admin.ActionID = serviceInstallActionID(receipt.Instance, receipt)
		if err := validateCachedSecurityCommand(cmd); err != nil {
			r.resourceMu.Unlock()
			return err
		}
		r.pendingInstallCommands[cacheKey] = cmd.Clone()
	}
	r.resourceMu.Unlock()
	cachedReceipt := cmd.RecordServiceInstall.Receipt
	result, err := r.proposeTypedControl(ctx, raftplane.ControlRecordServiceInstall, raftplane.ControlRequest{Nonce: cachedReceipt.Nonce, Install: cmd.RecordServiceInstall})
	if err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		r.resourceMu.Lock()
		delete(r.pendingInstallCommands, commandKey)
		r.resourceMu.Unlock()
		return fmt.Errorf("服务安装回执被Meta拒绝: %s", result.Code)
	}
	if hook := securityTestHooks.AfterInstallAck; hook != nil {
		hook(cachedReceipt.Clone())
	}
	r.resourceMu.Lock()
	delete(r.pendingInstallCommands, commandKey)
	r.resourceMu.Unlock()
	return nil
}

// recordDataInstall 固定保留首次签名原命令，失败后只允许显式确认同一份回执。
func (r *Runtime) recordDataInstall(ctx context.Context, receipt meta.ServiceInstallReceipt) error {
	if r.externalSealed.Load() || r.closing.Load() {
		return ErrExternalSealed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.resourceMu.Lock()
	command, found := r.pendingInstallCommands[dataFirstInstallKey]
	if !found {
		if len(r.pendingInstallCommands) >= maxPendingInstallCommands {
			r.resourceMu.Unlock()
			return auth.ErrResourceLimit
		}
		command = meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID,
			Admin:                securityAdmin("service-install", receipt.Instance, fmt.Sprintf("安装 epoch %d", receipt.SecurityEpoch)),
			RecordServiceInstall: &meta.RecordServiceInstallInput{Receipt: receipt.Clone()}}
		command.Admin.ActionID = serviceInstallActionID(receipt.Instance, receipt)
		if err := validateCachedSecurityCommand(command); err != nil {
			r.resourceMu.Unlock()
			return err
		}
		r.pendingInstallCommands[dataFirstInstallKey] = command.Clone()
	}
	command = command.Clone()
	r.resourceMu.Unlock()
	if command.RecordServiceInstall == nil {
		return errors.New("数据节点待确认安装命令缺少原始回执")
	}
	cachedReceipt := command.RecordServiceInstall.Receipt
	result, err := r.proposeTypedControl(ctx, raftplane.ControlRecordServiceInstall, raftplane.ControlRequest{Nonce: cachedReceipt.Nonce, Install: command.RecordServiceInstall})
	if err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		return fmt.Errorf("数据节点服务安装回执被Meta拒绝: %s", result.Code)
	}
	r.rememberInstallReceipt(cachedReceipt)
	if hook := securityTestHooks.AfterInstallAck; hook != nil {
		hook(cachedReceipt.Clone())
	}
	r.resourceMu.Lock()
	delete(r.pendingInstallCommands, dataFirstInstallKey)
	r.resourceMu.Unlock()
	return nil
}

func (r *Runtime) rememberInstallReceipt(receipt meta.ServiceInstallReceipt) {
	if receipt.Use != meta.AuthorityManagement && receipt.Use != meta.AuthorityData {
		return
	}
	r.resourceMu.Lock()
	key := fmt.Sprintf("%d", receipt.Use)
	previous, found := r.installAcks[key]
	if !found || receipt.SecurityEpoch >= previous.SecurityEpoch && receipt.ReadIndex >= previous.ReadIndex && (receipt.SecurityEpoch != previous.SecurityEpoch || receipt.SecurityDigest == previous.SecurityDigest) && (receipt.SecurityEpoch > previous.SecurityEpoch || receipt.ReadIndex > previous.ReadIndex) {
		r.installAcks[key] = receipt.Clone()
	}
	r.resourceMu.Unlock()
}

func installReceiptCacheKey(receipt meta.ServiceInstallReceipt) string {
	return fmt.Sprintf("%d:%d:%x:%d", receipt.Use, receipt.SecurityEpoch, receipt.SecurityDigest, receipt.ReadIndex)
}

func serviceInstallActionID(instance meta.ServiceInstanceID, receipt meta.ServiceInstallReceipt) meta.ActionID {
	return securityAction("service-install", instance, fmt.Sprintf("%d", receipt.Use), fmt.Sprintf("%d", receipt.SecurityEpoch), fmt.Sprintf("%x", receipt.SecurityDigest), fmt.Sprintf("%d", receipt.ReadIndex))
}

func installReceiptCoversPending(receipt meta.ServiceInstallReceipt, records []meta.EnforcementRecord, instance meta.ServiceInstanceID) bool {
	covered := false
	for _, record := range records {
		for _, target := range record.Targets {
			if target.Instance != instance || !target.Requires(receipt.Use) || target.Installation(receipt.Use) != nil || target.Stopped != nil {
				continue
			}
			covered = true
			if receipt.SecurityEpoch < record.SecurityEpoch || receipt.ReadIndex < record.CommitPosition.Index || receipt.SecurityEpoch == record.SecurityEpoch && receipt.SecurityDigest != record.SecurityDigest {
				return false
			}
		}
	}
	return covered
}

func (r *Runtime) prunePendingInstallCommands(records []meta.EnforcementRecord) {
	r.resourceMu.Lock()
	defer r.resourceMu.Unlock()
	instance := securityInstance(r)
	for key, command := range r.pendingInstallCommands {
		if command.RecordServiceInstall == nil || !installReceiptNeeded(command.RecordServiceInstall.Receipt, records, instance) {
			delete(r.pendingInstallCommands, key)
		}
	}
}

func installReceiptNeeded(receipt meta.ServiceInstallReceipt, records []meta.EnforcementRecord, instance meta.ServiceInstanceID) bool {
	for _, record := range records {
		for _, target := range record.Targets {
			if target.Instance == instance && target.Requires(receipt.Use) && target.Installation(receipt.Use) == nil && target.Stopped == nil && receipt.SecurityEpoch >= record.SecurityEpoch && receipt.ReadIndex >= record.CommitPosition.Index && (receipt.SecurityEpoch != record.SecurityEpoch || receipt.SecurityDigest == record.SecurityDigest) {
				return true
			}
		}
	}
	return false
}

func validateCachedSecurityCommand(command meta.Command) error {
	encoded, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if len(encoded) == 0 || len(encoded) > maxCachedSecurityCommand {
		return auth.ErrResourceLimit
	}
	return nil
}

// StopExternalService永久封口外部服务，真实join所有已接纳外部请求后才签发停服证明。
func (r *Runtime) StopExternalService(ctx context.Context) error {
	if r == nil {
		return nil
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	receipt, err := r.sealExternalAndJoin(ctx)
	if err != nil {
		return err
	}
	if receipt.Instance == (meta.ServiceInstanceID{}) {
		return nil
	}
	command := meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID,
		Admin: securityAdmin("service-stop", receipt.Instance, "服务永久停服"), RecordServiceStop: &meta.RecordServiceStopInput{Receipt: receipt}}
	command.Admin.ActionID = securityAction("service-stop", receipt.Instance, fmt.Sprintf("%x", receipt.Nonce))
	result, err := r.proposeTypedControl(ctx, raftplane.ControlRecordServiceStop, raftplane.ControlRequest{Nonce: receipt.Nonce, Stop: command.RecordServiceStop})
	if err != nil {
		return err
	}
	if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
		return fmt.Errorf("停服回执被Meta拒绝: %s", result.Code)
	}
	return nil
}

// sealExternalAndJoin关闭本地接纳并返回可选的签名停服证明，但不依赖Meta可用。
func (r *Runtime) sealExternalAndJoin(ctx context.Context) (meta.ServiceStopReceipt, error) {
	if r == nil {
		return meta.ServiceStopReceipt{}, nil
	}
	if ctx == nil {
		return meta.ServiceStopReceipt{}, errors.New("外部服务封口context不能为空")
	}
	r.externalMu.Lock()
	if !r.externalSealed.Swap(true) && r.externalCancel != nil {
		// Gate.Seal先原子禁止新授权接纳；外部context在Seal返回后取消。
	}
	r.externalMu.Unlock()
	if err := r.closeAuthorityGates(ctx); err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	if !r.registered.Load() {
		if r.externalCancel != nil {
			r.externalCancel()
		}
		if r.serviceDone != nil {
			select {
			case <-r.serviceDone:
			case <-ctx.Done():
				return meta.ServiceStopReceipt{}, ctx.Err()
			}
		}
		return meta.ServiceStopReceipt{}, nil
	}
	var unsigned meta.ServiceStopReceipt
	var sealErr error
	gate := r.authGate.Load()
	if gate == nil {
		sealErr = ErrExternalNotReady
	} else {
		unsigned, sealErr = gate.Seal(ctx)
	}
	if r.externalCancel != nil {
		r.externalCancel()
	}
	if r.serviceDone != nil {
		select {
		case <-r.serviceDone:
		case <-ctx.Done():
			return meta.ServiceStopReceipt{}, ctx.Err()
		}
	}
	r.externalJoinOnce.Do(func() { go func() { r.externalWG.Wait(); close(r.externalJoined) }() })
	select {
	case <-r.externalJoined:
	case <-ctx.Done():
		return meta.ServiceStopReceipt{}, ctx.Err()
	}
	if sealErr != nil {
		return meta.ServiceStopReceipt{}, sealErr
	}
	if hook := securityTestHooks.AfterExternalSealJoinBeforeStopSign; hook != nil {
		hook(securityInstance(r))
	}
	receipt, err := r.sessionSigner.SignStop(unsigned)
	if err != nil {
		return meta.ServiceStopReceipt{}, err
	}
	return receipt, nil
}

func (r *Runtime) proposeMetaResult(ctx context.Context, command meta.Command) (meta.Result, error) {
	runner := r.meta.Load()
	if runner == nil {
		return meta.Result{}, metaraft.ErrClosed
	}
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		return meta.Result{}, err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return meta.Result{}, metaraft.ErrClosed
		}
		if outcome.Err != nil {
			return meta.Result{}, outcome.Err
		}
		return outcome.Result, nil
	case <-ctx.Done():
		return meta.Result{}, ctx.Err()
	}
}

func securityAdmin(operation string, instance meta.ServiceInstanceID, reason string) *meta.AdminContext {
	return &meta.AdminContext{ActionID: securityAction(operation, instance), Principal: "system:service-instance", Reason: reason, RequestID: fmt.Sprintf("%x", instance.BootID), Source: "node"}
}
