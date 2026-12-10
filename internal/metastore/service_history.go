package metastore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/meta"
	bolt "go.etcd.io/bbolt"
)

// ServiceHistoryCursor 是服务历史的完整逻辑定位点。
type ServiceHistoryCursor struct {
	NodeUID meta.NodeUID
	Epoch   uint64
	BootID  [16]byte
}

// ServiceHistoryPage 是一页脱离读事务的历史记录及可选续页位置。
type ServiceHistoryPage struct {
	Records []meta.ServiceInstanceRecord
	Next    *ServiceHistoryCursor
}

// ReadServiceHistory 按完整实例身份读取已登记服务的有界历史页。
// 每次调用在一个本地只读快照中完成；跨调用的新记录可能出现在已越过的逻辑位置。
// 此接口用于历史浏览，不返回授权证明，也不能用一页或跨页拼接结果裁决安全闭包。
func (s *StateStore) ReadServiceHistory(ctx context.Context, after *ServiceHistoryCursor, limit uint32) (ServiceHistoryPage, error) {
	return s.readServiceHistory(ctx, after, limit, 1<<20)
}

// readServiceHistory 的预算参数供同包边界测试精确控制。
func (s *StateStore) readServiceHistory(ctx context.Context, after *ServiceHistoryCursor, limit uint32, budget uint32) (ServiceHistoryPage, error) {
	if ctx == nil || limit == 0 || limit > 256 || budget == 0 {
		return ServiceHistoryPage{}, stateFault(FaultApply, errors.New("历史分页参数无效"))
	}
	if after != nil {
		frozen := *after
		after = &frozen
		id := meta.ServiceInstanceID{NodeUID: after.NodeUID, ServiceEpoch: after.Epoch, BootID: after.BootID}
		if id.Validate() != nil {
			return ServiceHistoryPage{}, stateFault(FaultApply, errors.New("历史游标身份无效"))
		}
	}
	if err := ctx.Err(); err != nil {
		return ServiceHistoryPage{}, err
	}
	if s == nil {
		return ServiceHistoryPage{}, stateFault(FaultStopped, errors.New("状态存储未打开"))
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil || s.dbClosed {
		return ServiceHistoryPage{}, stateFault(FaultStopped, errors.New("状态存储已关闭"))
	}
	if s.hook != nil {
		if err := s.hook(BeforeReadQuery); err != nil {
			return ServiceHistoryPage{}, stateFault(FaultApply, err)
		}
	}
	var page ServiceHistoryPage
	err := s.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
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
		if logical == (meta.StateMeta{}) {
			if key, _ := tx.Bucket(bucketServices).Cursor().First(); key != nil {
				return stateFault(FaultCorrupt, errors.New("Genesis前服务历史非空"))
			}
			return nil
		}
		if logical.AppliedPosition.Index != header.AppliedIndex || logical.AppliedPosition.Ordinal != 0 || logical.ClusterUID != s.identity.ClusterUID || logical.MetaGroupUID != s.identity.MetaGroupUID {
			return stateFault(FaultCorrupt, errors.New("历史分页logical与store或本地scope不一致"))
		}
		b := tx.Bucket(bucketServices)
		if b == nil {
			return stateFault(FaultCorrupt, errors.New("服务历史bucket缺失"))
		}
		// 固定分区只覆盖合法的1..128字节NodeUID，先验证边界库存，防止漏掉非法长度/版本库存。
		c := b.Cursor()
		firstKey, firstValue := c.First()
		if firstKey != nil {
			if err := validateServiceHistoryKey(firstKey, firstValue); err != nil {
				return historyFault(err)
			}
		}
		lastKey, lastValue := c.Last()
		if lastKey != nil {
			if err := validateServiceHistoryKey(lastKey, lastValue); err != nil {
				return historyFault(err)
			}
		}

		frontiers := make([]serviceHistoryFrontier, 0, 128)
		for n := 1; n <= 128; n++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			prefix := []byte{1, byte(n >> 8), byte(n)}
			seek := prefix
			exclusiveSeek := false
			if after != nil {
				node := []byte(after.NodeUID)
				switch {
				case n == len(node):
					seek = serviceKey(meta.ServiceInstanceID{NodeUID: after.NodeUID, ServiceEpoch: after.Epoch, BootID: after.BootID})
				case n > len(node):
					seek = append(append([]byte(nil), prefix...), node...)
				default:
					seek = append(append([]byte(nil), prefix...), node[:n]...)
					seek = append(seek, bytes.Repeat([]byte{0xff}, 24)...)
					exclusiveSeek = true
				}
			}
			fc := b.Cursor()
			k, v := fc.Seek(seek)
			if after != nil && (n == len([]byte(after.NodeUID)) || exclusiveSeek) && k != nil && bytes.Equal(k, seek) {
				k, v = fc.Next()
			}
			if k == nil || !bytes.HasPrefix(k, prefix) {
				continue
			}
			frontier, err := makeServiceHistoryFrontier(fc, prefix, k, v)
			if err != nil {
				return historyFault(err)
			}
			frontiers = append(frontiers, frontier)
		}
		base, err := json.Marshal(ServiceHistoryPage{Records: []meta.ServiceInstanceRecord{}, Next: nil})
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		page = ServiceHistoryPage{Records: make([]meta.ServiceInstanceRecord, 0, limit)}
		used := len(base)
		for uint32(len(page.Records)) < limit && len(frontiers) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			minimum := 0
			for i := 1; i < len(frontiers); i++ {
				if serviceLess(frontiers[i].id, frontiers[minimum].id) {
					minimum = i
				}
			}
			f := frontiers[minimum]
			id := f.id
			// 探看后继只用于计算本页Next；未返回的对象由最后已返回的逻辑游标继续读取。
			next, err := advanceServiceHistoryFrontier(f)
			if err != nil {
				return historyFault(err)
			}
			if next == nil {
				frontiers[minimum] = frontiers[len(frontiers)-1]
				frontiers = frontiers[:len(frontiers)-1]
			} else {
				frontiers[minimum] = *next
			}
			hasMore := len(frontiers) > 0
			var record meta.ServiceInstanceRecord
			if err := decodeState(f.raw, &record); err != nil {
				return historyFault(err)
			}
			if record.ID != id || record.Validate() != nil || record.ClusterUID != logical.ClusterUID || record.RegisteredPosition.Index > logical.AppliedPosition.Index || record.RegisteredPosition.Ordinal != 0 || !historyReceiptScopeValid(record, logical) {
				return stateFault(FaultCorrupt, errors.New("服务历史记录身份、scope或applied位置无效"))
			}
			extra := len(f.raw)
			if len(page.Records) > 0 {
				extra++
			}
			if hasMore {
				cursorJSON, e := json.Marshal(ServiceHistoryCursor{NodeUID: id.NodeUID, Epoch: id.ServiceEpoch, BootID: id.BootID})
				if e != nil {
					return stateFault(FaultCorrupt, e)
				}
				extra += len(cursorJSON) - 4 // 替换 Next:null。
			}
			if used+extra > int(budget) {
				if len(page.Records) == 0 {
					return stateFault(FaultResource, errors.New("单条服务历史记录超过页预算"))
				}
				break
			}
			used += len(f.raw)
			if len(page.Records) > 0 {
				used++
			}
			page.Records = append(page.Records, record.Clone())
			page.Next = nil
			if hasMore {
				page.Next = &ServiceHistoryCursor{NodeUID: id.NodeUID, Epoch: id.ServiceEpoch, BootID: id.BootID}
			}
		}
		encoded, err := json.Marshal(page)
		if err != nil {
			return stateFault(FaultCorrupt, err)
		}
		if len(encoded) > int(budget) {
			return stateFault(FaultResource, errors.New("服务历史页编码超过预算"))
		}
		return ctx.Err()
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return ServiceHistoryPage{}, err
		}
		return ServiceHistoryPage{}, translateBoltError(err)
	}
	return page, nil
}

type serviceHistoryFrontier struct {
	cursor           *bolt.Cursor
	prefix, key, raw []byte
	id               meta.ServiceInstanceID
}

func historyFault(err error) error {
	if errors.Is(err, errServiceHistoryResource) {
		return stateFault(FaultResource, err)
	}
	return stateFault(FaultCorrupt, err)
}

var errServiceHistoryResource = errors.New("service history resource limit")

func validateServiceHistoryKey(key, value []byte) error {
	if value == nil {
		return errors.New("服务历史含嵌套bucket")
	}
	if len(value) > 1<<20 {
		return fmt.Errorf("%w: 单条服务历史值超限", errServiceHistoryResource)
	}
	if _, err := serviceKeyFromBytes(key); err != nil {
		return err
	}
	return nil
}

func makeServiceHistoryFrontier(c *bolt.Cursor, prefix, key, value []byte) (serviceHistoryFrontier, error) {
	if !bytes.HasPrefix(key, prefix) {
		return serviceHistoryFrontier{}, errors.New("服务历史分区越界")
	}
	if err := validateServiceHistoryKey(key, value); err != nil {
		return serviceHistoryFrontier{}, err
	}
	id, err := serviceKeyFromBytes(key)
	if err != nil {
		return serviceHistoryFrontier{}, err
	}
	return serviceHistoryFrontier{cursor: c, prefix: append([]byte(nil), prefix...), key: append([]byte(nil), key...), raw: value, id: id}, nil
}

func historyReceiptScopeValid(r meta.ServiceInstanceRecord, logical meta.StateMeta) bool {
	for _, install := range []*meta.ServiceInstallReceipt{r.ManagementInstall, r.DataInstall} {
		if install == nil {
			continue
		}
		c := install.Claim
		if c.ClusterUID != logical.ClusterUID || c.MetaGroupUID != logical.MetaGroupUID || c.Instance != r.ID || c.PublicKey != r.PublicKey || c.Position.Index > r.RegisteredPosition.Index || c.Position.Index > logical.AppliedPosition.Index || install.ReadIndex > logical.AppliedPosition.Index || install.AppliedIndex > logical.AppliedPosition.Index || install.CommitIndex > logical.AppliedPosition.Index {
			return false
		}
	}
	if r.Stop != nil {
		c := r.Stop.Claim
		if c.ClusterUID != logical.ClusterUID || c.MetaGroupUID != logical.MetaGroupUID || c.Instance != r.ID || c.PublicKey != r.PublicKey || c.Position.Index > r.RegisteredPosition.Index || c.Position.Index > logical.AppliedPosition.Index || r.Stop.ReadIndex > logical.AppliedPosition.Index {
			return false
		}
	}
	return true
}

// validateExecutionOriginAtAuditRaw按原始审计位置验证来源；正常拒绝通过ResultCode返回，损坏历史通过error返回。
// 实现由完整服务生命周期阶段的历史审计重放接入。
func validateExecutionOriginAtAuditRaw(tx *bolt.Tx, logical meta.StateMeta, audit meta.AuditRecord) (meta.ResultCode, error) {
	o := audit.ExecutionOrigin
	if o == nil || o.Class != meta.ExecutionPublic || o.SystemOperation != "" || o.Claim == nil || o.Claim.Validate() != nil || o.Claim.ClusterUID != logical.ClusterUID || o.Claim.MetaGroupUID != logical.MetaGroupUID || !metaPublicExecutionKind(audit.Kind) {
		return meta.CodeInvalidState, nil
	}
	claim := *o.Claim
	if claim.Position.Compare(audit.Position) >= 0 {
		return meta.CodeStaleFence, nil
	}
	seq, err := lifecycleAuditSequence(tx, logical, claim.ActionID, meta.CmdBeginServiceTakeover)
	if err != nil {
		return "", err
	}
	c := tx.Bucket(bucketAudits).Cursor()
	key, err := encodeAuditSequence(seq)
	if err != nil {
		return "", err
	}
	endKey, err := encodeAuditSequence(audit.Sequence)
	if err != nil {
		return "", err
	}
	registered, current := false, false
	for k, raw := c.Seek(key); k != nil && bytes.Compare(k, endKey) < 0; k, raw = c.Next() {
		if raw == nil || len(raw) > 8<<20 {
			return "", errors.New("来源历史审计超过预算或含嵌套bucket")
		}
		var prior meta.AuditRecord
		if err := decodeState(raw, &prior); err != nil {
			return "", err
		}
		wantKey, e := encodeAuditSequence(prior.Sequence)
		if e != nil || !bytes.Equal(k, wantKey) || prior.Sequence != seq {
			return "", errors.New("来源历史审计序列不连续")
		}
		seq++
		if err := validateAuditRecord(prior, logical); err != nil {
			return "", err
		}
		if prior.Kind == meta.CmdBeginServiceTakeover && prior.Result.Code == meta.CodeApplied && prior.AfterServiceSession != nil && prior.AfterServiceSession.Instance.NodeUID == claim.Instance.NodeUID {
			session := prior.AfterServiceSession
			issued := meta.ServiceClaim{ClusterUID: session.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: session.Instance, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}
			if issued.Position == claim.Position {
				current = issued == claim
			} else if issued.Position.Compare(claim.Position) > 0 {
				current = false
			}
		}
		if prior.Kind == meta.CmdRegisterService && prior.Result.Code == meta.CodeApplied && prior.ServiceRequest != nil {
			cmd, e := prior.ServiceControlCommand(logical.ClusterUID, logical.MetaGroupUID)
			if e != nil {
				return "", e
			}
			in := cmd.RegisterService
			if in != nil && in.Claim == claim && prior.Position.Compare(audit.Position) < 0 {
				registered = true
			}
		}
		if prior.Kind == meta.CmdRecordServiceStop && prior.Result.Code == meta.CodeApplied && prior.ServiceRequest != nil {
			cmd, e := prior.ServiceControlCommand(logical.ClusterUID, logical.MetaGroupUID)
			if e != nil {
				return "", e
			}
			if stop := cmd.RecordServiceStop; stop != nil && stop.Receipt.Claim == claim && prior.Position.Compare(audit.Position) < 0 {
				return meta.CodeStaleFence, nil
			}
		}
	}
	if !current || !registered {
		return meta.CodeStaleFence, nil
	}
	return meta.CodeApplied, nil
}

func metaPublicExecutionKind(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdCreateQueue, meta.CmdUpdateQueuePolicy, meta.CmdUpdateQueuePolicyRollout, meta.CmdCreateCredential, meta.CmdRevokeCredential, meta.CmdReplaceCredentialRoles, meta.CmdUpsertRole, meta.CmdBeginReplicaReplacement, meta.CmdEnrollDataNode:
		return true
	default:
		return false
	}
}

func metaCoordinatorExecutionKind(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdGenesis, meta.CmdRegisterNode, meta.CmdUpdateNodeEndpoints, meta.CmdActivateNode, meta.CmdBeginQueueCreation, meta.CmdRecordReplicaReady, meta.CmdActivateQueueCreation, meta.CmdEnableControlCatalog, meta.CmdBootstrapSecurity:
		return true
	default:
		return false
	}
}

func metaServiceControlExecutionKind(kind meta.CommandKind) bool {
	switch kind {
	case meta.CmdBeginServiceTakeover, meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop, meta.CmdRecordPolicyObservation, meta.CmdGrantServiceData:
		return true
	default:
		return false
	}
}

type executionOriginHistoryNode struct {
	claim      meta.ServiceClaim
	claimed    bool
	registered bool
	stopped    bool
}

type executionOriginHistoryState struct {
	cluster meta.ClusterUID
	group   meta.MetaGroupUID
	nodes   map[meta.NodeUID]executionOriginHistoryNode
}

func newExecutionOriginHistoryState(logical meta.StateMeta) *executionOriginHistoryState {
	return &executionOriginHistoryState{cluster: logical.ClusterUID, group: logical.MetaGroupUID, nodes: make(map[meta.NodeUID]executionOriginHistoryNode)}
}

func (s *executionOriginHistoryState) Step(audit meta.AuditRecord) (meta.ResultCode, error) {
	if s == nil || s.nodes == nil {
		return "", errors.New("execution origin历史状态未初始化")
	}
	code := meta.CodeApplied
	if origin := audit.ExecutionOrigin; origin != nil {
		switch origin.Class {
		case meta.ExecutionPublic:
			if !metaPublicExecutionKind(audit.Kind) || origin.SystemOperation != "" || origin.Claim == nil || origin.Claim.Validate() != nil || origin.Claim.ClusterUID != s.cluster || origin.Claim.MetaGroupUID != s.group {
				code = meta.CodeInvalidState
			} else {
				claim := *origin.Claim
				node, found := s.nodes[claim.Instance.NodeUID]
				if !found || !node.claimed || !node.registered || node.stopped || node.claim != claim || claim.Position.Compare(audit.Position) >= 0 {
					code = meta.CodeStaleFence
				}
			}
		case meta.ExecutionCoordinator:
			if origin.Claim != nil || origin.SystemOperation != string(audit.Kind) || !metaCoordinatorExecutionKind(audit.Kind) {
				code = meta.CodeInvalidState
			}
		case meta.ExecutionServiceControl:
			if origin.Claim != nil || origin.SystemOperation != string(audit.Kind) || !metaServiceControlExecutionKind(audit.Kind) {
				code = meta.CodeInvalidState
			}
		default:
			code = meta.CodeInvalidState
		}
	}
	// 先裁决当前审计的来源，再推进其服务事实，避免来源看见本审计或未来事实。
	switch {
	case audit.Kind == meta.CmdBeginServiceTakeover && audit.Result.Code == meta.CodeApplied && audit.AfterServiceSession != nil:
		session := audit.AfterServiceSession
		claim := meta.ServiceClaim{ClusterUID: session.ClusterUID, MetaGroupUID: s.group, Instance: session.Instance, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}
		if claim.Validate() != nil || claim.Position != audit.Position {
			return code, errors.New("成功claim审计无法构造完整历史claim")
		}
		s.nodes[claim.Instance.NodeUID] = executionOriginHistoryNode{claim: claim, claimed: true}
	case audit.Kind == meta.CmdRegisterService && audit.Result.Code == meta.CodeApplied:
		if audit.ServiceRequest == nil {
			return code, errors.New("成功登记审计缺原始请求")
		}
		command, err := audit.ServiceControlCommand(audit.ServiceRequest.ClusterUID, audit.ServiceRequest.MetaGroupUID)
		if err != nil || command.RegisterService == nil {
			return code, errors.Join(errors.New("成功登记审计原请求损坏"), err)
		}
		claim := command.RegisterService.Claim
		node := s.nodes[claim.Instance.NodeUID]
		if node.claimed && node.claim == claim && claim.Position.Compare(audit.Position) < 0 {
			node.registered = true
			s.nodes[claim.Instance.NodeUID] = node
		}
	case audit.Kind == meta.CmdRecordServiceStop && audit.Result.Code == meta.CodeApplied:
		if audit.ServiceRequest == nil {
			return code, errors.New("成功Stop审计缺原始请求")
		}
		command, err := audit.ServiceControlCommand(audit.ServiceRequest.ClusterUID, audit.ServiceRequest.MetaGroupUID)
		if err != nil || command.RecordServiceStop == nil {
			return code, errors.Join(errors.New("成功Stop审计原请求损坏"), err)
		}
		claim := command.RecordServiceStop.Receipt.Claim
		node := s.nodes[claim.Instance.NodeUID]
		if node.claimed && node.claim == claim && audit.Position.Compare(claim.Position) > 0 {
			node.stopped = true
			s.nodes[claim.Instance.NodeUID] = node
		}
	}
	return code, nil
}

func advanceServiceHistoryFrontier(f serviceHistoryFrontier) (*serviceHistoryFrontier, error) {
	k, v := f.cursor.Seek(f.key)
	if k == nil || !bytes.Equal(k, f.key) {
		return nil, errors.New("服务历史游标位置丢失")
	}
	k, v = f.cursor.Next()
	if k == nil || !bytes.HasPrefix(k, f.prefix) {
		return nil, nil
	}
	next, err := makeServiceHistoryFrontier(f.cursor, f.prefix, k, v)
	if err != nil {
		return nil, err
	}
	return &next, nil
}
