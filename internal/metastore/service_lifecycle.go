package metastore

import (
	"bytes"
	"errors"
	"reflect"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func serviceLedgerKey(id meta.ServiceInstanceID) []byte     { return serviceKey(id) }
func serviceRetirementKey(id meta.ServiceInstanceID) []byte { return serviceKey(id) }

// validateServiceControlMutation 在实际事务视图上绑定完整原请求，拒绝包括正常拒绝在内的伪候选。
func validateServiceControlMutation(view *boltReadView, actual meta.MutationBatch) error {
	for _, audit := range actual.AuditWrites {
		switch audit.Kind {
		case meta.CmdRegisterService, meta.CmdRecordServiceInstall, meta.CmdRecordServiceStop, meta.CmdRecordPolicyObservation:
		default:
			continue
		}
		if len(actual.AuditWrites) != 1 {
			return errors.New("服务控制候选必须有唯一原请求审计")
		}
		command, err := audit.ServiceControlCommand(view.meta.ClusterUID, view.meta.MetaGroupUID)
		if err != nil {
			return err
		}
		// 成功候选先独立核对真实会话、登记、历史epoch或拓扑，不能仅信任归约器返回值相同。
		if audit.Result.Code == meta.CodeApplied {
			if err := validateAppliedServiceControlFacts(view, command, audit.Position); err != nil {
				return err
			}
		}
		expected, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: audit.Position})
		if err != nil || view.Error() != nil {
			return errors.Join(err, view.Error())
		}
		if !reflect.DeepEqual(expected, actual) {
			return errors.New("服务控制完整写集与原请求及真实事务事实不一致")
		}
	}
	return nil
}

func validateCurrentControlClaim(view *boltReadView, claim meta.ServiceClaim) error {
	if claim.Validate() != nil || claim.ClusterUID != view.meta.ClusterUID || claim.MetaGroupUID != view.meta.MetaGroupUID || claim.Position.Compare(view.meta.AppliedPosition) > 0 {
		return errors.New("服务控制claim域或位置无效")
	}
	head, found := view.ServiceSession(claim.Instance.NodeUID)
	if view.Error() != nil {
		return view.Error()
	}
	if !found || head.Instance != claim.Instance || head.PublicKey != claim.PublicKey || head.ClaimActionID != claim.ActionID || head.ClaimPosition != claim.Position {
		return errors.New("服务控制claim不是当前事务中的真实会话")
	}
	return nil
}

func validateAppliedServiceControlFacts(view *boltReadView, command meta.Command, at queue.Position) error {
	switch command.Kind {
	case meta.CmdRegisterService:
		in := command.RegisterService
		if err := meta.VerifyServiceRegistrationProof(view.meta.ClusterUID, *in); err != nil {
			return err
		}
		if err := validateCurrentControlClaim(view, in.Claim); err != nil {
			return err
		}
		node, found := view.Node(in.Instance.NodeUID)
		if !found || node.Validate() != nil || node.State != meta.NodeActive {
			return errors.New("登记主体必须是有效的当前ACTIVE节点")
		}
		if _, exists := view.ServiceInstance(in.Instance); exists {
			return errors.New("登记不能覆盖已有完整服务实例")
		}
	case meta.CmdRecordServiceInstall:
		r := command.RecordServiceInstall.Receipt
		if err := meta.VerifyServiceInstallReceipt(r); err != nil {
			return err
		}
		if err := validateCurrentControlClaim(view, r.Claim); err != nil {
			return err
		}
		old, found := view.ServiceInstance(r.Instance)
		if !found || old.Validate() != nil || old.ClusterUID != view.meta.ClusterUID || old.PublicKey != r.PublicKey || old.Stop != nil || r.ReadIndex < old.RegisteredPosition.Index || r.ReadIndex > at.Index || r.AppliedIndex > at.Index || r.CommitIndex > at.Index {
			return errors.New("安装原请求与未停服登记或实际提交位置不符")
		}
		security, initialized := view.Security()
		epoch, known := view.Epoch(r.SecurityEpoch)
		if !initialized || security.Validate() != nil || !known || epoch.Validate() != nil || r.SecurityEpoch > security.Epoch || epoch.Digest != r.SecurityDigest || epoch.Position.Index > r.ReadIndex {
			return errors.New("安装原请求与真实Security epoch历史不符")
		}

		if err := validateOriginalControlClaim(view, old, r.Claim); err != nil {
			return err
		}
		if r.Use == meta.AuthorityData {
			ledger, found := view.ServiceGrantLedger(r.Instance)
			grant, exists := view.ServiceDataGrant(ledger.Latest.ActionID)
			floor, witnessed := meta.ServiceDataWitnessReadFloor(ledger, grant)
			if !found || !exists || !witnessed || r.ReadIndex < floor || grant.SecurityEpoch != security.Epoch || grant.SecurityDigest != security.Digest || r.SecurityEpoch != grant.SecurityEpoch || r.SecurityDigest != grant.SecurityDigest {
				return errors.New("DATA安装未绑定实际已授目标及读取下界")
			}
		}
		previous := old.Installation(r.Use)
		if previous != nil && (r.SecurityEpoch < previous.SecurityEpoch || r.ReadIndex < previous.ReadIndex || reflect.DeepEqual(*previous, r)) {
			return errors.New("对应用途安装回退或重复")
		}
	case meta.CmdRecordServiceStop:
		r := command.RecordServiceStop.Receipt
		if err := meta.VerifyServiceStopReceipt(r); err != nil {
			return err
		}
		old, found := view.ServiceInstance(r.Instance)
		if !found || old.Validate() != nil || old.ClusterUID != view.meta.ClusterUID || r.ClusterUID != view.meta.ClusterUID || r.Claim.MetaGroupUID != view.meta.MetaGroupUID || old.PublicKey != r.PublicKey || old.Stop != nil || r.ReadIndex < old.RegisteredPosition.Index || r.ReadIndex > at.Index {
			return errors.New("停服原请求与实际登记、范围或位置不符")
		}
		// 旧代仍可报告永久封口；这里不把当前head检查错误地用到历史停服上。
		if err := validateOriginalControlClaim(view, old, r.Claim); err != nil {
			return err
		}
	case meta.CmdRecordPolicyObservation:
		in := command.RecordPolicyObservation
		if err := meta.VerifyPolicyObservation(in.Observation); err != nil {
			return err
		}
		if err := validateCurrentControlClaim(view, in.Observation.Claim); err != nil {
			return err
		}
		service, registered := view.ServiceInstance(in.Observation.Claim.Instance)
		if !registered {
			return errors.New("观察主体未登记")
		}
		if err := validateOriginalControlClaim(view, service, in.Observation.Claim); err != nil {
			return err
		}
		old, found := view.PolicyRollout(in.ActionID)
		if !found || old.Validate() != nil || old.QueueUID != in.Observation.QueueUID || old.DefinitionRevision != in.Observation.DefinitionRevision || old.PolicyDigest != in.Observation.PolicyDigest || in.Observation.MetaReadIndex < old.CommitPosition.Index {
			return errors.New("策略观察原请求与真实固定rollout不符")
		}
		pendingTarget := false
		for _, target := range old.Targets {
			if target.PartitionUID == in.Observation.PartitionUID && target.OwnerGroupUID == in.Observation.OwnerGroupUID && target.Observation == nil {
				pendingTarget = true
			}
		}
		if !pendingTarget {
			return errors.New("策略观察不是未完成的真实固定target")
		}
		if err := validatePolicyObservationPreState(view.tx, in.Observation, at.Index); err != nil {
			return err
		}
	default:
		return errors.New("未知服务控制原请求种类")
	}
	return view.Error()
}

func validateOriginalControlClaim(view *boltReadView, service meta.ServiceInstanceRecord, claim meta.ServiceClaim) error {
	var ledger meta.ServiceDataLedger
	found, err := readStateValue(view.tx.Bucket(bucketServiceLedgers), serviceLedgerKey(service.ID), &ledger)
	if err != nil || !found || ledger.Validate() != nil || ledger.Claim.Instance != service.ID || ledger.Claim.PublicKey != service.PublicKey || ledger.Claim.ClusterUID != view.meta.ClusterUID || ledger.Claim.MetaGroupUID != view.meta.MetaGroupUID || ledger.Claim.Position.Compare(service.RegisteredPosition) >= 0 || ledger.Claim != claim {
		return errors.Join(errors.New("服务控制来源不等于原始持久claim"), err)
	}
	return nil
}

func (v *boltReadView) ServiceGrantLedger(id meta.ServiceInstanceID) (meta.ServiceDataLedger, bool) {
	var value meta.ServiceDataLedger
	found, err := readStateValue(v.tx.Bucket(bucketServiceLedgers), serviceLedgerKey(id), &value)
	if err == nil && found && (value.Claim.Instance != id || value.Validate() != nil) {
		err = errors.New("服务授权账本键或内容无效")
	}
	if err != nil {
		v.setError(err)
		return meta.ServiceDataLedger{}, false
	}
	return value.Clone(), found
}

func (v *boltReadView) ServiceDataGrant(id meta.ActionID) (meta.ServiceDataGrant, bool) {
	var value meta.ServiceDataGrant
	found, err := readStateValue(v.tx.Bucket(bucketServiceDataGrants), []byte(id), &value)
	if err == nil && found && (value.ActionID != id || value.Validate() != nil) {
		err = errors.New("数据授权键或内容无效")
	}
	if err != nil {
		v.setError(err)
		return meta.ServiceDataGrant{}, false
	}
	return value.Clone(), found
}

func (v *boltReadView) ServiceRetirement(id meta.ServiceInstanceID) (meta.ServiceRetirementRecord, bool) {
	var value meta.ServiceRetirementRecord
	found, err := readStateValue(v.tx.Bucket(bucketServiceRetirements), serviceRetirementKey(id), &value)
	if err == nil && found && (value.Subject.Instance != id || value.Validate() != nil) {
		err = errors.New("服务退休键或内容无效")
	}
	if err != nil {
		v.setError(err)
		return meta.ServiceRetirementRecord{}, false
	}
	return value.Clone(), found
}

func validateServiceLifecycleBuckets(tx *bolt.Tx) error {
	for _, bucket := range [][]byte{bucketServiceLedgers, bucketServiceDataGrants, bucketServiceRetirements} {
		if tx.Bucket(bucket) == nil {
			return errors.New("服务生命周期强制bucket缺失")
		}
	}
	return nil
}

// validateServiceLifecycleStorage 从不可变审计、授权和退休记录重建当前会话和账本。
func validateServiceLifecycleStorage(tx *bolt.Tx, logical meta.StateMeta) error {
	return validationProgress(nil).validateServiceLifecycleStorage(tx, logical)
}

func (p validationProgress) validateServiceLifecycleStorage(tx *bolt.Tx, logical meta.StateMeta) error {
	if err := validateServiceLifecycleBuckets(tx); err != nil {
		return err
	}
	currentSessions, err := loadServiceSessionHeads(tx, logical)
	if err != nil {
		return err
	}
	sessionHeads := make(map[meta.NodeUID]meta.ServiceSessionRecord)
	ledgers, grants, retirements, audits := tx.Bucket(bucketServiceLedgers), tx.Bucket(bucketServiceDataGrants), tx.Bucket(bucketServiceRetirements), tx.Bucket(bucketAudits)
	originHistory := newExecutionOriginHistoryState(logical)
	// 先证明每个成功事件仍有对应不可变行，避免保存与历史总量成比例的集合。
	if err := p.forEach(audits, func(key, raw []byte) error {
		if raw == nil || len(raw) > 8<<20 {
			return errors.New("Audit编码超过8MiB")
		}
		var a meta.AuditRecord
		if err := decodeState(raw, &a); err != nil {
			return err
		}
		if err := validateAuditRecord(a, logical); err != nil {
			return err
		}
		expectedKey, err := encodeAuditSequence(a.Sequence)
		if err != nil || !bytes.Equal(key, expectedKey) {
			return errors.New("生命周期Audit键与序号不符")
		}
		originCode, err := originHistory.Step(a)
		if err != nil {
			return err
		}
		if a.ExecutionOrigin != nil && a.ActionConflict == nil && originCode != meta.CodeApplied && a.Result.Code != originCode {
			return errors.New("历史公开来源与原提交顺序或正常拒绝结果不符")
		}
		if a.Kind == meta.CmdRecordServiceTarget {
			if a.TargetRequest == nil {
				return errors.New("目标观察审计缺原请求")
			}
			if a.Result.Code == meta.CodeApplied || a.Result.Code == meta.CodeAlreadyApplied {
				var g meta.ServiceDataGrant
				found, err := readStateValue(grants, []byte(a.TargetRequest.Observation.GrantActionID), &g)
				if err != nil || !found {
					return errors.Join(errors.New("目标观察缺不可变grant"), err)
				}
				if err := meta.VerifyServiceTargetRecord(*a.TargetRequest, g, logical.BootstrapDigest); err != nil {
					return err
				}
				sourceView := newBoltReadView(tx)
				for _, claim := range []meta.ServiceClaim{a.TargetRequest.Coordinator, a.TargetRequest.Observation.Reporter, a.TargetRequest.Observation.Subject} {
					service, registered := sourceView.ServiceInstance(claim.Instance)
					if !registered || service.RegisteredPosition.Compare(a.Position) >= 0 || claim.Position.Compare(a.Position) >= 0 {
						return errors.New("目标观察历史缺少原始服务登记")
					}
					if err := validateOriginalControlClaim(sourceView, service, claim); err != nil {
						return err
					}
				}
				if sourceView.Error() != nil {
					return sourceView.Error()
				}

				if err := validateLifecycleActionLink(tx, a); err != nil {
					return err
				}
			}
		}
		if a.Kind == meta.CmdGrantServiceData {
			if a.GrantRequest == nil {
				return errors.New("Grant审计缺少原始请求")
			}
			command := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Admin: &a.Context, GrantServiceData: a.GrantRequest}
			fingerprint, err := meta.AdminFingerprint(command)
			if err != nil || fingerprint != a.Fingerprint {
				return errors.Join(errors.New("Grant Audit Fingerprint不匹配原请求"), err)
			}
			if a.Result.Code != meta.CodeApplied {
				if a.ServiceLifecycleDigest != ([32]byte{}) {
					return errors.New("拒绝Grant含写摘要")
				}
				return nil
			}
			if err := meta.VerifyServiceDataGrantRequest(a.Context, *a.GrantRequest); err != nil {
				return err
			}
			var stored meta.ServiceDataGrant
			found, err := readStateValue(grants, []byte(a.Context.ActionID), &stored)
			want, wantErr := meta.ServiceDataGrantFromRequest(a.Context, *a.GrantRequest, a.Position)
			if err != nil || wantErr != nil || !found || stored.Validate() != nil || !reflect.DeepEqual(stored, want) || a.ServiceLifecycleDigest == ([32]byte{}) {
				return errors.Join(errors.New("成功Grant缺不可变授权或请求不一致"), err, wantErr)
			}
			if err := validateLifecycleActionLink(tx, a); err != nil {
				return err
			}
		}
		if a.Kind == meta.CmdBeginServiceTakeover && a.Result.Code == meta.CodeApplied {
			if a.ServiceSessionRequest == nil || a.AfterServiceSession == nil {
				return errors.New("成功接管审计缺请求/新会话")
			}
			if err := validateLifecycleActionLink(tx, a); err != nil {
				return err
			}
			if err := advanceServiceSessionHeads(logical, sessionHeads, a); err != nil {
				return err
			}
			next := *a.AfterServiceSession
			claim := meta.ServiceClaim{ClusterUID: next.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: next.Instance, PublicKey: next.PublicKey, ActionID: next.ClaimActionID, Position: next.ClaimPosition}
			var root meta.ServiceDataLedger
			found, err := readStateValue(ledgers, serviceLedgerKey(next.Instance), &root)
			if err != nil || !found || root.Validate() != nil || root.Claim != claim {
				return errors.Join(errors.New("成功claim缺少显式账本根"), err)
			}
			expectedRoot, err := meta.NewServiceDataLedger(claim)
			if err != nil {
				return err
			}
			if a.BeforeServiceSession == nil {
				rootDigest, digestErr := meta.ServiceLifecycleMutationDigest(meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{expectedRoot}})
				if digestErr != nil || rootDigest != a.ServiceLifecycleDigest {
					return errors.Join(errors.New("首次claim生命周期摘要不匹配"), digestErr)
				}
			} else {
				prior := *a.BeforeServiceSession
				var frozen meta.ServiceDataLedger
				found, err = readStateValue(ledgers, serviceLedgerKey(prior.Instance), &frozen)
				if err != nil || !found || frozen.Validate() != nil {
					return errors.Join(errors.New("前代冻结账本缺失或损坏"), err)
				}
				var retirement meta.ServiceRetirementRecord
				found, err = readStateValue(retirements, serviceRetirementKey(prior.Instance), &retirement)
				if err != nil || !found || retirement.Validate() != nil || retirement.Subject != frozen.Claim || retirement.Successor != claim || frozen.FrozenBy != claim || retirement.LatestGrant != frozen.Latest || !reflect.DeepEqual(retirement.Targets, frozen.Targets) {
					return errors.Join(errors.New("接管退休记录与前代冻结账本不一致"), err)
				}
				original := frozen.Clone()
				original.FrozenBy = meta.ServiceClaim{}
				original.Digest = retirement.LedgerDigest
				if err := original.Validate(); err != nil {
					return err
				}
				expectedFrozen, expectedRetirement, code, freezeErr := meta.FreezeServiceDataLedger(original, claim)
				if freezeErr != nil || code != meta.CodeApplied || !reflect.DeepEqual(expectedFrozen, frozen) || !reflect.DeepEqual(expectedRetirement, retirement) {
					return errors.Join(errors.New("退休闭包不能由原账本重建"), freezeErr)
				}
				write := meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{expectedFrozen, expectedRoot}, Retirement: &expectedRetirement}
				digest, digestErr := meta.ServiceLifecycleMutationDigest(write)
				if digestErr != nil || digest != a.ServiceLifecycleDigest {
					return errors.Join(errors.New("接管生命周期摘要不匹配"), digestErr)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if !reflect.DeepEqual(currentSessions, sessionHeads) {
		return errors.New("服务会话当前head与完整历史不一致")
	}
	// 通过Action与Audit定位每条授权和退休历史，拒绝没有原动作的残留行。
	if err := p.forEach(grants, func(k, raw []byte) error {
		if raw == nil || len(raw) > 8<<20 {
			return errors.New("Grant编码超过8MiB")
		}
		var g meta.ServiceDataGrant
		if decodeState(raw, &g) != nil || g.Validate() != nil || !bytes.Equal(k, []byte(g.ActionID)) {
			return errors.New("Grant行损坏")
		}
		return validateActionForLifecycle(tx, logical, g.ActionID, meta.CmdGrantServiceData)
	}); err != nil {
		return err
	}
	if err := p.forEach(retirements, func(k, raw []byte) error {
		if raw == nil || len(raw) > 8<<20 {
			return errors.New("退休记录编码超过8MiB")
		}
		var r meta.ServiceRetirementRecord
		if decodeState(raw, &r) != nil || r.Validate() != nil || !bytes.Equal(k, serviceRetirementKey(r.Subject.Instance)) {
			return errors.New("退休行损坏")
		}
		return validateActionForLifecycle(tx, logical, r.Successor.ActionID, meta.CmdBeginServiceTakeover)
	}); err != nil {
		return err
	}
	// 每次只保留一条账本和一条审计，按顺序重建grant并核对完整写摘要。
	return p.forEach(ledgers, func(k, raw []byte) error {
		if raw == nil || len(raw) > 8<<20 {
			return errors.New("账本编码超过8MiB")
		}
		var current meta.ServiceDataLedger
		if decodeState(raw, &current) != nil || current.Validate() != nil || !bytes.Equal(k, serviceLedgerKey(current.Claim.Instance)) {
			return errors.New("账本行损坏")
		}
		if current.Claim.Position.Index > logical.AppliedPosition.Index {
			return errors.New("账本claim超前于Meta applied")
		}
		claim := current.Claim
		startSeq, err := claimLedgerOriginSequence(tx, logical, current)
		if err != nil {
			return err
		}
		rebuilt, err := meta.NewServiceDataLedger(claim)
		if err != nil {
			return err
		}
		endSeq := logical.AuditSequence
		if current.FrozenBy != (meta.ServiceClaim{}) {
			endSeq, err = lifecycleAuditSequence(tx, logical, current.FrozenBy.ActionID, meta.CmdBeginServiceTakeover)
			if err != nil {
				return err
			}
		}
		startKey, err := encodeAuditSequence(startSeq)
		if err != nil {
			return err
		}
		endKey, err := encodeAuditSequence(endSeq)
		if err != nil {
			return err
		}
		cursor := audits.Cursor()
		for ak, av := cursor.Seek(startKey); ak != nil && bytes.Compare(ak, endKey) <= 0; ak, av = cursor.Next() {
			if av == nil || len(av) > 8<<20 {
				return errors.New("Audit编码超过8MiB")
			}
			var a meta.AuditRecord
			if decodeState(av, &a) != nil {
				return errors.New("生命周期Audit解码失败")
			}
			if a.Kind == meta.CmdGrantServiceData && a.Result.Code == meta.CodeApplied && a.GrantRequest != nil && a.GrantRequest.Claim == claim {
				grant, err := meta.ServiceDataGrantFromRequest(a.Context, *a.GrantRequest, a.Position)
				if err != nil {
					return err
				}
				next, code, err := meta.AdvanceServiceDataLedger(rebuilt, claim, grant)
				if err != nil || code != meta.CodeApplied {
					return errors.Join(errors.New("审计Grant不能推进账本"), err)
				}
				digest, err := meta.ServiceLifecycleMutationDigest(meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{next}, Grant: &grant})
				if err != nil || digest != a.ServiceLifecycleDigest {
					return errors.Join(errors.New("Grant完整写摘要不匹配"), err)
				}
				rebuilt = next
			}
			p.completed()
			if a.Kind == meta.CmdRecordServiceTarget && a.Result.Code == meta.CodeApplied && a.TargetRequest != nil && a.TargetRequest.Observation.Subject == claim {
				next, code, err := meta.ObserveServiceDataLedger(rebuilt, *a.TargetRequest, a.Position)
				if err != nil || code != meta.CodeApplied {
					return errors.Join(errors.New("目标观察不能推进历史账本"), err)
				}
				digest, err := meta.ServiceLifecycleMutationDigest(meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{next}})
				if err != nil || digest != a.ServiceLifecycleDigest {
					return errors.Join(errors.New("目标观察完整写摘要不匹配"), err)
				}
				rebuilt = next
			}
			if a.Kind == meta.CmdBeginServiceTakeover && a.Result.Code == meta.CodeApplied && a.BeforeServiceSession != nil && a.BeforeServiceSession.Instance == claim.Instance {
				if a.AfterServiceSession == nil {
					return errors.New("接管Audit缺少新session")
				}
				nextSession := *a.AfterServiceSession
				nextClaim := meta.ServiceClaim{ClusterUID: nextSession.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: nextSession.Instance, PublicKey: nextSession.PublicKey, ActionID: nextSession.ClaimActionID, Position: nextSession.ClaimPosition}
				frozen, retirement, code, err := meta.FreezeServiceDataLedger(rebuilt, nextClaim)
				if err != nil || code != meta.CodeApplied {
					return errors.Join(errors.New("接管Audit不能冻结重建账本"), err)
				}
				var storedRoot meta.ServiceDataLedger
				found, err := readStateValue(ledgers, serviceLedgerKey(nextClaim.Instance), &storedRoot)
				if err != nil || !found || storedRoot.Claim != nextClaim {
					return errors.Join(errors.New("接管后继账本根缺失"), err)
				}
				newRoot, err := meta.NewServiceDataLedger(nextClaim)
				if err != nil {
					return err
				}
				digest, err := meta.ServiceLifecycleMutationDigest(meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{frozen, newRoot}, Retirement: &retirement})
				if err != nil || digest != a.ServiceLifecycleDigest {
					return errors.Join(errors.New("退休完整写摘要不匹配"), err)
				}
				rebuilt = frozen
			}
		}
		if !reflect.DeepEqual(rebuilt, current) {
			return errors.New("当前账本与Audit游标重建结果不一致")
		}
		return nil
	})
}

// validateLifecycleActionLink 核对当前游标已经完整校验的审计对应的原回执。
func validateLifecycleActionLink(tx *bolt.Tx, audit meta.AuditRecord) error {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(audit.Context.ActionID), &receipt)
	if err != nil || !found {
		return errors.Join(errors.New("生命周期Audit缺Action"), err)
	}
	return validateActionAuditLink(audit.Context.ActionID, receipt, audit)
}

func claimLedgerOriginSequence(tx *bolt.Tx, logical meta.StateMeta, ledger meta.ServiceDataLedger) (uint64, error) {
	claim := ledger.Claim
	var action meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(claim.ActionID), &action)
	if err != nil || !found {
		return 0, errors.Join(errors.New("账本claim缺少原Action"), err)
	}
	audit, err := readStoredActionAudit(tx, claim.ActionID, action)
	if err != nil {
		return 0, err
	}
	if err := validateFirstActionAudit(audit, logical); err != nil {
		return 0, err
	}
	if audit.Kind != meta.CmdBeginServiceTakeover || audit.Result.Code != meta.CodeApplied || audit.AfterServiceSession == nil {
		return 0, errors.New("账本claim缺少成功接管审计")
	}
	session := *audit.AfterServiceSession
	want := meta.ServiceClaim{ClusterUID: session.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: session.Instance, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}
	if want != claim || audit.Position != claim.Position || audit.Result.Revision != claim.Instance.ServiceEpoch {
		return 0, errors.New("账本claim与原接管审计不一致")
	}
	return audit.Sequence, nil
}

func lifecycleAuditSequence(tx *bolt.Tx, logical meta.StateMeta, actionID meta.ActionID, kind meta.CommandKind) (uint64, error) {
	var action meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(actionID), &action)
	if err != nil || !found {
		return 0, errors.Join(errors.New("生命周期游标Action缺失"), err)
	}
	audit, err := readStoredActionAudit(tx, actionID, action)
	if err != nil {
		return 0, err
	}
	if err := validateFirstActionAudit(audit, logical); err != nil {
		return 0, err
	}
	if audit.Kind != kind || audit.Result.Code != meta.CodeApplied {
		return 0, errors.New("生命周期游标Audit无效")
	}
	return audit.Sequence, nil
}

func validateActionForLifecycle(tx *bolt.Tx, logical meta.StateMeta, actionID meta.ActionID, kind meta.CommandKind) error {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(actionID), &receipt)
	if err != nil || !found {
		return errors.Join(errors.New("生命周期不可变行缺Action"), err)
	}
	audit, err := readStoredActionAudit(tx, actionID, receipt)
	if err != nil {
		return err
	}
	if audit.Kind != kind || audit.Result.Code != meta.CodeApplied {
		return errors.New("生命周期不可变行缺成功Audit")
	}
	// 审计桶已经在同一事务内完整校验，以上按原动作回执重新绑定该行。
	if kind == meta.CmdBeginServiceTakeover {
		if audit.BeforeServiceSession == nil || audit.AfterServiceSession == nil {
			return errors.New("退休对应接管Audit缺少前代/后继会话")
		}
		old, next := *audit.BeforeServiceSession, *audit.AfterServiceSession
		wantSubject := meta.ServiceClaim{ClusterUID: old.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: old.Instance, PublicKey: old.PublicKey, ActionID: old.ClaimActionID, Position: old.ClaimPosition}
		wantSuccessor := meta.ServiceClaim{ClusterUID: next.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: next.Instance, PublicKey: next.PublicKey, ActionID: next.ClaimActionID, Position: next.ClaimPosition}
		raw := tx.Bucket(bucketServiceRetirements).Get(serviceRetirementKey(wantSubject.Instance))
		var row meta.ServiceRetirementRecord
		if raw == nil || len(raw) > 8<<20 || decodeState(raw, &row) != nil || row.Validate() != nil || row.Subject != wantSubject || row.Successor != wantSuccessor {
			return errors.New("退休行缺少完整的前代及后继claim绑定")
		}
	}
	return nil
}

func validateServiceLifecycleMutation(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch) error {
	serviceCommand := false
	for _, audit := range batch.AuditWrites {
		if audit.Kind == meta.CmdRecordServiceTarget {
			if err := validateTargetMutationRaw(view, batch, audit); err != nil {
				return err
			}
		}
		if (audit.Kind == meta.CmdBeginServiceTakeover || audit.Kind == meta.CmdGrantServiceData || audit.Kind == meta.CmdRecordServiceTarget) && audit.Result.Code == meta.CodeApplied {
			serviceCommand = true
			if batch.ServiceLifecycle == nil {
				return errors.New("服务生命周期命令缺少原子写集")
			}
			if len(batch.ServiceLifecycle.Ledgers) == 0 || audit.ServiceLifecycleDigest == ([32]byte{}) {
				return errors.New("服务生命周期命令缺少账本或写集摘要")
			}
		} else if audit.Kind == meta.CmdBeginServiceTakeover || audit.Kind == meta.CmdGrantServiceData {
			if audit.ServiceLifecycleDigest != ([32]byte{}) {
				return errors.New("拒绝的生命周期命令含写集摘要")
			}
			if audit.Kind == meta.CmdGrantServiceData {
				if err := validateRejectedGrantRaw(tx, batch, audit); err != nil {
					return err
				}
			}
		}
	}
	if batch.ServiceLifecycle == nil {
		if serviceCommand {
			return errors.New("生命周期写集缺失")
		}
		return nil
	}
	if !serviceCommand {
		return errors.New("非生命周期命令夹带生命周期写集")
	}
	write := batch.ServiceLifecycle.Clone()
	digest, err := meta.ServiceLifecycleMutationDigest(write)
	if err != nil {
		return err
	}
	if len(batch.AuditWrites) != 1 || batch.AuditWrites[0].ServiceLifecycleDigest != digest {
		return errors.New("生命周期审计摘要与写集不一致")
	}
	for _, ledger := range write.Ledgers {
		if ledger.Validate() != nil {
			return errors.New("服务生命周期账本无效")
		}
		key := serviceLedgerKey(ledger.Claim.Instance)
		if old := tx.Bucket(bucketServiceLedgers).Get(key); old != nil {
			var current meta.ServiceDataLedger
			if err := decodeState(old, &current); err != nil || current.Validate() != nil {
				return errors.New("已存服务生命周期账本损坏")
			}
			if current.Claim != ledger.Claim && ledger.FrozenBy == (meta.ServiceClaim{}) {
				return errors.New("生命周期写覆盖了其他claim")
			}
		}
	}
	if view.Error() != nil {
		return view.Error()
	}
	audit := batch.AuditWrites[0]
	if audit.Kind == meta.CmdGrantServiceData {
		if err := validateGrantMutationRaw(view, audit, write); err != nil {
			return err
		}
	} else if audit.Kind == meta.CmdRecordServiceTarget {
		// 上方已在同一事务完整重放原请求。
	} else if audit.Kind == meta.CmdBeginServiceTakeover {
		if err := validateTakeoverMutationRaw(view, audit, write); err != nil {
			return err
		}
	} else {
		return errors.New("未知生命周期审计类型")
	}
	if write.Grant != nil && tx.Bucket(bucketServiceDataGrants).Get([]byte(write.Grant.ActionID)) != nil {
		return errors.New("不可变数据授权Action已存在")
	}
	if write.Retirement != nil && tx.Bucket(bucketServiceRetirements).Get(serviceRetirementKey(write.Retirement.Subject.Instance)) != nil {
		return errors.New("不可变服务退休记录已存在")
	}
	return nil
}

func validateRejectedGrantRaw(tx *bolt.Tx, actual meta.MutationBatch, audit meta.AuditRecord) error {
	if audit.GrantRequest == nil {
		return errors.New("拒绝Grant审计缺原始请求")
	}
	command := meta.Command{Kind: meta.CmdGrantServiceData, ClusterUID: audit.GrantRequest.Claim.ClusterUID, MetaGroupUID: audit.GrantRequest.Claim.MetaGroupUID, Admin: &audit.Context, GrantServiceData: audit.GrantRequest}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || fingerprint != audit.Fingerprint {
		return errors.Join(errors.New("拒绝Grant Fingerprint不匹配原请求"), err)
	}
	view := newBoltReadView(tx)
	if view.Error() != nil {
		return view.Error()
	}
	position := queue.Position{Index: audit.Position.Index, Ordinal: audit.Position.Ordinal}
	expected, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: position})
	if err != nil {
		return err
	}
	if view.Error() != nil {
		return view.Error()
	}
	if !reflect.DeepEqual(expected, actual) {
		return errors.New("拒绝Grant写集与原请求独立重放不一致")
	}
	return nil
}

func validateGrantMutationRaw(view *boltReadView, audit meta.AuditRecord, write meta.ServiceLifecycleMutation) error {
	if audit.GrantRequest == nil {
		return errors.New("GRANT审计缺少原始请求")
	}
	in := audit.GrantRequest.Clone()
	if err := meta.VerifyServiceDataGrantRequest(audit.Context, in); err != nil {
		return err
	}
	if in.Claim.ClusterUID != view.meta.ClusterUID || in.Claim.MetaGroupUID != view.meta.MetaGroupUID {
		return errors.New("GRANT scope不匹配")
	}
	var session meta.ServiceSessionRecord
	found, err := readStateValue(view.tx.Bucket(bucketServiceSessions), []byte(in.Claim.Instance.NodeUID), &session)
	if err != nil || !found || session.Validate() != nil || session.Instance != in.Claim.Instance || session.PublicKey != in.Claim.PublicKey || session.ClaimActionID != in.Claim.ActionID || session.ClaimPosition != in.Claim.Position {
		return errors.Join(errors.New("GRANT claim不是当前真实会话"), err)
	}
	var security meta.SecurityState
	found, err = readStateValue(view.tx.Bucket(bucketSecurity), stateHeaderKey, &security)
	if err != nil || !found || security.Validate() != nil || !security.Initialized || security.Epoch != in.SecurityEpoch || security.Digest != in.SecurityDigest {
		return errors.Join(errors.New("GRANT Security epoch/digest与当前状态不匹配"), err)
	}
	var service meta.ServiceInstanceRecord
	found, err = readStateValue(view.tx.Bucket(bucketServices), serviceKey(in.Claim.Instance), &service)
	if err != nil || !found || service.Validate() != nil || service.Stop != nil || service.PublicKey != in.Claim.PublicKey || service.RegisteredPosition.Index < in.Claim.Position.Index {
		return errors.Join(errors.New("GRANT主体尚未登记或已停止"), err)
	}
	node, found := view.Node(in.Claim.Instance.NodeUID)
	if !found || node.State != meta.NodeActive {
		return errors.New("GRANT主体Node不是ACTIVE")
	}
	for _, target := range in.Targets {
		ok, targetErr := meta.ServiceGrantTargetMatches(view, target)
		if targetErr != nil || !ok {
			return errors.Join(errors.New("GRANT资源目标当前定义不匹配"), targetErr)
		}
	}
	var current meta.ServiceDataLedger
	found, err = readStateValue(view.tx.Bucket(bucketServiceLedgers), serviceLedgerKey(in.Claim.Instance), &current)
	if err != nil || !found || current.Validate() != nil {
		return errors.Join(errors.New("GRANT主体账本缺失或损坏，不能当作空根"), err)
	}
	grant, err := meta.ServiceDataGrantFromRequest(audit.Context, in, audit.Position)
	if err != nil {
		return err
	}
	expected, code, err := meta.AdvanceServiceDataLedger(current, in.Claim, grant)
	if err != nil || code != meta.CodeApplied {
		return errors.Join(errors.New("GRANT不能推进当前账本"), err)
	}
	if write.Grant == nil || !reflect.DeepEqual(*write.Grant, grant) || write.Retirement != nil || len(write.Ledgers) != 1 || !reflect.DeepEqual(write.Ledgers[0], expected) {
		return errors.New("GRANT生命周期写集不符合原始请求与当前账本")
	}
	return nil
}

func validateTakeoverMutationRaw(view *boltReadView, audit meta.AuditRecord, write meta.ServiceLifecycleMutation) error {
	if audit.ServiceSessionRequest == nil || audit.AfterServiceSession == nil {
		return errors.New("接管审计缺少请求/新会话")
	}
	s := *audit.AfterServiceSession
	claim := meta.ServiceClaim{ClusterUID: s.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Instance: s.Instance, PublicKey: s.PublicKey, ActionID: s.ClaimActionID, Position: s.ClaimPosition}
	root, err := meta.NewServiceDataLedger(claim)
	if err != nil {
		return err
	}
	expected := []meta.ServiceDataLedger{root}
	var retirement *meta.ServiceRetirementRecord
	if audit.BeforeServiceSession != nil {
		prior := *audit.BeforeServiceSession
		var old meta.ServiceDataLedger
		found, readErr := readStateValue(view.tx.Bucket(bucketServiceLedgers), serviceLedgerKey(prior.Instance), &old)
		if readErr != nil || !found || old.Validate() != nil {
			return errors.Join(errors.New("前代授权账本缺失或损坏"), readErr)
		}
		frozen, record, code, freezeErr := meta.FreezeServiceDataLedger(old, claim)
		if freezeErr != nil || code != meta.CodeApplied {
			return errors.Join(errors.New("前代账本不能被接管冻结"), freezeErr)
		}
		expected = []meta.ServiceDataLedger{frozen, root}
		retirement = &record
	}
	if write.Grant != nil || !reflect.DeepEqual(write.Ledgers, expected) || !reflect.DeepEqual(write.Retirement, retirement) {
		return errors.New("接管生命周期写集不能由原会话与账本重建")
	}
	return nil
}

func writeServiceLifecycleMutation(tx *bolt.Tx, batch meta.MutationBatch) error {
	if batch.ServiceLifecycle == nil {
		return nil
	}
	w := batch.ServiceLifecycle
	for _, ledger := range w.Ledgers {
		if err := putStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(ledger.Claim.Instance), ledger); err != nil {
			return err
		}
	}
	if w.Grant != nil {
		if err := putStateValue(tx.Bucket(bucketServiceDataGrants), []byte(w.Grant.ActionID), *w.Grant); err != nil {
			return err
		}
	}
	if w.Retirement != nil {
		r := w.Retirement
		key := serviceRetirementKey(r.Subject.Instance)
		if err := putStateValue(tx.Bucket(bucketServiceRetirements), key, *r); err != nil {
			return err
		}
		if len(r.Targets) > 0 {
			var service meta.ServiceInstanceRecord
			found, err := readStateValue(tx.Bucket(bucketServices), key, &service)
			if err != nil {
				return err
			}
			if !found || service.Stop == nil {
				if err := tx.Bucket(bucketPendingServiceRetirements).Put(key, r.Digest[:]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ErrManagementReadStale 表示本次读取来源已失效，不属于存储故障。
var ErrManagementReadStale = errors.New("管理读取来源已失效")

// validateManagementReadClaim 与结果对象共享同一个bbolt快照，先拒绝过时代次，再核登记和永久停服事实。
func validateManagementReadClaim(view *boltReadView, claim meta.ServiceClaim) error {
	if err := validateCurrentControlClaim(view, claim); err != nil {
		if view.Error() != nil {
			return stateFault(FaultCorrupt, view.Error())
		}
		return ErrManagementReadStale
	}
	service, found := view.ServiceInstance(claim.Instance)
	if view.Error() != nil {
		return stateFault(FaultCorrupt, view.Error())
	}
	if !found {
		return ErrManagementReadStale
	}
	if service.Validate() != nil || service.ClusterUID != view.meta.ClusterUID || service.RegisteredPosition.Compare(view.meta.AppliedPosition) > 0 {
		return stateFault(FaultCorrupt, errors.New("管理来源的持久服务登记无效"))
	}
	if service.Stop != nil || service.PublicKey != claim.PublicKey {
		return ErrManagementReadStale
	}
	if err := validateOriginalControlClaim(view, service, claim); err != nil {
		return stateFault(FaultCorrupt, err)
	}
	return nil
}

// serviceLedgerBefore用有界内存按原始审计顺序重建冻结前账本，不用后来授权替换历史required用途。
func serviceLedgerBefore(tx *bolt.Tx, logical meta.StateMeta, id meta.ServiceInstanceID, at queue.Position) (meta.ServiceDataLedger, error) {
	var current meta.ServiceDataLedger
	found, err := readStateValue(tx.Bucket(bucketServiceLedgers), serviceLedgerKey(id), &current)
	if err != nil || !found || current.Validate() != nil || current.Claim.Instance != id {
		return meta.ServiceDataLedger{}, errors.Join(errors.New("历史冻结缺真实原始账本"), err)
	}
	seq, err := claimLedgerOriginSequence(tx, logical, current)
	if err != nil {
		return meta.ServiceDataLedger{}, err
	}
	rebuilt, err := meta.NewServiceDataLedger(current.Claim)
	if err != nil {
		return rebuilt, err
	}
	key, err := encodeAuditSequence(seq)
	if err != nil {
		return rebuilt, err
	}
	c := tx.Bucket(bucketAudits).Cursor()
	for k, raw := c.Seek(key); k != nil; k, raw = c.Next() {
		if len(raw) > 8<<20 {
			return rebuilt, errors.New("历史冻结审计超预算")
		}
		var audit meta.AuditRecord
		if err := decodeState(raw, &audit); err != nil {
			return rebuilt, err
		}
		expectedKey, e := encodeAuditSequence(audit.Sequence)
		if e != nil || !bytes.Equal(k, expectedKey) || audit.Sequence != seq {
			return rebuilt, errors.New("历史冻结审计不连续")
		}
		seq++
		if audit.Position.Compare(at) >= 0 {
			if audit.Position != at {
				return rebuilt, errors.New("历史冻结位置不存在")
			}
			return rebuilt, nil
		}
		if audit.Kind == meta.CmdGrantServiceData && audit.Result.Code == meta.CodeApplied && audit.GrantRequest != nil && audit.GrantRequest.Claim == current.Claim {
			grant, e := meta.ServiceDataGrantFromRequest(audit.Context, *audit.GrantRequest, audit.Position)
			if e != nil {
				return rebuilt, e
			}
			next, code, e := meta.AdvanceServiceDataLedger(rebuilt, current.Claim, grant)
			if e != nil || code != meta.CodeApplied {
				return rebuilt, errors.Join(errors.New("历史冻结grant无法重建"), e)
			}
			rebuilt = next
		}
		if audit.Kind == meta.CmdRecordServiceTarget && audit.Result.Code == meta.CodeApplied && audit.TargetRequest != nil && audit.TargetRequest.Observation.Subject == current.Claim {
			next, code, e := meta.ObserveServiceDataLedger(rebuilt, *audit.TargetRequest, audit.Position)
			if e != nil || code != meta.CodeApplied {
				return rebuilt, errors.Join(errors.New("历史冻结目标观察无法重建"), e)
			}
			digest, e := meta.ServiceLifecycleMutationDigest(meta.ServiceLifecycleMutation{Ledgers: []meta.ServiceDataLedger{next}})
			if e != nil || digest != audit.ServiceLifecycleDigest {
				return rebuilt, errors.Join(errors.New("历史冻结目标观察写摘要不匹配"), e)
			}
			rebuilt = next
		}
		if audit.Kind == meta.CmdBeginServiceTakeover && audit.Result.Code == meta.CodeApplied && audit.BeforeServiceSession != nil && audit.BeforeServiceSession.Instance == id {
			if audit.AfterServiceSession == nil {
				return rebuilt, errors.New("历史冻结接管缺后继")
			}
			head := audit.AfterServiceSession
			claim := meta.ServiceClaim{ClusterUID: head.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Instance: head.Instance, PublicKey: head.PublicKey, ActionID: head.ClaimActionID, Position: head.ClaimPosition}
			frozen, _, code, e := meta.FreezeServiceDataLedger(rebuilt, claim)
			if e != nil || code != meta.CodeApplied {
				return rebuilt, errors.Join(errors.New("历史冻结无法重建退休"), e)
			}
			rebuilt = frozen
		}
	}
	return rebuilt, errors.New("历史冻结审计缺提交位置")
}

func validateTargetMutationRaw(view *boltReadView, actual meta.MutationBatch, audit meta.AuditRecord) error {
	if audit.TargetRequest == nil {
		return errors.New("目标观察缺原请求")
	}
	if view.Error() != nil {
		return view.Error()
	}
	command := meta.Command{Kind: meta.CmdRecordServiceTarget, ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Admin: &audit.Context, RecordServiceTarget: audit.TargetRequest}
	expected, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: audit.Position})
	if err != nil || view.Error() != nil {
		return errors.Join(err, view.Error())
	}
	if !reflect.DeepEqual(expected, actual) {
		return errors.New("目标观察候选与真实事务及完整原请求不一致")
	}
	return nil
}
