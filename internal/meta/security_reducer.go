package meta

import (
	"errors"
)

func reduceSecurityCommand(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	sv, ok := view.(SecurityView)
	if !ok || nilInterface(sv) {
		return MutationBatch{}, Result{}, invalidView("安全命令需要完整 SecurityView")
	}
	if receipt, exists := view.Action(cmd.Admin.ActionID); exists {
		if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > meta.AuditSequence {
			return MutationBatch{}, Result{}, invalidView("v3 ActionReceipt 无效")
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Context.ActionID != receipt.ActionID {
			return MutationBatch{}, Result{}, invalidView("v3 ActionReceipt 与 Audit 不匹配")
		}
		if err := validateStoredAudit(audit, meta); err != nil {
			return MutationBatch{}, Result{}, err
		}
		if receipt.Fingerprint == fingerprint {
			if err := validateAuditMatchesCommand(audit, cmd, receipt.FirstResult); err != nil {
				return MutationBatch{}, Result{}, err
			}
			r := receipt.FirstResult
			if r.Code == CodeApplied {
				r.Code = CodeAlreadyApplied
			}
			next := meta
			next.AppliedPosition = ctx.Position
			b := MutationBatch{MetaWrite: &next}
			return b.Clone(), r, nil
		}
		return reduceV3ActionConflict(view, meta, cmd, ctx, fingerprint)
	}
	security, initialized := sv.Security()
	if initialized {
		if err := security.Validate(); err != nil {
			return MutationBatch{}, Result{}, invalidView("Security state 损坏: %v", err)
		}
	} else {
		security = SecurityState{}
	}
	credentials, err := sv.Credentials()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("无法完整枚举凭据: %v", err)
	}
	roles, err := sv.Roles()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("无法完整枚举角色: %v", err)
	}
	if len(credentials) > maxSecurityCredentials || len(roles) > maxSecurityRoles {
		return MutationBatch{}, Result{}, invalidView("安全记录超出数量上限")
	}
	for _, role := range roles {
		for _, grant := range role.Grants {
			if grant.Resource.ClusterUID != cmd.ClusterUID {
				return MutationBatch{}, Result{}, invalidView("Role grant 指向其他集群")
			}
		}
	}
	roleSet := make(map[RoleID]struct{}, len(roles))
	for _, role := range roles {
		roleSet[role.ID] = struct{}{}
	}
	for _, credential := range credentials {
		if credential.SecurityEpoch > security.Epoch {
			return MutationBatch{}, Result{}, invalidView("Credential SecurityEpoch 超前于 SecurityState")
		}
		for _, roleID := range credential.Roles {
			if _, ok := roleSet[roleID]; !ok {
				return MutationBatch{}, Result{}, invalidView("Credential 引用缺失 Role: %s", roleID)
			}
		}
	}
	if initialized {
		digest, e := SecurityContentDigest(credentials, roles)
		if e != nil || digest != security.Digest {
			return MutationBatch{}, Result{}, invalidView("安全记录 digest 与 Security state 不一致")
		}
		epoch, ok := sv.Epoch(security.Epoch)
		if !ok || epoch.Digest != security.Digest {
			return MutationBatch{}, Result{}, invalidView("当前 SecurityEpoch 历史 digest 缺失或冲突")
		}
		if activeAdminCount(credentialsByID(credentials), rolesByID(roles), nil, cmd.ClusterUID) < 1 {
			return MutationBatch{}, Result{}, invalidView("完整安全视图已无本集群管理员")
		}
	} else if len(credentials) != 0 || len(roles) != 0 {
		return MutationBatch{}, Result{}, invalidView("未初始化安全状态含有 credential 或 role")
	}
	beforeSecurity := security
	cs := make(map[KeyID]CredentialRecord, len(credentials))
	for _, c := range credentials {
		cs[c.ID] = c.Clone()
	}
	rs := make(map[RoleID]RoleRecord, len(roles))
	for _, r := range roles {
		rs[r.ID] = r.Clone()
	}
	var credWrites []CredentialRecord
	var roleWrites []RoleRecord
	var beforeCred, afterCred *CredentialRecord
	var beforeRole, afterRole *RoleRecord
	if security.Epoch == ^uint64(0) || meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("安全 epoch 或 audit sequence 溢出")
	}
	nextEpoch := security.Epoch + 1
	code := CodeApplied
	switch cmd.Kind {
	case CmdBootstrapSecurity:
		in := cmd.BootstrapSecurity
		if initialized {
			code = CodeConflict
			break
		}
		if len(credentials) != 0 || len(roles) != 0 || in.Credential.Status != CredentialActive || in.Credential.Revision != 1 || in.Credential.SecurityEpoch != nextEpoch || in.Role.Revision != 1 || len(in.Credential.Roles) != 1 || in.Credential.Roles[0] != in.Role.ID {
			return MutationBatch{}, Result{}, invalidCommand(errors.New("BootstrapSecurity 必须是干净视图上的 root credential/role 首次初始化"))
		}
		for _, grant := range in.Role.Grants {
			if grant.Resource.ClusterUID != cmd.ClusterUID {
				return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(in.Role.ID))
			}
		}
		if !roleHasAdmin(in.Role, cmd.ClusterUID) {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(in.Role.ID))
		}
		credWrites = []CredentialRecord{in.Credential.Clone()}
		roleWrites = []RoleRecord{in.Role.Clone()}
		c := in.Credential.Clone()
		r := in.Role.Clone()
		afterCred = &c
		afterRole = &r
	case CmdCreateCredential:
		if !initialized {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, "security is not bootstrapped")
		}
		c := cmd.CreateCredential.Credential.Clone()
		if _, exists := cs[c.ID]; exists || c.Status != CredentialActive || c.Revision != 1 || c.SecurityEpoch != nextEpoch {
			code = CodeConflict
			break
		}
		for _, id := range c.Roles {
			if _, exists := rs[id]; !exists {
				return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeNotFound, string(id))
			}
		}
		credWrites = []CredentialRecord{c}
		afterCred = &c
	case CmdRevokeCredential:
		if !initialized {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, "security is not bootstrapped")
		}
		in := cmd.RevokeCredential
		c, exists := cs[in.KeyID]
		if !exists {
			code = CodeNotFound
			break
		}
		before := c.Clone()
		beforeCred = &before
		if c.Revision != in.ExpectedRevision || c.Status == CredentialRevoked || c.Revision == ^uint64(0) {
			code = CodeConflict
			break
		}
		c.Revision++
		c.SecurityEpoch = nextEpoch
		c.Status = CredentialRevoked
		if activeAdminCount(cs, rs, &c, cmd.ClusterUID) < 1 {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(c.ID))
		}
		credWrites = []CredentialRecord{c}
		after := c.Clone()
		afterCred = &after
	case CmdReplaceCredentialRoles:
		if !initialized {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, "security is not bootstrapped")
		}
		in := cmd.ReplaceCredentialRoles
		c, exists := cs[in.KeyID]
		if !exists {
			code = CodeNotFound
			break
		}
		before := c.Clone()
		beforeCred = &before
		if c.Revision != in.ExpectedRevision || c.Status != CredentialActive || c.Revision == ^uint64(0) {
			code = CodeConflict
			break
		}
		for _, rid := range in.Roles {
			if _, exists := rs[rid]; !exists {
				return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeNotFound, string(rid))
			}
		}
		c.Roles = append([]RoleID(nil), in.Roles...)
		c.Revision++
		c.SecurityEpoch = nextEpoch
		if activeAdminCount(cs, rs, &c, cmd.ClusterUID) < 1 {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(c.ID))
		}
		credWrites = []CredentialRecord{c}
		after := c.Clone()
		afterCred = &after
	case CmdUpsertRole:
		if !initialized {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, "security is not bootstrapped")
		}
		in := cmd.UpsertRole
		current, exists := rs[in.Role.ID]
		if (exists && current.Revision != in.ExpectedRevision) || (!exists && in.ExpectedRevision != 0) || (exists && current.Revision == ^uint64(0)) {
			code = CodeConflict
			break
		}
		r := in.Role.Clone()
		for _, grant := range r.Grants {
			if grant.Resource.ClusterUID != cmd.ClusterUID {
				return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(r.ID))
			}
		}
		if !exists {
			for _, c := range credentials {
				if c.Status == CredentialActive {
					for _, rid := range c.Roles {
						if rid == r.ID {
							return MutationBatch{}, Result{}, invalidView("Role 缺失但仍被 credential 引用")
						}
					}
				}
			}
		} else {
			old := current.Clone()
			beforeRole = &old
		}
		r.Revision = in.ExpectedRevision + 1
		testRoles := make(map[RoleID]RoleRecord, len(rs)+1)
		for id, role := range rs {
			testRoles[id] = role
		}
		testRoles[r.ID] = r
		if activeAdminCount(cs, testRoles, nil, cmd.ClusterUID) < 1 {
			return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeInvalidState, string(r.ID))
		}
		roleWrites = []RoleRecord{r}
		after := r.Clone()
		afterRole = &after
	default:
		return MutationBatch{}, Result{}, invalidCommand(errors.New("不是安全定义命令"))
	}
	if code != CodeApplied {
		return reduceV3Rejected(view, meta, cmd, ctx, fingerprint, code, beforeCred, beforeRole)
	}
	allCred := make([]CredentialRecord, 0, len(cs)+len(credWrites))
	for id, c := range cs {
		if len(credWrites) > 0 && credWrites[0].ID == id {
			continue
		}
		allCred = append(allCred, c)
	}
	allCred = append(allCred, credWrites...)
	allRoles := make([]RoleRecord, 0, len(rs)+len(roleWrites))
	for id, r := range rs {
		if len(roleWrites) > 0 && roleWrites[0].ID == id {
			continue
		}
		allRoles = append(allRoles, r)
	}
	allRoles = append(allRoles, roleWrites...)
	if len(allCred) > maxSecurityCredentials || len(allRoles) > maxSecurityRoles || totalSecurityGrants(allRoles) > maxSecurityTotalGrants {
		return reduceV3Outcome(meta, cmd, ctx, fingerprint, CodeConflict, "security record budget")
	}
	digest, err := SecurityContentDigest(allCred, allRoles)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("新安全内容无效: %v", err)
	}
	nextSecurity := SecurityState{Initialized: true, Epoch: nextEpoch, Digest: digest}
	services, err := sv.ServiceInstances()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("无法完整枚举服务实例: %v", err)
	}
	if len(services) > maxServiceInstances {
		return MutationBatch{}, Result{}, invalidView("服务实例超出预算")
	}
	targets := make([]EnforcementTarget, 0, len(services))
	seenInstances := make(map[ServiceInstanceID]struct{}, len(services))
	for _, s := range services {
		if err := s.Validate(); err != nil {
			return MutationBatch{}, Result{}, invalidView("服务实例记录无效: %v", err)
		}
		if s.ClusterUID != cmd.ClusterUID {
			return MutationBatch{}, Result{}, invalidView("ServiceInstance 指向其他集群")
		}
		if _, ok := seenInstances[s.ID]; ok {
			return MutationBatch{}, Result{}, invalidView("ServiceInstances 枚举重复 instance ID")
		}
		seenInstances[s.ID] = struct{}{}
		if s.Stop == nil {
			target, err := freezeEnforcementService(view, meta, s)
			if err != nil {
				return MutationBatch{}, Result{}, err
			}
			targets = append(targets, target)
		}
	}
	ids := make([]ServiceInstanceID, len(targets))
	for i := range targets {
		ids[i] = targets[i].Instance
	}
	ids, err = canonicalInstances(ids)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("服务实例目标集合无效: %v", err)
	}
	if len(ids) > maxWorkflowTargets {
		return MutationBatch{}, Result{}, invalidView("enforcement targets 超出预算")
	}
	eview, ok := view.(EnforcementView)
	if !ok {
		return MutationBatch{}, Result{}, invalidView("安全变更需要完整 pending EnforcementView")
	}
	pending, err := eview.PendingEnforcements()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("无法完整枚举 pending enforcement: %v", err)
	}
	if err := validatePendingEnforcements(pending); err != nil {
		return MutationBatch{}, Result{}, invalidView("pending enforcement view 无效: %v", err)
	}
	if len(ids) > 0 && len(pending) >= maxPendingEnforcements {
		return reduceV3Rejected(view, meta, cmd, ctx, fingerprint, CodeConflict, nil, nil)
	}
	byID := make(map[ServiceInstanceID]EnforcementTarget, len(targets))
	for _, target := range targets {
		byID[target.Instance] = target
	}
	targets = make([]EnforcementTarget, len(ids))
	for i, id := range ids {
		targets[i] = byID[id]
	}
	res := Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position}
	enf := EnforcementRecord{ActionID: cmd.Admin.ActionID, Revision: 1, SecurityEpoch: nextEpoch, SecurityDigest: digest, CommitPosition: ctx.Position, Targets: targets}
	nextMeta := meta
	nextMeta.AppliedPosition = ctx.Position
	nextMeta.AuditSequence++
	a := AuditRecord{Sequence: nextMeta.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, ServiceRequest: ServiceControlRequestFromCommand(cmd), BeforeSecurity: securityPtr(beforeSecurity), AfterSecurity: securityPtr(nextSecurity), BeforeCredential: beforeCred, AfterCredential: afterCred, BeforeRole: beforeRole, AfterRole: afterRole, AfterEnforcement: &enf, Result: res}
	b := MutationBatch{MetaWrite: &nextMeta, SecurityWrite: &nextSecurity, CredentialWrites: credWrites, RoleWrites: roleWrites, EpochWrites: []EpochRecord{{Epoch: nextEpoch, Digest: digest, Position: ctx.Position}}, EnforcementWrites: []EnforcementRecord{enf}, AuditWrites: []AuditRecord{a}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: nextMeta.AuditSequence, FirstResult: res}}}
	if err := b.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("安全 reducer mutation 无效: %v", err)
	}
	if allowed, err := CheckActiveServiceBudget(view, b); err != nil {
		return MutationBatch{}, Result{}, invalidView("安全活动闭包预算检查失败: %v", err)
	} else if !allowed {
		return reduceV3Rejected(view, meta, cmd, ctx, fingerprint, CodeResourceLimit, nil, nil)
	}
	return b.Clone(), res, nil
}

func totalSecurityGrants(roles []RoleRecord) int {
	total := 0
	for _, role := range roles {
		total += len(role.Grants)
	}
	return total
}

func activeAdminCount(cs map[KeyID]CredentialRecord, rs map[RoleID]RoleRecord, replacement *CredentialRecord, cluster ClusterUID) int {
	n := 0
	for id, c := range cs {
		if replacement != nil && replacement.ID == id {
			c = *replacement
		}
		if c.Status != CredentialActive {
			continue
		}
		ok := false
		for _, rid := range c.Roles {
			r, found := rs[rid]
			if !found {
				continue
			}
			for _, g := range r.Grants {
				if g.Permission == PermissionCredentialManage && g.Resource.Kind == ResourceCluster && g.Resource.ClusterUID == cluster {
					ok = true
				}
			}
		}
		if ok {
			n++
		}
	}
	return n
}

func roleHasAdmin(role RoleRecord, cluster ClusterUID) bool {
	for _, g := range role.Grants {
		if g.Permission == PermissionCredentialManage && g.Resource.Kind == ResourceCluster && g.Resource.ClusterUID == cluster {
			return true
		}
	}
	return false
}
func credentialsByID(in []CredentialRecord) map[KeyID]CredentialRecord {
	m := make(map[KeyID]CredentialRecord, len(in))
	for _, x := range in {
		m[x.ID] = x
	}
	return m
}
func rolesByID(in []RoleRecord) map[RoleID]RoleRecord {
	m := make(map[RoleID]RoleRecord, len(in))
	for _, x := range in {
		m[x.ID] = x
	}
	return m
}
func validatePendingEnforcements(records []EnforcementRecord) error {
	if len(records) > maxPendingEnforcements {
		return errors.New("pending enforcement 超过64")
	}
	seen := make(map[ActionID]struct{}, len(records))
	for _, r := range records {
		if err := r.Validate(); err != nil {
			return err
		}
		if r.Status() != WorkflowPending {
			return errors.New("pending index 包含已完成 enforcement")
		}
		if _, ok := seen[r.ActionID]; ok {
			return errors.New("pending enforcement 重复 ActionID")
		}
		seen[r.ActionID] = struct{}{}
	}
	return nil
}
func securityPtr(s SecurityState) *SecurityState { return &s }
func nilInterface(v any) bool {
	if v == nil {
		return true
	}
	return false
}

func reduceV3Rejected(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte, code ResultCode, beforeCred *CredentialRecord, beforeRole *RoleRecord) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position}
	a := AuditRecord{Sequence: result.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), BeforeCredential: beforeCred, AfterCredential: beforeCred, BeforeRole: beforeRole, AfterRole: beforeRole, Result: result}
	if beforeCred == nil && beforeRole == nil {
		s, ok := view.(SecurityView)
		if !ok {
			return MutationBatch{}, Result{}, invalidView("SecurityView 缺失")
		}
		security, found := s.Security()
		if found {
			a.BeforeSecurity = securityPtr(security)
			a.AfterSecurity = securityPtr(security)
		}
	}
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	b := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{a}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fp, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if err := b.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("拒绝安全 mutation 无效: %v", err)
	}
	return b, result, nil
}
func reduceV3ActionConflict(view ReadView, meta StateMeta, cmd Command, ctx ApplyContext, fp [32]byte) (MutationBatch, Result, error) {
	if meta.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	receipt, ok := view.Action(cmd.Admin.ActionID)
	if !ok || receipt.Fingerprint == ([32]byte{}) {
		return MutationBatch{}, Result{}, invalidView("v3 action 冲突缺少原始 receipt")
	}
	result := Result{Code: CodeConflict, ActionID: cmd.Admin.ActionID, AuditSequence: meta.AuditSequence + 1, AppliedPosition: ctx.Position}
	summary := ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: receipt.Fingerprint, AttemptedFingerprint: fp}
	audit := AuditRecord{Sequence: result.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fp, ServiceRequest: ServiceControlRequestFromCommand(cmd), ActionConflict: &summary, Result: result}
	next := meta
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	b := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
	if err := b.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("v3 action conflict mutation 无效: %v", err)
	}
	return b.Clone(), result, nil
}

// freezeEnforcementService保存安全提交时完整授权集合版本；后续grant/退休不能缩小已冻结用途。
func freezeEnforcementService(view ReadView, state StateMeta, service ServiceInstanceRecord) (EnforcementTarget, error) {
	lifecycle, ok := view.(ServiceLifecycleView)
	if !ok || nilInterface(lifecycle) {
		return EnforcementTarget{}, invalidView("安全冻结缺ServiceLifecycleView")
	}
	ledger, found := lifecycle.ServiceGrantLedger(service.ID)
	if !found || ledger.Validate() != nil || ledger.Claim.Instance != service.ID || ledger.Claim.PublicKey != service.PublicKey || ledger.Claim.ClusterUID != state.ClusterUID || ledger.Claim.MetaGroupUID != state.MetaGroupUID || ledger.Claim.Position.Compare(service.RegisteredPosition) >= 0 || service.RegisteredPosition.Compare(state.AppliedPosition) > 0 || ledger.Latest.Position.Compare(state.AppliedPosition) > 0 || ledger.FrozenBy.Position.Compare(state.AppliedPosition) > 0 {
		return EnforcementTarget{}, invalidView("安全冻结的服务原始授权账本缺失或损坏")
	}
	required := uint8(AuthorityManagement)
	if len(ledger.Targets) > 0 {
		required |= uint8(AuthorityData)
	}
	return EnforcementTarget{Instance: service.ID, RequiredUse: required, GrantSetDigest: ledger.Digest}, nil
}
