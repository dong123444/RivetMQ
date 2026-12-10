package meta

import (
	"fmt"
	"math"
	"sort"
)

// genesisCatalogMutation 从同一批 Genesis 节点写入构建初始当前目录。
func genesisCatalogMutation(batch *MutationBatch) error {
	if batch == nil || batch.MetaWrite == nil || batch.InitialCatalogWrite == nil {
		return fmt.Errorf("Genesis 当前目录缺少 Meta 或 InitialCatalog")
	}
	catalog := batch.InitialCatalogWrite
	attrs := make([]NodeAttributes, 0, len(catalog.Members))
	nodes := make(map[NodeUID]NodeRecord, len(batch.NodeWrites))
	for _, node := range batch.NodeWrites {
		nodes[node.UID] = node
	}
	for _, member := range catalog.Members {
		_, ok := nodes[member.NodeUID]
		if !ok {
			return fmt.Errorf("Genesis 当前目录缺少节点 %q", member.NodeUID)
		}
		attrs = append(attrs, NodeAttributes{NodeUID: member.NodeUID, NodeRevision: 1, Roles: member.Roles, FaultDomain: member.FaultDomain})
	}
	sort.Slice(attrs, func(i, j int) bool { return attrs[i].NodeUID < attrs[j].NodeUID })
	current := make([]CatalogNode, 0, len(attrs))
	for _, attr := range attrs {
		current = append(current, CatalogNode{Node: nodes[attr.NodeUID], Attributes: attr})
	}
	digest, err := CatalogCurrentDigest(current)
	if err != nil {
		return err
	}
	attrsHash, err := CatalogAttributesDigest(attrs)
	if err != nil {
		return err
	}
	feature := CatalogFeature{Revision: 1, CommitPosition: batch.MetaWrite.GenesisPosition, AttributesHash: attrsHash}
	bootstrap := CatalogBootstrapSnapshot{Attributes: attrs}
	state := CatalogState{Revision: 1, NodeCount: uint32(len(attrs)), ContentDigest: digest, CommitPosition: batch.MetaWrite.GenesisPosition}
	batch.CatalogFeatureWrite = &feature
	batch.CatalogBootstrapWrite = &bootstrap
	batch.CatalogAttributeWrites = attrs
	batch.CatalogStateWrite = &state
	return nil
}

// evolveNodeCatalogMutation 将成功节点更新与目录 revision、属性和审计绑定为一个候选写集。
func evolveNodeCatalogMutation(view ReadView, batch *MutationBatch) error {
	if batch == nil || batch.MetaWrite == nil || len(batch.AuditWrites) != 1 || len(batch.NodeWrites) == 0 {
		return nil
	}
	audit := &batch.AuditWrites[0]
	if audit.Result.Code != CodeApplied || (audit.Kind != CmdActivateNode && audit.Kind != CmdUpdateNodeEndpoints) {
		return nil
	}
	catalog, ok := view.(CatalogView)
	if !ok || nilReadView(catalog) {
		return nil
	}
	_, enabled := catalog.CatalogFeature()
	if !enabled {
		return nil
	}
	if err := ValidateCurrentCatalog(catalog); err != nil {
		return err
	}
	state, found := catalog.CatalogState()
	if !found {
		return fmt.Errorf("CatalogState 缺失")
	}
	if len(batch.NodeWrites) != 1 || audit.BeforeNode == nil || audit.AfterNode == nil {
		return fmt.Errorf("节点目录演进缺少唯一节点及审计前后态")
	}
	if state.Revision == math.MaxUint64 {
		before := audit.BeforeNode.Clone()
		audit.AfterNode = &before
		audit.Result.Code = CodeInvalidState
		audit.Result.Revision = audit.BeforeNode.Revision
		batch.NodeWrites = nil
		batch.CatalogAttributeWrites = nil
		batch.CatalogStateWrite = nil
		for i := range batch.ActionWrites {
			batch.ActionWrites[i].FirstResult = audit.Result
		}
		return nil
	}
	node := batch.NodeWrites[0]
	if node.UID != audit.AfterNode.UID || node.Revision != audit.AfterNode.Revision {
		return fmt.Errorf("节点目录演进写集与审计不匹配")
	}
	attr, exists := catalog.CatalogAttributes(node.UID)
	if !exists {
		return fmt.Errorf("节点目录属性缺失: %q", node.UID)
	}
	attr.NodeRevision = node.Revision
	current, err := catalog.CatalogCurrentNodes()
	if err != nil {
		return err
	}
	for i := range current {
		if current[i].Node.UID == node.UID {
			current[i].Node = node
			current[i].Attributes = attr
		}
	}
	digest, err := CatalogCurrentDigest(current)
	if err != nil {
		return err
	}
	next := CatalogState{Revision: state.Revision + 1, NodeCount: uint32(len(current)), ContentDigest: digest, LastActionID: audit.Context.ActionID, CommitPosition: audit.Position}
	batch.CatalogAttributeWrites = append(batch.CatalogAttributeWrites, attr)
	batch.CatalogStateWrite = &next
	audit.AfterCatalogState = &next
	return nil
}

func reduceEnableControlCatalog(view ReadView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	catalog, ok := view.(CatalogView)
	if !ok || nilReadView(catalog) {
		return MutationBatch{}, Result{}, invalidView("控制目录命令要求 CatalogView")
	}
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	if err := validateCurrentCatalog(catalog); err != nil {
		return MutationBatch{}, Result{}, err
	}
	if receipt, exists := view.Action(cmd.Admin.ActionID); exists {
		return replayCatalogAction(view, catalog, logical, cmd, ctx, fingerprint, receipt)
	}
	return reduceFirstCatalogEnable(catalog, logical, cmd, ctx, fingerprint)
}

func replayCatalogAction(view ReadView, catalog CatalogView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, receipt ActionReceipt) (MutationBatch, Result, error) {
	if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > logical.AuditSequence {
		return MutationBatch{}, Result{}, invalidView("目录 ActionReceipt key 或序号无效")
	}
	audit, found := view.Audit(receipt.AuditSequence)
	if !found || audit.Sequence != receipt.AuditSequence || audit.Context.ActionID != receipt.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Validate() != nil {
		return MutationBatch{}, Result{}, invalidView("目录 ActionReceipt 与首次审计不匹配")
	}
	if err := validateStoredAudit(audit, logical); err != nil {
		return MutationBatch{}, Result{}, err
	}
	if receipt.Fingerprint != fingerprint {
		if logical.AuditSequence == ^uint64(0) {
			return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
		}
		return catalogConflict(logical, cmd, ctx, fingerprint, receipt.Fingerprint)
	}
	if audit.Kind != CmdEnableControlCatalog || audit.Context.Principal != cmd.Admin.Principal || audit.Context.Reason != cmd.Admin.Reason {
		return MutationBatch{}, Result{}, invalidView("目录首次审计语义与重放命令不匹配")
	}
	if receipt.FirstResult.Code == CodeApplied {
		feature, ok := catalog.CatalogFeature()
		if !ok || feature.Revision != 1 || feature.EnableActionID != receipt.ActionID || feature.CommitPosition != audit.Position || audit.AfterCatalog == nil || feature.AttributesHash != audit.AfterCatalog.AttributesHash {
			return MutationBatch{}, Result{}, invalidView("目录首次成功回执与 feature 不一致")
		}
		bootstrap, ok := catalog.CatalogBootstrap()
		if !ok || bootstrap.Validate() != nil || len(bootstrap.Attributes) != len(cmd.EnableControlCatalog.Attributes) {
			return MutationBatch{}, Result{}, invalidView("目录 bootstrap 快照缺失或损坏")
		}
		stored := make([]NodeAttributes, len(cmd.EnableControlCatalog.Attributes))
		for i, want := range cmd.EnableControlCatalog.Attributes {
			if bootstrap.Attributes[i] != want {
				return MutationBatch{}, Result{}, invalidView("目录首次回执的 bootstrap 属性不匹配: %q", want.NodeUID)
			}
			stored[i] = bootstrap.Attributes[i]
		}
		digest, err := CatalogAttributesDigest(stored)
		if err != nil || digest != feature.AttributesHash {
			return MutationBatch{}, Result{}, invalidView("目录 bootstrap 属性与首次 feature 摘要不匹配")
		}
		if _, ok := catalog.CatalogState(); !ok {
			return MutationBatch{}, Result{}, invalidView("目录 CatalogState 缺失")
		}
	}
	result := receipt.FirstResult
	if result.Code == CodeApplied {
		result.Code = CodeAlreadyApplied
	}
	next := logical
	next.AppliedPosition = ctx.Position
	batch := MutationBatch{MetaWrite: &next}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("目录重放 mutation 无效: %v", err)
	}
	return batch.Clone(), result, nil
}

func reduceFirstCatalogEnable(view CatalogView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	attrs := cmd.EnableControlCatalog.Attributes
	feature, enabled := view.CatalogFeature()
	if !enabled && feature != (CatalogFeature{}) {
		return MutationBatch{}, Result{}, invalidView("未启用状态携带非零 CatalogFeature")
	}
	if enabled && (feature.Revision != 1 || feature.CommitPosition.Index == 0 || feature.AttributesHash == ([32]byte{})) {
		return MutationBatch{}, Result{}, invalidView("已存在的目录 feature 损坏")
	}
	currentRevision := uint64(0)
	if enabled {
		currentRevision = feature.Revision
	}
	var code ResultCode
	if cmd.EnableControlCatalog.ExpectedFeatureRevision != currentRevision {
		code = CodeStaleFence
	} else if enabled {
		code = CodeInvalidState
	}
	var nodes []NodeRecord
	var voters []NodeUID
	if code == "" {
		var err error
		nodes, err = view.CatalogNodes()
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("读取完整节点目录失败: %v", err)
		}
		voters, err = view.MetaVoterNodes()
		if err != nil {
			return MutationBatch{}, Result{}, invalidView("读取初始 Meta voters 失败: %v", err)
		}
		code, err = validateInitialCatalog(attrs, nodes, voters)
		if err != nil {
			return MutationBatch{}, Result{}, err
		}
	}
	if code == "" {
		code = CodeApplied
	}
	if code != CodeApplied {
		return catalogOutcome(logical, cmd, ctx, fingerprint, code, nil, nil)
	}
	digest, err := CatalogAttributesDigest(attrs)
	if err != nil {
		return MutationBatch{}, Result{}, invalidCommand(err)
	}
	next := logical
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	result := Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, Revision: 1}
	feature = CatalogFeature{Revision: 1, EnableActionID: cmd.Admin.ActionID, CommitPosition: ctx.Position, AttributesHash: digest}
	summary := CatalogAuditSummary{Revision: 1, NodeCount: uint32(len(attrs)), AttributesHash: digest}
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, AfterCatalog: &summary, Result: result}
	bootstrap := CatalogBootstrapSnapshot{Attributes: append([]NodeAttributes(nil), attrs...)}
	currentNodes := make([]CatalogNode, len(attrs))
	for i, attr := range attrs {
		node, found := view.Node(attr.NodeUID)
		if !found || node.Revision != attr.NodeRevision || node.State != NodeActive {
			return MutationBatch{}, Result{}, invalidView("启用目录时 NodeRecord 与属性不匹配: %q", attr.NodeUID)
		}
		currentNodes[i] = CatalogNode{Node: node, Attributes: attr}
	}
	currentDigest, err := CatalogCurrentDigest(currentNodes)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("计算目录初始 current digest 失败: %v", err)
	}
	state := CatalogState{Revision: 1, NodeCount: uint32(len(attrs)), ContentDigest: currentDigest, LastActionID: cmd.Admin.ActionID, CommitPosition: ctx.Position}
	audit.AfterCatalogState = &state
	batch := MutationBatch{MetaWrite: &next, CatalogFeatureWrite: &feature, CatalogAttributeWrites: append([]NodeAttributes(nil), attrs...), CatalogBootstrapWrite: &bootstrap, CatalogStateWrite: &state, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法目录启用 mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func validateInitialCatalog(attrs []NodeAttributes, nodes []NodeRecord, voters []NodeUID) (ResultCode, error) {
	nodeByUID := make(map[NodeUID]NodeRecord, len(nodes))
	for _, node := range nodes {
		if err := node.Validate(); err != nil {
			return "", invalidView("CatalogNodes 返回损坏 NodeRecord: %v", err)
		}
		if _, exists := nodeByUID[node.UID]; exists {
			return "", invalidView("CatalogNodes 重复 Node UID: %q", node.UID)
		}
		nodeByUID[node.UID] = node
	}
	if len(attrs) != len(nodes) {
		return CodeConflict, nil
	}
	for _, attr := range attrs {
		if _, exists := nodeByUID[attr.NodeUID]; !exists {
			return CodeConflict, nil
		}
	}
	voterSet := make(map[NodeUID]struct{}, len(voters))
	for _, voter := range voters {
		if _, exists := voterSet[voter]; exists {
			return "", invalidView("Meta voters 重复 Node UID: %q", voter)
		}
		if _, exists := nodeByUID[voter]; !exists {
			return "", invalidView("Meta voter 缺少 NodeRecord: %q", voter)
		}
		voterSet[voter] = struct{}{}
	}
	if len(voterSet) == 0 {
		return CodeConflict, nil
	}
	for _, attr := range attrs {
		node, exists := nodeByUID[attr.NodeUID]
		if !exists {
			return CodeConflict, nil
		}
		if node.State != NodeActive {
			return CodeInvalidState, nil
		}
		if node.Revision != attr.NodeRevision {
			return CodeStaleFence, nil
		}
		_, isVoter := voterSet[attr.NodeUID]
		if isVoter && attr.Roles&NodeRoleController == 0 || !isVoter && attr.Roles&NodeRoleController != 0 {
			return CodeConflict, nil
		}
	}
	return "", nil
}

func catalogOutcome(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, code ResultCode, conflict *ActionConflictSummary, after *CatalogAuditSummary) (MutationBatch, Result, error) {
	if logical.AuditSequence == ^uint64(0) {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	next := logical
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position}
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, ActionConflict: conflict, AfterCatalog: after, Result: result}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
	if conflict == nil {
		batch.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}}
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成了不合法目录结果 mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func catalogConflict(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint, original [32]byte) (MutationBatch, Result, error) {
	return catalogOutcome(logical, cmd, ctx, fingerprint, CodeConflict, &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: original, AttemptedFingerprint: fingerprint}, nil)
}

func catalogRejectLegacyNodeWrite(view ReadView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	var before *NodeRecord
	var after *NodeRecord
	var uid NodeUID
	switch cmd.Kind {
	case CmdRegisterNode:
		uid = cmd.RegisterNode.Node.UID
	case CmdUpdateNodeEndpoints:
		uid = cmd.UpdateNodeEndpoints.NodeUID
	default:
		return MutationBatch{}, Result{}, invalidCommand(fmt.Errorf("不支持的旧节点写命令 %s", cmd.Kind))
	}
	node, found, err := readOptionalNode(view, uid)
	if err != nil {
		return MutationBatch{}, Result{}, err
	}
	if found {
		before, after = nodePtr(node), nodePtr(node)
	}
	base := resultForCommand(cmd, CodeInvalidState, ctx.Position)
	base.Revision = node.Revision
	batch, result := adminBatch(MutationBatch{}, logical, cmd, ctx, fingerprint, base, before, after, nil, nil)
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("目录启用后旧节点写拒绝 mutation 无效: %v", err)
	}
	return batch.Clone(), result, nil
}

func catalogFeatureEnabled(view ReadView) (bool, error) {
	catalog, ok := view.(CatalogView)
	if !ok || nilReadView(catalog) {
		return false, invalidView("节点与 placement 门禁要求可验证的 CatalogView")
	}
	if err := validateCurrentCatalog(catalog); err != nil {
		return false, err
	}
	feature, found := catalog.CatalogFeature()
	if !found {
		if feature != (CatalogFeature{}) {
			return false, invalidView("未启用状态携带非零 CatalogFeature")
		}
		return false, nil
	}
	if err := ValidateCurrentCatalog(catalog); err != nil {
		return false, err
	}
	nodes, err := catalog.CatalogCurrentNodes()
	if err != nil || len(nodes) == 0 {
		return false, invalidView("读取当前目录节点失败或为空: %v", err)
	}
	voters, err := catalog.MetaVoterNodes()
	if err != nil || len(voters) == 0 {
		return false, invalidView("读取 Meta voter 清单失败或为空: %v", err)
	}
	voterSet := make(map[NodeUID]struct{}, len(voters))
	for _, voter := range voters {
		if _, exists := voterSet[voter]; exists {
			return false, invalidView("Meta voter Node UID 重复: %q", voter)
		}
		voterSet[voter] = struct{}{}
	}
	for _, entry := range nodes {
		if err := entry.Node.Validate(); err != nil || entry.Attributes.Validate() != nil {
			return false, invalidView("当前 CatalogNode 损坏: %q", entry.Node.UID)
		}
		_, isVoter := voterSet[entry.Node.UID]
		if isVoter && entry.Attributes.Roles&NodeRoleController == 0 || !isVoter && entry.Attributes.Roles&NodeRoleController != 0 {
			return false, invalidView("Controller 角色与 Meta voter 不匹配: %q", entry.Node.UID)
		}
	}
	return true, nil
}
