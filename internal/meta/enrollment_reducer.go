package meta

import (
	"math"
	"sort"
)

func reduceEnrollDataNode(view EnrollmentView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte) (MutationBatch, Result, error) {
	if logical.AuditSequence == math.MaxUint64 {
		return MutationBatch{}, Result{}, invalidView("AuditSequence 溢出")
	}
	if receipt, exists := view.Action(cmd.Admin.ActionID); exists {
		return replayEnrollDataNode(view, logical, cmd, ctx, fingerprint, receipt)
	}
	if err := validateCurrentCatalog(view); err != nil {
		return MutationBatch{}, Result{}, err
	}
	feature, enabled := view.CatalogFeature()
	state, stateExists := view.CatalogState()
	if !enabled || !stateExists || feature.Revision != 1 {
		return enrollmentOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, nil, nil)
	}
	if state.Revision == math.MaxUint64 {
		return enrollmentOutcome(logical, cmd, ctx, fingerprint, CodeInvalidState, nil, nil)
	}
	current, err := view.CatalogCurrentNodes()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("读取当前目录失败: %v", err)
	}
	intents, err := view.EnrollmentIntents()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("读取登记历史失败: %v", err)
	}
	indexes, err := view.EnrollmentNodeIndexes()
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("读取活动登记索引失败: %v", err)
	}
	input := cmd.EnrollDataNode
	code := ResultCode("")
	if len(current) >= 64 || len(current) >= 1024 || len(indexes) >= 64 || len(intents) >= 1024 {
		code = CodeInvalidState
	} else if view.IDUsed(UsedID{Kind: IDNode, Value: string(input.NodeUID)}) {
		code = CodeConflict
	} else if _, exists := view.EnrollmentOperationForNode(input.NodeUID); exists {
		code = CodeConflict
	} else if _, exists := view.Node(input.NodeUID); exists {
		code = CodeConflict
	}
	if code != "" {
		return enrollmentOutcome(logical, cmd, ctx, fingerprint, code, nil, nil)
	}
	node := NodeRecord{UID: input.NodeUID, Revision: 1, Endpoints: input.Endpoints, Binding: input.Binding, State: NodeJoining}
	attr := NodeAttributes{NodeUID: input.NodeUID, NodeRevision: 1, Roles: NodeRoleData, FaultDomain: input.FaultDomain}
	updated := append(append([]CatalogNode(nil), current...), CatalogNode{Node: node, Attributes: attr})
	// current 节点已经按 UID 排序；新 UID 按固定插入位置保持摘要的规范顺序。
	sort.Slice(updated, func(i, j int) bool { return updated[i].Node.UID < updated[j].Node.UID })
	digest, err := CatalogCurrentDigest(updated)
	if err != nil {
		return MutationBatch{}, Result{}, invalidView("登记后当前目录摘要无效: %v", err)
	}
	intent := EnrollmentIntent{ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, OperationID: cmd.Admin.ActionID, NodeUID: input.NodeUID, RequestFingerprint: fingerprint, BindingDigest: EnrollmentBindingDigest(input.Binding), Request: *input, CommitPosition: ctx.Position}
	execution := EnrollmentExecution{OperationID: cmd.Admin.ActionID, Revision: 1, Phase: EnrollmentPhaseEnrolled, CommitPosition: ctx.Position}
	index := EnrollmentNodeIndex{NodeUID: input.NodeUID, OperationID: cmd.Admin.ActionID}
	if err := intent.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成无效 intent: %v", err)
	}
	if err := execution.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成无效 execution: %v", err)
	}
	if err := index.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成无效 UID 索引: %v", err)
	}
	state = CatalogState{Revision: state.Revision + 1, NodeCount: uint32(len(updated)), ContentDigest: digest, LastActionID: cmd.Admin.ActionID, CommitPosition: ctx.Position}
	next := logical
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	result := Result{Code: CodeApplied, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, NodeUID: input.NodeUID, Revision: 1}
	summary := EnrollmentAuditSummary{NodeUID: input.NodeUID, NodeRevision: 1, RequestFingerprint: fingerprint, BindingDigest: intent.BindingDigest}
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, AfterEnrollment: &summary, AfterCatalogState: &state, Result: result}
	batch := MutationBatch{MetaWrite: &next, NodeWrites: []NodeRecord{node}, UsedIDWrites: []UsedID{{Kind: IDNode, Value: string(input.NodeUID)}}, CatalogAttributeWrites: []NodeAttributes{attr}, CatalogStateWrite: &state, EnrollmentIntentWrites: []EnrollmentIntent{intent}, EnrollmentExecutionWrites: []EnrollmentExecution{execution}, EnrollmentNodeIndexWrites: []EnrollmentNodeIndex{index}, AuditWrites: []AuditRecord{audit}, ActionWrites: []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}}}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("Reducer 生成无效登记 mutation: %v", err)
	}
	return batch.Clone(), result, nil
}

func replayEnrollDataNode(view EnrollmentView, logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, receipt ActionReceipt) (MutationBatch, Result, error) {
	if receipt.ActionID != cmd.Admin.ActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > logical.AuditSequence {
		return MutationBatch{}, Result{}, invalidView("登记 ActionReceipt key 或序号无效")
	}
	audit, found := view.Audit(receipt.AuditSequence)
	if !found || audit.Sequence != receipt.AuditSequence || audit.Context.ActionID != receipt.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Validate() != nil || validateStoredAudit(audit, logical) != nil {
		return MutationBatch{}, Result{}, invalidView("登记 ActionReceipt 与首次审计不匹配")
	}
	if receipt.Fingerprint != fingerprint {
		return enrollmentOutcome(logical, cmd, ctx, fingerprint, CodeConflict, &ActionConflictSummary{ActionID: cmd.Admin.ActionID, OriginalFingerprint: receipt.Fingerprint, AttemptedFingerprint: fingerprint}, nil)
	}
	if audit.Kind != CmdEnrollDataNode || audit.Context.Principal != cmd.Admin.Principal || audit.Context.Reason != cmd.Admin.Reason {
		return MutationBatch{}, Result{}, invalidView("登记首次审计语义与重放命令不匹配")
	}
	if receipt.FirstResult.Code == CodeApplied {
		if err := validateCurrentCatalog(view); err != nil {
			return MutationBatch{}, Result{}, err
		}
		intent, ok := view.EnrollmentIntent(receipt.ActionID)
		execution, executionOK := view.EnrollmentExecution(receipt.ActionID)
		indexID, indexOK := view.EnrollmentOperationForNode(cmd.EnrollDataNode.NodeUID)
		node, nodeOK := view.Node(cmd.EnrollDataNode.NodeUID)
		attr, attrOK := view.CatalogAttributes(cmd.EnrollDataNode.NodeUID)
		originalCmd := Command{Kind: CmdEnrollDataNode, ClusterUID: intent.ClusterUID, MetaGroupUID: intent.MetaGroupUID, Admin: &audit.Context, EnrollDataNode: &intent.Request}
		originalFingerprint, fpErr := AdminFingerprint(originalCmd)
		if !ok || intent.Validate() != nil || fpErr != nil || originalFingerprint != intent.RequestFingerprint || intent.Request != *cmd.EnrollDataNode || !executionOK || execution.Validate() != nil || execution.OperationID != intent.OperationID || execution.CommitPosition != intent.CommitPosition || !indexOK || indexID != receipt.ActionID || !nodeOK || (node.State != NodeJoining && node.State != NodeActive) || node.Revision < 1 || !attrOK || attr.NodeUID != node.UID || attr.NodeRevision != node.Revision || attr.Roles != NodeRoleData || attr.FaultDomain != intent.Request.FaultDomain || intent.ClusterUID != logical.ClusterUID || intent.MetaGroupUID != logical.MetaGroupUID || intent.NodeUID != cmd.EnrollDataNode.NodeUID || intent.CommitPosition != audit.Position || intent.RequestFingerprint != fingerprint || intent.BindingDigest != EnrollmentBindingDigest(intent.Request.Binding) {
			return MutationBatch{}, Result{}, invalidView("登记成功回执与 intent、execution、索引或节点不匹配")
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
		return MutationBatch{}, Result{}, invalidView("登记重放 mutation 无效: %v", err)
	}
	return batch, result, nil
}

func enrollmentOutcome(logical StateMeta, cmd Command, ctx ApplyContext, fingerprint [32]byte, code ResultCode, conflict *ActionConflictSummary, summary *EnrollmentAuditSummary) (MutationBatch, Result, error) {
	next := logical
	next.AppliedPosition = ctx.Position
	next.AuditSequence++
	result := Result{Code: code, ActionID: cmd.Admin.ActionID, AuditSequence: next.AuditSequence, AppliedPosition: ctx.Position, NodeUID: cmd.EnrollDataNode.NodeUID}
	audit := AuditRecord{Sequence: next.AuditSequence, Position: ctx.Position, Context: *cmd.Admin, Kind: cmd.Kind, Fingerprint: fingerprint, ActionConflict: conflict, AfterEnrollment: summary, Result: result}
	batch := MutationBatch{MetaWrite: &next, AuditWrites: []AuditRecord{audit}}
	if conflict == nil {
		batch.ActionWrites = []ActionReceipt{{ActionID: cmd.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: next.AuditSequence, FirstResult: result}}
	}
	if err := batch.Validate(); err != nil {
		return MutationBatch{}, Result{}, invalidView("登记结果 mutation 无效: %v", err)
	}
	return batch.Clone(), result, nil
}

// ValidateCurrentCatalog 独立校验当前目录及其持久化来源和演进历史。
func ValidateCurrentCatalog(view CatalogView) error {
	feature, enabled := view.CatalogFeature()
	bootstrap, hasBootstrap := view.CatalogBootstrap()
	state, hasState := view.CatalogState()
	if !enabled {
		if feature != (CatalogFeature{}) || hasBootstrap || hasState {
			return invalidView("目录未启用却携带非零 feature/bootstrap/current 状态")
		}
		if view.Meta().InitialCatalogPresent {
			return invalidView("Genesis InitialCatalog 存在但当前目录缺失")
		}
		if enrollment, ok := view.(EnrollmentView); ok && !nilReadView(enrollment) {
			intents, err := enrollment.EnrollmentIntents()
			if err != nil || len(intents) != 0 {
				return invalidView("目录未启用却存在登记 intent")
			}
			executions, err := enrollment.EnrollmentExecutions()
			if err != nil || len(executions) != 0 {
				return invalidView("目录未启用却存在登记 execution")
			}
			indexes, err := enrollment.EnrollmentNodeIndexes()
			if err != nil || len(indexes) != 0 {
				return invalidView("目录未启用却存在登记 UID 索引")
			}
		}
		return nil
	}
	if feature.Revision != 1 || feature.CommitPosition.Index == 0 || feature.CommitPosition.Ordinal != 0 || feature.AttributesHash == ([32]byte{}) || !hasBootstrap || !hasState || bootstrap.Validate() != nil || state.Validate() != nil {
		return invalidView("目录 feature、bootstrap 或 current state 缺失/损坏")
	}
	bootstrapDigest, err := CatalogAttributesDigest(bootstrap.Attributes)
	if err != nil || bootstrapDigest != feature.AttributesHash {
		return invalidView("bootstrap 与原始 feature 摘要不匹配")
	}
	meta := view.Meta()
	if meta.Validate() != nil || meta == (StateMeta{}) {
		return invalidView("目录 Meta 无效")
	}
	genesisCatalog, genesisBacked := view.(InitialCatalogView)
	initial, hasInitial := InitialCatalog{}, false
	if genesisBacked {
		initial, hasInitial = genesisCatalog.InitialCatalog()
	}
	genesis := feature.EnableActionID == "" && feature.CommitPosition == meta.GenesisPosition && hasInitial && meta.InitialCatalogPresent
	if genesis {
		initialDigest, err := initial.Digest()
		if err != nil || initial.ClusterUID != meta.ClusterUID || initial.MetaGroupUID != meta.MetaGroupUID || initialDigest != meta.BootstrapDigest || len(initial.Members) != len(bootstrap.Attributes) {
			return invalidView("Genesis InitialCatalog 与 feature/bootstrap 不匹配")
		}
		want := make(map[NodeUID]NodeAttributes, len(initial.Members))
		for _, m := range initial.Members {
			want[m.NodeUID] = NodeAttributes{NodeUID: m.NodeUID, NodeRevision: 1, Roles: m.Roles, FaultDomain: m.FaultDomain}
		}
		for _, a := range bootstrap.Attributes {
			if x, ok := want[a.NodeUID]; !ok || a != x {
				return invalidView("Genesis bootstrap 属性与 InitialCatalog 不匹配")
			}
		}
		attrDigest, err := CatalogAttributesDigest(bootstrap.Attributes)
		if err != nil || attrDigest != feature.AttributesHash {
			return invalidView("Genesis bootstrap 属性与 feature 摘要不匹配")
		}
	} else {
		if feature.EnableActionID == "" {
			return invalidView("空 enable action 仅允许精确 Genesis 来源")
		}
		receipt, ok := view.Action(feature.EnableActionID)
		if !ok || receipt.ActionID != feature.EnableActionID || receipt.AuditSequence == 0 || receipt.AuditSequence > meta.AuditSequence || receipt.FirstResult.Code != CodeApplied {
			return invalidView("目录 feature 缺少有效首次回执")
		}
		audit, ok := view.Audit(receipt.AuditSequence)
		if !ok || audit.Sequence != receipt.AuditSequence || audit.Context.ActionID != receipt.ActionID || audit.Fingerprint != receipt.Fingerprint || audit.Result != receipt.FirstResult || audit.Kind != CmdEnableControlCatalog || audit.Position != feature.CommitPosition || audit.Position != receipt.FirstResult.AppliedPosition || audit.AfterCatalog == nil || audit.AfterCatalog.Revision != feature.Revision || audit.AfterCatalog.AttributesHash != feature.AttributesHash || audit.AfterCatalog.NodeCount != uint32(len(bootstrap.Attributes)) || audit.Validate() != nil || validateStoredAudit(audit, meta) != nil {
			return invalidView("目录 feature 与首次回执/审计链不匹配")
		}
	}
	current, err := view.CatalogCurrentNodes()
	if err != nil || len(current) != int(state.NodeCount) || len(current) > 1024 {
		return invalidView("当前目录读取失败或数量与 CatalogState 不匹配: %v", err)
	}
	digest, err := CatalogCurrentDigest(current)
	if err != nil || digest != state.ContentDigest {
		return invalidView("当前目录内容摘要不匹配")
	}
	bootstrapByUID := make(map[NodeUID]NodeAttributes, len(bootstrap.Attributes))
	for _, attr := range bootstrap.Attributes {
		if _, exists := bootstrapByUID[attr.NodeUID]; exists {
			return invalidView("bootstrap NodeUID 重复: %q", attr.NodeUID)
		}
		bootstrapByUID[attr.NodeUID] = attr
	}
	currentByUID := make(map[NodeUID]CatalogNode, len(current))
	for _, entry := range current {
		if entry.Node.State != NodeJoining && entry.Node.State != NodeActive {
			return invalidView("当前目录节点状态不允许")
		}
		if _, exists := currentByUID[entry.Node.UID]; exists {
			return invalidView("当前目录 NodeUID 重复: %q", entry.Node.UID)
		}
		currentByUID[entry.Node.UID] = entry
		if entry.Node.State != NodeJoining && entry.Node.State != NodeActive {
			return invalidView("当前目录节点状态非法: %q", entry.Node.UID)
		}
		if !view.IDUsed(UsedID{Kind: IDNode, Value: string(entry.Node.UID)}) {
			return invalidView("当前目录缺少永久 Node UID 保留: %q", entry.Node.UID)
		}
	}
	voters, err := view.MetaVoterNodes()
	if err != nil || len(voters) == 0 {
		return invalidView("读取 Meta voter 失败或为空: %v", err)
	}
	voterSet := make(map[NodeUID]struct{}, len(voters))
	for _, uid := range voters {
		if _, exists := voterSet[uid]; exists {
			return invalidView("Meta voter NodeUID 重复: %q", uid)
		}
		entry, exists := currentByUID[uid]
		if !exists {
			return invalidView("Meta voter 缺少 current CatalogNode: %q", uid)
		}
		if entry.Attributes.Roles&NodeRoleController == 0 {
			return invalidView("Meta voter 缺少 controller 角色: %q", uid)
		}
		voterSet[uid] = struct{}{}
	}
	for uid, entry := range currentByUID {
		_, isVoter := voterSet[uid]
		if isVoter != (entry.Attributes.Roles&NodeRoleController != 0) {
			return invalidView("Controller 角色与 Meta voter 集合不一致: %q", uid)
		}
	}
	for uid, original := range bootstrapByUID {
		entry, exists := currentByUID[uid]
		if !exists || entry.Node.Revision < original.NodeRevision || entry.Attributes.Roles != original.Roles || entry.Attributes.FaultDomain != original.FaultDomain || entry.Attributes.NodeRevision != entry.Node.Revision {
			return invalidView("bootstrap 节点缺失、属性改变或 revision 回退: %q", uid)
		}
	}
	if state.Revision == 1 {
		legacyEnable := !genesis && feature.EnableActionID != "" && state.LastActionID == feature.EnableActionID
		if (!genesis && !legacyEnable) || genesis && state.LastActionID != "" || state.NodeCount != uint32(len(bootstrap.Attributes)) || len(current) != len(bootstrap.Attributes) || state.CommitPosition != feature.CommitPosition {
			return invalidView("revision 1 CatalogState 与 bootstrap/feature 不匹配")
		}
		for _, entry := range current {
			original, exists := bootstrapByUID[entry.Node.UID]
			wantState := NodeJoining
			if legacyEnable {
				wantState = NodeActive
			}
			if !exists || entry.Node.State != wantState || entry.Attributes != original {
				return invalidView("初始 current 目录与 bootstrap 不一致")
			}
			if genesis {
				memberFound := false
				for _, m := range initial.Members {
					if m.NodeUID == entry.Node.UID {
						memberFound = true
						if entry.Node.Endpoints != (EndpointSet{Raft: m.Endpoint}) || entry.Node.Binding != (CertificateBinding{SAN: m.SAN, Fingerprint: m.Fingerprint}) {
							return invalidView("Genesis NodeRecord 与 InitialCatalog 不匹配: %q", entry.Node.UID)
						}
						break
					}
				}
				if !memberFound {
					return invalidView("Genesis 当前节点不在 InitialCatalog 中: %q", entry.Node.UID)
				}
			}
		}
		if enrollment, ok := view.(EnrollmentView); ok && !nilReadView(enrollment) {
			intents, err := enrollment.EnrollmentIntents()
			if err != nil || len(intents) != 0 {
				return invalidView("revision 1 目录不应有登记 intent")
			}
			executions, err := enrollment.EnrollmentExecutions()
			if err != nil || len(executions) != 0 {
				return invalidView("revision 1 目录不应有登记 execution")
			}
			indexes, err := enrollment.EnrollmentNodeIndexes()
			if err != nil || len(indexes) != 0 {
				return invalidView("revision 1 目录不应有 UID 活动索引")
			}
		}
		if legacyEnable {
			receipt, ok := view.Action(state.LastActionID)
			if !ok {
				return invalidView("旧目录启用回执缺失")
			}
			a, ok := view.Audit(receipt.AuditSequence)
			if !ok || a.AfterCatalogState == nil || *a.AfterCatalogState != state {
				return invalidView("初始目录状态与启用审计不匹配")
			}
		}
		return nil
	}
	enrollment, ok := view.(EnrollmentView)
	if !ok || nilReadView(enrollment) {
		return invalidView("动态 CatalogState 要求 EnrollmentView")
	}
	intents, err := enrollment.EnrollmentIntents()
	if err != nil || len(intents) > 1024 {
		return invalidView("登记历史读取失败或超过 1024")
	}
	executions, err := enrollment.EnrollmentExecutions()
	if err != nil || len(executions) > 1024 {
		return invalidView("执行历史读取失败或超过 1024")
	}
	indexes, err := enrollment.EnrollmentNodeIndexes()
	if err != nil || len(indexes) > 64 {
		return invalidView("活动登记索引读取失败或超过 64")
	}
	if len(intents) != len(executions) || len(intents) != len(indexes) || len(current) != len(bootstrap.Attributes)+len(intents) {
		return invalidView("登记、执行、索引、目录数量或 revision 不匹配")
	}
	expectedRevision := uint64(1)
	addRevision := func(delta uint64) bool {
		if math.MaxUint64-expectedRevision < delta {
			return false
		}
		expectedRevision += delta
		return true
	}
	for uid, original := range bootstrapByUID {
		entry := currentByUID[uid]
		if !addRevision(entry.Node.Revision - original.NodeRevision) {
			return invalidView("目录 revision 计数溢出")
		}
	}
	if !addRevision(uint64(len(intents))) {
		return invalidView("目录 revision 计数溢出")
	}
	intentByID := make(map[ActionID]EnrollmentIntent, len(intents))
	intentByUID := make(map[NodeUID]EnrollmentIntent, len(intents))
	executionByID := make(map[ActionID]EnrollmentExecution, len(executions))
	indexByUID := make(map[NodeUID]EnrollmentNodeIndex, len(indexes))
	indexByID := make(map[ActionID]NodeUID, len(indexes))
	for _, execution := range executions {
		if execution.Validate() != nil {
			return invalidView("enrollment execution 损坏")
		}
		if _, exists := executionByID[execution.OperationID]; exists {
			return invalidView("重复 execution operation ID: %q", execution.OperationID)
		}
		executionByID[execution.OperationID] = execution
	}
	for _, index := range indexes {
		if index.Validate() != nil {
			return invalidView("enrollment UID index 损坏")
		}
		if _, exists := indexByUID[index.NodeUID]; exists {
			return invalidView("重复 UID index NodeUID: %q", index.NodeUID)
		}
		if _, exists := indexByID[index.OperationID]; exists {
			return invalidView("重复 UID index operation ID: %q", index.OperationID)
		}
		indexByUID[index.NodeUID] = index
		indexByID[index.OperationID] = index.NodeUID
	}
	for _, intent := range intents {
		if intent.Validate() != nil || intent.ClusterUID != meta.ClusterUID || intent.MetaGroupUID != meta.MetaGroupUID || intent.CommitPosition.Compare(feature.CommitPosition) <= 0 {
			return invalidView("登记 intent 无效或 scope/position 不匹配")
		}
		if _, exists := intentByID[intent.OperationID]; exists {
			return invalidView("重复 intent operation ID: %q", intent.OperationID)
		}
		if _, exists := intentByUID[intent.NodeUID]; exists {
			return invalidView("重复 intent NodeUID: %q", intent.NodeUID)
		}
		intentByID[intent.OperationID] = intent
		intentByUID[intent.NodeUID] = intent
		receipt, found := view.Action(intent.OperationID)
		if !found || receipt.ActionID != intent.OperationID || receipt.Fingerprint != intent.RequestFingerprint || receipt.FirstResult.Code != CodeApplied || receipt.FirstResult.NodeUID != intent.NodeUID || receipt.FirstResult.Revision != 1 || receipt.AuditSequence == 0 || receipt.AuditSequence > meta.AuditSequence {
			return invalidView("成功 intent 缺少匹配首次 receipt: %q", intent.OperationID)
		}
		audit, found := view.Audit(receipt.AuditSequence)
		if !found || audit.Kind != CmdEnrollDataNode || audit.Context.ActionID != intent.OperationID || audit.Fingerprint != intent.RequestFingerprint || audit.Position != intent.CommitPosition || audit.Result != receipt.FirstResult || audit.AfterEnrollment == nil || audit.AfterEnrollment.NodeUID != intent.NodeUID || audit.AfterEnrollment.BindingDigest != intent.BindingDigest || audit.Validate() != nil || validateStoredAudit(audit, meta) != nil {
			return invalidView("成功 intent 缺少匹配首次 audit: %q", intent.OperationID)
		}
		originalCmd := Command{Kind: CmdEnrollDataNode, ClusterUID: intent.ClusterUID, MetaGroupUID: intent.MetaGroupUID, Admin: &audit.Context, EnrollDataNode: &intent.Request}
		originalFingerprint, err := AdminFingerprint(originalCmd)
		if err != nil || originalFingerprint != intent.RequestFingerprint {
			return invalidView("登记原始请求无法重建首次指纹: %q", intent.OperationID)
		}
		execution, found := executionByID[intent.OperationID]
		if !found || execution.OperationID != intent.OperationID || execution.CommitPosition != intent.CommitPosition {
			return invalidView("intent 缺少初始 execution: %q", intent.OperationID)
		}
		index, found := indexByUID[intent.NodeUID]
		if !found || index.OperationID != intent.OperationID || indexByID[intent.OperationID] != intent.NodeUID {
			return invalidView("intent 缺少 UID 活动索引: %q", intent.NodeUID)
		}
		entry, found := currentByUID[intent.NodeUID]
		if !found || (entry.Node.State != NodeJoining && entry.Node.State != NodeActive) || entry.Node.Revision < 1 || entry.Attributes.NodeRevision != entry.Node.Revision || entry.Attributes.Roles != NodeRoleData || entry.Attributes.FaultDomain != intent.Request.FaultDomain || intent.BindingDigest != EnrollmentBindingDigest(intent.Request.Binding) || !view.IDUsed(UsedID{Kind: IDNode, Value: string(intent.NodeUID)}) {
			return invalidView("intent 对应 JOINING 节点、属性或永久 UID 保留无效")
		}
		if !addRevision(entry.Node.Revision - 1) {
			return invalidView("目录 revision 计数溢出")
		}
	}
	for _, execution := range executions {
		intent, exists := intentByID[execution.OperationID]
		if !exists || ValidateEnrollmentExecutionSources(enrollment, intent, execution) != nil {
			return invalidView("存在孤立或损坏的 enrollment execution")
		}
	}
	for _, index := range indexes {
		intent, exists := intentByUID[index.NodeUID]
		if !exists || index.NodeUID != intent.NodeUID || index.OperationID != intent.OperationID {
			return invalidView("存在孤立或损坏的 NodeUID 活动索引")
		}
	}
	if expectedRevision != state.Revision || state.LastActionID == "" || state.CommitPosition.Compare(meta.AppliedPosition) > 0 {
		return invalidView("CatalogState 最近 action 或提交位置不匹配")
	}
	latestReceipt, ok := view.Action(state.LastActionID)
	if !ok || latestReceipt.ActionID != state.LastActionID || latestReceipt.FirstResult.Code != CodeApplied || latestReceipt.AuditSequence == 0 || latestReceipt.AuditSequence > meta.AuditSequence {
		return invalidView("CatalogState 最近 action 回执缺失")
	}
	latestAudit, ok := view.Audit(latestReceipt.AuditSequence)
	if !ok || latestAudit.Sequence != latestReceipt.AuditSequence || latestAudit.Context.ActionID != state.LastActionID || latestAudit.Fingerprint != latestReceipt.Fingerprint || latestAudit.Result != latestReceipt.FirstResult || latestAudit.Position != state.CommitPosition || latestAudit.AfterCatalogState == nil || *latestAudit.AfterCatalogState != state || latestAudit.Validate() != nil || validateStoredAudit(latestAudit, meta) != nil || (latestAudit.Kind != CmdEnrollDataNode && latestAudit.Kind != CmdActivateNode && latestAudit.Kind != CmdUpdateNodeEndpoints) {
		return invalidView("CatalogState 与最近 audit.AfterCatalogState 不匹配")
	}
	return nil
}

func validateCurrentCatalog(view CatalogView) error { return ValidateCurrentCatalog(view) }

func catalogEnrollmentGatesEnabled(view ReadView) (bool, error) {
	catalog, ok := view.(CatalogView)
	if !ok || nilReadView(catalog) {
		return false, invalidView("新队列、服务与成员替换要求 CatalogView")
	}
	enabled, err := catalogFeatureEnabled(catalog)
	if err != nil || !enabled {
		return false, err
	}
	if err := ValidateCurrentCatalog(catalog); err != nil {
		return false, err
	}
	_, found := catalog.CatalogState()
	return found, nil
}

func catalogDataNodeEligible(view ReadView, uid NodeUID) (bool, error) {
	catalog, ok := view.(CatalogView)
	if !ok || nilReadView(catalog) {
		return false, invalidView("数据节点门禁要求 CatalogView")
	}
	node, found := view.Node(uid)
	if !found {
		return true, nil
	}
	if node.UID != uid || node.Validate() != nil || !view.IDUsed(UsedID{Kind: IDNode, Value: string(uid)}) {
		return false, invalidView("placement 目标 Node 记录无效: %q", uid)
	}
	attr, found := catalog.CatalogAttributes(uid)
	if !found || attr.NodeUID != uid || attr.NodeRevision != node.Revision || attr.Validate() != nil {
		return false, invalidView("placement 目标缺少匹配 CatalogAttributes: %q", uid)
	}
	return node.State == NodeActive && attr.Roles&NodeRoleData != 0, nil
}

func hasInvalidCreateQueuePlacement(view ReadView, partitions []PartitionDefinition) (bool, error) {
	for _, partition := range partitions {
		for _, replica := range partition.Replicas {
			eligible, err := catalogDataNodeEligible(view, replica.NodeUID)
			if err != nil {
				return false, err
			}
			if !eligible {
				return true, nil
			}
		}
	}
	return false, nil
}
