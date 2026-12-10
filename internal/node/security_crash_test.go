package node

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

// TestSecurityExternalSealKillAndFreshBootPreserveOldEnforcementTarget在真实hook阶段终止独立PID，检查新boot不能代旧实例签停服或安装回执。
func TestSecurityExternalSealKillAndFreshBootPreserveOldEnforcementTarget(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	leader := waitSecurityMetaLeader(t, ctx, processes)
	rootKey := newSecurityProcessKey(t)
	rootResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: rootResource},
		{Permission: meta.PermissionCredentialManage, Resource: rootResource},
	}}
	credential := securityCredential(t, rootKey, "security-root", []meta.RoleID{"root"})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	boot := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if boot.Result.Code != meta.CodeApplied {
		t.Fatalf("Bootstrap未APPLIED: %+v", boot.Result)
	}
	rootHandles := authenticateAll(t, ctx, processes, rootKey.raw)
	oldID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[0])
	oldBefore := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !oldBefore.Value.Found || oldBefore.Value.Service == nil || oldBefore.Value.Service.PublicKey == ([32]byte{}) {
		t.Fatalf("未观察到旧boot真实注册和公钥: %+v", oldBefore.Value.Service)
	}
	oldPublicKey := oldBefore.Value.Service.PublicKey

	// hook在Gate.Seal、service worker退出且外部operation join之后、签名stop之前。
	if _, err := processes[0].request(ctx, securityProcessMessage{Op: "arm-hook", Hook: "seal-before-stop-sign"}); err != nil {
		t.Fatal(err)
	}
	stopDone := make(chan error, 1)
	go func() { _, err := processes[0].request(ctx, securityProcessMessage{Op: "stop"}); stopDone <- err }()
	if event, err := processes[0].waitEvent(ctx, "hook", "seal-before-stop-sign"); err != nil {
		t.Fatalf("未命中真实Seal/join/签名前hook: %v", err)
	} else if event.PID != processes[0].cmd.Process.Pid {
		t.Fatalf("seal hook来自错误PID: %+v", event)
	}
	killSecurityProcess(t, "Seal已签名stop前", processes[0])
	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("被Kill的stop请求helper未退出")
	}
	leader = 1 + waitSecurityMetaLeader(t, ctx, processes[1:])
	roleUpdate := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin: fakePrincipalAdmin("role-change-after-seal", "spoof"), UpsertRole: &meta.UpsertRoleInput{Role: meta.RoleRecord{ID: "observer", Revision: 1}}}
	updated := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: rootHandles[leader], Command: &roleUpdate})
	if updated.Result.Code != meta.CodeApplied {
		t.Fatalf("旧进程退出后的安全变更未提交: %+v", updated.Result)
	}
	before := waitSecurityEnforcementRecord(t, ctx, processes[leader], roleUpdate.Admin.ActionID, updated.Result.AppliedPosition.Index)
	oldPending := false
	for _, target := range before.Targets {
		if target.Instance == oldID {
			oldPending = !target.InstallationComplete() && target.Stopped == nil && target.Fenced == nil
		}
	}
	if !oldPending {
		t.Fatal("旧身份未在接管前保持为待收敛的固定目标")
	}

	// 同一固定成员和目录启动全新boot；旧registration保留且没有Stop receipt。
	processes[0] = startSecurityProcess(t, network.startJSON(0))
	leader = waitSecurityMetaLeader(t, ctx, processes)
	authenticateAll(t, ctx, processes, rootKey.raw)
	newID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[0])
	if newID == oldID {
		t.Fatal("新进程复用了被Kill boot身份")
	}

	// 另一boot走完整签名Stop并持久化后再终止PID，作为签名窗口正例。
	signedID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[1])
	stopResponse, err := processes[1].request(ctx, securityProcessMessage{Op: "stop"})
	if err != nil {
		t.Fatalf("已封口节点真实Stop提交失败: %v", err)
	}
	_ = stopResponse
	killSecurityProcess(t, "signedStop已提交后", processes[1])
	leaderSubset := waitSecurityMetaLeader(t, ctx, []*securityProcess{processes[0], processes[2]})
	if leaderSubset == 0 {
		leader = 0
	} else {
		leader = 2
	}
	if processes[leader] == nil {
		t.Fatal("signed stop后无可用Meta leader")
	}

	if _, err := processes[0].request(ctx, securityProcessMessage{Op: "authenticate", Key: rootKey.raw}); err != nil {
		t.Fatalf("后继进程未用当前管理授权服务: %v", err)
	}
	oldAfter := readSecurityLocal(t, ctx, processes[0], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !oldAfter.Value.Found || oldAfter.Value.Service == nil || oldAfter.Value.Service.PublicKey != oldPublicKey || oldAfter.Value.Service.Stop != nil {
		t.Fatalf("新boot擦除了旧服务registration/key，或伪造了旧stop: %+v", oldAfter.Value.Service)
	}
	signedStop := readSecurityLocal(t, ctx, processes[0], metastore.Query{Kind: metastore.QueryService, Instance: signedID})
	if !signedStop.Value.Found || signedStop.Value.Service == nil || signedStop.Value.Service.Stop == nil || signedStop.Value.Service.Stop.Instance != signedID {
		t.Fatalf("真实签名stop未在Meta持久化: %+v", signedStop.Value.Service)
	}
	workflow := readSecurityLocal(t, ctx, processes[0], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: roleUpdate.Admin.ActionID})
	if !workflow.Value.Found || workflow.Value.Enforcement == nil {
		t.Fatalf("安全epoch enforcement缺失: %+v", workflow.Value)
	}
	oldFenced := false
	for _, target := range workflow.Value.Enforcement.Targets {
		if target.Instance == oldID {
			oldFenced = target.Installation(meta.AuthorityManagement) == nil && target.Stopped == nil && target.Fenced != nil
		}
		if target.Instance == newID {
			t.Fatal("后继启动被回填进原工作流的固定目标")
		}
	}
	if !oldFenced {
		t.Fatalf("旧代空授权闭包未在原目标上独立完成围栏: %+v", workflow.Value.Enforcement.Targets)
	}
}

// TestSecurityRegistrationKillAndBootstrapKeepsOldBootTarget 验证登记提交后、Open报告ready前真实PID终止。
func TestSecurityRegistrationKillAndBootstrapKeepsOldBootTarget(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	processes[0] = startSecurityProcessWithHook(t, network.startJSON(0), "registration")
	processes[1] = startSecurityProcess(t, network.startJSON(1))
	processes[2] = startSecurityProcess(t, network.startJSON(2))
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	event, err := processes[0].waitEvent(ctx, "hook", "registration")
	if err != nil || event.PID != processes[0].cmd.Process.Pid {
		t.Fatalf("未命中实际登记后hook PID=%d event=%+v err=%v", processes[0].cmd.Process.Pid, event, err)
	}
	var oldID meta.ServiceInstanceID
	if err := json.Unmarshal(event.Value, &oldID); err != nil || oldID.NodeUID != "m2c-node-1" || oldID.BootID == ([16]byte{}) {
		t.Fatalf("登记hook未携带真实service instance: %+v err=%v", oldID, err)
	}
	processes[0].bootID = oldID.BootID
	var oldPublicKey [32]byte
	for {
		query := metastore.Query{Kind: metastore.QueryService, Instance: oldID}
		response, readErr := processes[1].request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &query})
		var read metaraft.LocalRead
		if readErr == nil {
			readErr = json.Unmarshal(response.Value, &read)
		}
		if readErr == nil && read.Value.Found && read.Value.Service != nil && read.Value.Service.PublicKey != ([32]byte{}) && read.Value.Service.Stop == nil {
			oldPublicKey = read.Value.Service.PublicKey
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("登记hook触发前未从副本1读取到已提交的旧service/publickey: readErr=%v read=%+v", readErr, read.Value.Service)
		case <-time.After(50 * time.Millisecond):
		}
	}
	killSecurityProcess(t, "registration已提交Open未ready", processes[0])

	// 以同一成员目录启动新boot；旧registration必须保留，且新boot不能为旧boot签stop。
	processes[0] = startSecurityProcess(t, network.startJSON(0))
	leader := waitSecurityMetaLeader(t, ctx, processes)
	newID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[0])
	if newID == oldID {
		t.Fatal("登记后重启仍复用了旧BootID")
	}
	expected := make(map[meta.ServiceInstanceID]struct{}, len(processes))
	for _, process := range processes {
		id := waitSecurityCurrentInstance(t, ctx, processes[leader], process)
		waitSecurityServiceRegistered(t, ctx, processes[leader], id)
		expected[id] = struct{}{}
	}
	key := newSecurityProcessKey(t)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
	}}
	credential := securityCredential(t, key, "security-root", []meta.RoleID{role.ID})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	result := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if result.Result.Code != meta.CodeApplied {
		t.Fatalf("登记Kill后首次Bootstrap未APPLIED: %+v", result.Result)
	}
	action := meta.ActionID("bootstrap-security-local")
	workflow := waitSecurityEnforcementRecord(t, ctx, processes[leader], action, result.Result.AppliedPosition.Index)
	if len(workflow.Targets) != len(expected) {
		t.Fatalf("首次安全 workflow 的目标与三台当前进程不符: %+v", workflow.Targets)
	}
	for _, target := range workflow.Targets {
		if _, found := expected[target.Instance]; !found {
			t.Fatalf("新工作流引用已退休身份: %+v", target)
		}
		delete(expected, target.Instance)
	}
	waitSecurityServiceInstall(t, ctx, processes[leader], newID)
	retired := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryServiceRetirement, Instance: oldID})
	if status := retired.Value.ServiceRetirement; status == nil || status.Progress.CompletedAt.Index == 0 || status.Stopped {
		t.Fatalf("历史旧代未显示真实空闭包完成: %+v", retired.Value.ServiceRetirement)
	}
	oldAfter := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !oldAfter.Value.Found || oldAfter.Value.Service == nil || oldAfter.Value.Service.PublicKey != oldPublicKey || oldAfter.Value.Service.Stop != nil {
		t.Fatalf("新boot改变旧registration/key或代签stop: %+v", oldAfter.Value.Service)
	}
}

// TestSecurityGateInstallBeforeAckKillKeepsTheReceiptMissing 验证Gate安装签名后、Meta回执提交前真实PID终止。
func TestSecurityGateInstallBeforeAckKillKeepsTheReceiptMissing(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	leader := waitSecurityMetaLeader(t, ctx, processes)
	for _, process := range processes {
		id := waitSecurityCurrentInstance(t, ctx, processes[leader], process)
		waitSecurityServiceRegistered(t, ctx, processes[leader], id)
	}
	// 选择真实Meta leader作为被Kill目标，覆盖协调器与目标服务同PID的提交前后窗口。
	targetIndex := leader
	if _, err := processes[targetIndex].request(ctx, securityProcessMessage{Op: "arm-hook", Hook: "install-before-ack"}); err != nil {
		t.Fatal(err)
	}
	key := newSecurityProcessKey(t)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
	}}
	credential := securityCredential(t, key, "security-root", []meta.RoleID{role.ID})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	result := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if result.Result.Code != meta.CodeApplied {
		t.Fatalf("install窗口Bootstrap未APPLIED: %+v", result.Result)
	}
	event, err := processes[targetIndex].waitEvent(ctx, "hook", "install-before-ack")
	if err != nil || event.PID != processes[targetIndex].cmd.Process.Pid {
		t.Fatalf("Gate.Install签名后ACK前未命中真实PID hook: event=%+v err=%v", event, err)
	}
	var install struct {
		Epoch  uint64
		Digest [32]byte
	}
	if err := json.Unmarshal(event.Value, &install); err != nil || install.Epoch != 1 || install.Digest == ([32]byte{}) {
		t.Fatalf("hook阶段Gate install proof无效: %+v err=%v", install, err)
	}
	oldID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[targetIndex])
	workflow := waitSecurityEnforcementRecord(t, ctx, processes[leader], "bootstrap-security-local", result.Result.AppliedPosition.Index)
	if workflow.SecurityEpoch != install.Epoch || workflow.SecurityDigest != install.Digest {
		t.Fatalf("本地Gate install与目标workflow epoch/digest不一致: gate=%+v workflow=%+v", install, workflow)
	}
	pending := false
	for _, target := range workflow.Targets {
		if target.Instance == oldID {
			pending = !target.InstallationComplete() && target.Stopped == nil && target.Fenced == nil
		}
	}
	if !pending {
		t.Fatal("ACK 前原目标未保持待收敛")
	}
	killSecurityProcess(t, "Install签名后ACK前MetaLeader", processes[targetIndex])
	remaining := make([]*securityProcess, 0, len(processes)-1)
	for i, process := range processes {
		if i != targetIndex {
			remaining = append(remaining, process)
		}
	}
	_ = waitSecurityMetaLeader(t, ctx, remaining)
	processes[targetIndex] = startSecurityProcess(t, network.startJSON(targetIndex))
	leader = waitSecurityMetaLeader(t, ctx, processes)
	newID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[targetIndex])
	if newID == oldID {
		t.Fatal("安装ACK前Kill重启复用了旧boot")
	}
	oldService := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !oldService.Value.Found || oldService.Value.Service == nil || oldService.Value.Service.ManagementInstall != nil || oldService.Value.Service.Stop != nil {
		t.Fatalf("ACK前Kill后旧boot receipt被凭空写入或注册丢失: %+v", oldService.Value.Service)
	}
	current := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "bootstrap-security-local"})
	if !current.Value.Found || current.Value.Enforcement == nil {
		t.Fatalf("重开后bootstrap workflow丢失: %+v", current.Value)
	}
	fenced := false
	for _, target := range current.Value.Enforcement.Targets {
		if target.Instance == oldID {
			fenced = target.Installation(meta.AuthorityManagement) == nil && target.Stopped == nil && target.Fenced != nil
		}
	}
	if !fenced {
		t.Fatal("未确认安装的旧身份缺少独立围栏结果")
	}
}

// TestSecurityInstallAckCommitKillKeepsTheOldReceipt 验证RecordServiceInstall提交后、真实回执hook触发时终止进程。
func TestSecurityInstallAckCommitKillKeepsTheOldReceipt(t *testing.T) {
	network := newProcessNetwork(t, 3)
	processes := make([]*securityProcess, 3)
	for i := range processes {
		processes[i] = startSecurityProcess(t, network.startJSON(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	leader := waitSecurityMetaLeader(t, ctx, processes)
	key := newSecurityProcessKey(t)
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionClusterConfigure, Resource: clusterResource},
		{Permission: meta.PermissionClusterInspect, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
	}}
	credential := securityCredential(t, key, "security-root", []meta.RoleID{role.ID})
	bootstrap := meta.BootstrapSecurityInput{Credential: credential, Role: role}
	result := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "bootstrap", Bootstrap: &bootstrap})
	if result.Result.Code != meta.CodeApplied {
		t.Fatalf("ACK窗口Bootstrap未APPLIED: %+v", result.Result)
	}
	handles := authenticateAll(t, ctx, processes, key.raw)
	oldID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[0])
	if _, err := processes[0].request(ctx, securityProcessMessage{Op: "arm-hook", Hook: "install-ack"}); err != nil {
		t.Fatal(err)
	}
	update := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin:      fakePrincipalAdmin("role-update-install-ack-window", "client-supplied"),
		UpsertRole: &meta.UpsertRoleInput{Role: meta.RoleRecord{ID: "observer", Revision: 1}}}
	leader = waitSecurityMetaLeader(t, ctx, processes)
	updated := proposeSecurity(ctx, t, processes[leader], securityProcessMessage{Op: "meta-propose", Handle: handles[leader], Command: &update})
	if updated.Result.Code != meta.CodeApplied {
		t.Fatalf("ACK窗口epoch更新未APPLIED: %+v", updated.Result)
	}
	event, err := processes[0].waitEvent(ctx, "hook", "install-ack")
	if err != nil || event.PID != processes[0].cmd.Process.Pid {
		t.Fatalf("RecordServiceInstall已提交后未命中真实PID hook: event=%+v err=%v", event, err)
	}
	var receipt meta.ServiceInstallReceipt
	if err := json.Unmarshal(event.Value, &receipt); err != nil || receipt.Instance != oldID || receipt.SecurityEpoch != 2 || receipt.ReadIndex < updated.Result.AppliedPosition.Index || len(receipt.Signature) != 64 {
		t.Fatalf("已提交Install receipt不符合实际目标/epoch/read/signature: %+v err=%v", receipt, err)
	}
	service := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !service.Value.Found || service.Value.Service == nil || service.Value.Service.ManagementInstall == nil || !reflect.DeepEqual(*service.Value.Service.ManagementInstall, receipt) {
		t.Fatalf("AfterInstallAck hook未对应Meta已提交receipt: %+v event=%+v", service.Value.Service, receipt)
	}
	workflow := waitSecurityEnforcementRecord(t, ctx, processes[leader], update.Admin.ActionID, updated.Result.AppliedPosition.Index)
	var acked bool
	for _, target := range workflow.Targets {
		if target.Instance == oldID {
			acked = target.Installation(meta.AuthorityManagement) != nil && reflect.DeepEqual(*target.Installation(meta.AuthorityManagement), receipt)
		}
	}
	if !acked {
		t.Fatalf("typed enforcement尚未持久推进已ack target: %+v", workflow.Targets)
	}
	killSecurityProcess(t, "AfterInstallAck已提交", processes[0])
	_ = waitSecurityMetaLeader(t, ctx, processes[1:])
	processes[0] = startSecurityProcess(t, network.startJSON(0))
	leader = waitSecurityMetaLeader(t, ctx, processes)
	newID := waitSecurityCurrentInstance(t, ctx, processes[leader], processes[0])
	if newID == oldID {
		t.Fatal("安装ACK提交后Kill重启复用了旧boot")
	}
	service = readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryService, Instance: oldID})
	if !service.Value.Found || service.Value.Service == nil || service.Value.Service.Stop != nil || service.Value.Service.ManagementInstall == nil || !reflect.DeepEqual(*service.Value.Service.ManagementInstall, receipt) {
		t.Fatalf("fresh boot改写了已提交的旧boot Install receipt: %+v expected=%+v", service.Value.Service, receipt)
	}
	workflowState := readSecurityLocal(t, ctx, processes[leader], metastore.Query{Kind: metastore.QueryEnforcement, ActionID: update.Admin.ActionID})
	if workflowState.Value.Enforcement == nil {
		t.Fatal("重开后角色变更enforcement缺失")
	}
	workflow = *workflowState.Value.Enforcement
	for _, target := range workflow.Targets {
		if target.Instance == oldID && (target.Installation(meta.AuthorityManagement) == nil || !reflect.DeepEqual(*target.Installation(meta.AuthorityManagement), receipt) || target.Stopped != nil) {
			t.Fatalf("重开后旧boot已确认target不再保留原receipt: %+v", target)
		}
		if target.Instance == newID {
			t.Fatalf("在旧action提交之后登记的新boot被回填进历史target: %+v", target)
		}
	}
}

func readSecurityLocal(t *testing.T, ctx context.Context, process *securityProcess, query metastore.Query) metaraft.LocalRead {
	t.Helper()
	response, err := process.request(ctx, securityProcessMessage{Op: "meta-local-read", Query: &query})
	if err != nil {
		t.Fatalf("internal state oracle query失败 kind=%s: %v", query.Kind, err)
	}
	var read metaraft.LocalRead
	if err := json.Unmarshal(response.Value, &read); err != nil {
		t.Fatalf("internal state oracle响应无效: %v", err)
	}
	return read
}

func waitSecurityServiceInstall(t *testing.T, ctx context.Context, process *securityProcess, instance meta.ServiceInstanceID) {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryService, Instance: instance}
	for {
		read := readSecurityLocal(t, ctx, process, query)
		if read.Value.Found && read.Value.Service != nil && read.Value.Service.ManagementInstall != nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待真实Service.ManagementInstall超时 instance=%s/%x: %v", instance.NodeUID, instance.BootID, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitSecurityServiceRegistered(t *testing.T, ctx context.Context, process *securityProcess, instance meta.ServiceInstanceID) {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryService, Instance: instance}
	for {
		read := readSecurityLocal(t, ctx, process, query)
		if read.Value.Found && read.Value.Service != nil && read.Value.Service.ID == instance && read.Value.Service.PublicKey != ([32]byte{}) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待服务登记持久化超时 node=%s boot=%x: %v", instance.NodeUID, instance.BootID, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitSecurityCurrentInstance(t *testing.T, ctx context.Context, observer, subject *securityProcess) meta.ServiceInstanceID {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: meta.NodeUID(subject.nodeUID)}
	for {
		read := readSecurityLocal(t, ctx, observer, query)
		if session := read.Value.ServiceSession; session != nil && session.Instance.BootID == subject.bootID && session.Instance.Validate() == nil {
			return session.Instance
		}
		select {
		case <-ctx.Done():
			t.Fatalf("未查询到 PID=%d 的当前有效服务代次: %v", subject.cmd.Process.Pid, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func waitSecurityEnforcementRecord(t *testing.T, ctx context.Context, process *securityProcess, action meta.ActionID, index uint64) meta.EnforcementRecord {
	t.Helper()
	query := metastore.Query{Kind: metastore.QueryEnforcement, ActionID: action}
	for {
		read := readSecurityLocal(t, ctx, process, query)
		record := read.Value.Enforcement
		if read.Value.Found && record != nil && record.ActionID == action && record.CommitPosition.Index == index && record.Validate() == nil {
			return record.Clone()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待真实enforcement记录失败 action=%s index=%d: %v", action, index, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
