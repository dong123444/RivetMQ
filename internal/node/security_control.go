package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"reflect"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// HandleNodeSession 以真实证书与当前ACTIVE事实约束调用者自身的服务会话。
func (r *Runtime) HandleNodeSession(ctx context.Context, peer raftplane.Peer, request raftplane.SessionRequest) (raftplane.SessionResponse, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.SessionResponse{}, err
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
	if err := request.Validate(); err != nil {
		return raftplane.SessionResponse{}, err
	}
	authorized, err := r.HandleNodeBootstrap(ctx, peer, request.Bootstrap)
	if err != nil {
		return raftplane.SessionResponse{}, err
	}
	if authorized.Proof == nil || authorized.Proof.Value.BootstrapNode == nil || authorized.Proof.Value.BootstrapNode.Node.State != meta.NodeActive {
		return raftplane.SessionResponse{}, errors.New("服务会话要求当前ACTIVE数据节点")
	}
	control := request.Control
	response := raftplane.SessionResponse{Bootstrap: request.Bootstrap, Control: raftplane.ControlResponse{Nonce: control.Nonce, BootID: r.bootID}}
	runner := r.meta.Load()
	if control.Kind == raftplane.ControlServiceDiscovery {
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: control.Query.Clone()})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		response.Control.Proof = &proof
		return response, nil
	}
	if control.Kind == raftplane.ControlOwnDataLayout {
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: control.Query.Clone()})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		if proof.Value.Found {
			node := proof.Value.Node
			if node == nil || string(node.UID) != peer.NodeUID || node.Endpoints.Raft != peer.Endpoint || node.Binding.SAN != peer.SAN || node.Binding.Fingerprint != peer.Fingerprint {
				return raftplane.SessionResponse{}, errors.New("自身布局目录身份与本次TLS不符")
			}
		}
		response.Control.Proof = &proof
		return response, nil
	}
	if control.Kind == raftplane.ControlServiceAction {
		command := control.ServiceAction
		query := metastore.Query{Kind: metastore.QueryAction, ActionID: command.Admin.ActionID}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: query})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		proof, err = validateReadProof(proof, control.Nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		fingerprint, err := meta.AdminFingerprint(*command)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		if proof.Value.Found && (proof.Value.Action == nil || proof.Value.Action.ActionID != command.Admin.ActionID || proof.Value.Action.Fingerprint != fingerprint) {
			return raftplane.SessionResponse{}, errors.New("历史服务动作与原签名命令不符")
		}
		response.Control.Proof = &proof
		return response, nil
	}
	// 已提交原动作的确认先于退休检查，只返回历史结果，不产生新资格或新写入。
	if control.Kind == raftplane.ControlRegisterService || control.Kind == raftplane.ControlRecordServiceInstall || control.Kind == raftplane.ControlRecordServiceStop || control.Kind == raftplane.ControlRecordPolicyObservation {
		original, err := r.securityControlCommand(control)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		fingerprint, err := meta.AdminFingerprint(original)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		query := metastore.Query{Kind: metastore.QueryAction, ActionID: original.Admin.ActionID}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: query})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		proof, err = validateReadProof(proof, control.Nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		if previous := proof.Value.Action; proof.Value.Found && previous != nil && previous.Fingerprint == fingerprint {
			if previous.ActionID != original.Admin.ActionID || validateDataServiceResult(original, previous.FirstResult) != nil {
				return raftplane.SessionResponse{}, errors.New("服务原动作的历史结果不完整")
			}
			result := previous.FirstResult
			response.Control.Result = &result
			return response, nil
		}
	}
	// 历史查询不授予当前资格；新授权、登记与安装必须属于Meta当前会话。
	if control.Kind == raftplane.ControlRegisterService || control.Kind == raftplane.ControlRecordServiceInstall || control.Kind == raftplane.ControlAuthority {
		var instance meta.ServiceInstanceID
		var key [32]byte
		if control.Registration != nil {
			instance, key = control.Registration.Instance, control.Registration.PublicKey
		} else if control.Install != nil {
			instance, key = control.Install.Receipt.Instance, control.Install.Receipt.PublicKey
		} else {
			instance, key = control.Authority.Instance, control.Authority.PublicKey
		}
		query := metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: instance.NodeUID}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: query})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		proof, err = validateReadProof(proof, control.Nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		session := proof.Value.ServiceSession
		if !proof.Value.Found || session == nil || session.Validate() != nil || session.ClusterUID != r.options.ClusterUID || session.Instance != instance || session.PublicKey != key || session.ClaimPosition.Index > proof.ReadIndex {
			return raftplane.SessionResponse{}, errors.New("授权、服务登记或安装不属于当前已声明会话")
		}
	}
	if control.Kind == raftplane.ControlAuthority {
		query := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: control.Authority.Claim, Use: control.Authority.Use, Instance: control.Authority.Instance, PublicKey: control.Authority.PublicKey, QueueUIDs: control.Authority.QueueUIDs}}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: query})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		proof, err = validateReadProof(proof, control.Nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		value := proof.Value
		if !value.Found || value.AuthSnapshot == nil || value.AuthSnapshot.Validate() != nil || value.AuthSnapshot.ServiceSession == nil || value.AuthSnapshot.ServiceSession.ClaimPosition.Index > proof.ReadIndex || value.AuthSnapshot.Instance.ID != control.Authority.Instance || value.AuthSnapshot.Instance.PublicKey != control.Authority.PublicKey || value.AuthSnapshot.Instance.Stop != nil || len(value.AuthSnapshot.Resources) != len(control.Authority.QueueUIDs) || !reflect.DeepEqual(value, metastore.ReadValue{Found: true, Meta: value.Meta, AuthSnapshot: value.AuthSnapshot}) {
			return raftplane.SessionResponse{}, errors.New("自身服务authority事实不完整")
		}
		response.Control.Proof = &proof
		return response, nil
	}
	// 安装与停服必须属于已登记的同一实例公钥，不能通过自签名更换身份。
	if control.Kind == raftplane.ControlRecordServiceInstall || control.Kind == raftplane.ControlRecordServiceStop {
		var instance meta.ServiceInstanceID
		var key [32]byte
		if control.Install != nil {
			instance, key = control.Install.Receipt.Instance, control.Install.Receipt.PublicKey
		} else {
			instance, key = control.Stop.Receipt.Instance, control.Stop.Receipt.PublicKey
		}
		query := metastore.Query{Kind: metastore.QueryService, Instance: instance}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: control.Nonce, Query: query})
		if err != nil {
			return raftplane.SessionResponse{}, err
		}
		service := proof.Value.Service
		if !proof.Value.Found || service == nil || service.Validate() != nil || service.ID != instance || service.PublicKey != key || service.Stop != nil && control.Kind != raftplane.ControlRecordServiceStop {
			return raftplane.SessionResponse{}, errors.New("服务回执不属于当前登记公钥或实例已停服")
		}
	}
	command, err := r.securityControlCommand(control)
	if err != nil {
		return raftplane.SessionResponse{}, err
	}
	proposal, err := r.ProposeMeta(ctx, command)
	if err != nil {
		return raftplane.SessionResponse{}, err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return raftplane.SessionResponse{}, metaraft.ErrClosed
		}
		if outcome.Err != nil {
			return raftplane.SessionResponse{}, outcome.Err
		}
		if hook := securityTestHooks.AfterNodeSessionWriteResult; hook != nil {
			hook(command.Clone(), outcome.Result)
		}
		response.Control.Result = &outcome.Result
		return response, nil
	case <-ctx.Done():
		return raftplane.SessionResponse{}, ctx.Err()
	}
}

// PrepareServiceStart 仅准备当前Boot的签名输入，不选择代次、不写Meta。
func (r *Runtime) PrepareServiceStart(ctx context.Context, admin meta.AdminContext, expectedEpoch uint64, expectedBootID [16]byte) (meta.BeginServiceTakeoverInput, error) {
	if r == nil {
		return meta.BeginServiceTakeoverInput{}, metaraft.ErrClosed
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return meta.BeginServiceTakeoverInput{}, err
	}
	defer done()
	if r.sessionSigner == nil || r.externalSealed.Load() || admin.Validate() != nil || (expectedEpoch == 0) != (expectedBootID == ([16]byte{})) {
		return meta.BeginServiceTakeoverInput{}, errors.New("服务启动准备参数、签名器或Runtime状态无效")
	}
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	receipt, err := r.localInitReceipt(ctx, r.registrationNonce)
	if err != nil {
		return meta.BeginServiceTakeoverInput{}, err
	}
	startNonce := r.registrationNonce
	input := meta.BeginServiceTakeoverInput{NodeUID: r.options.NodeUID, ExpectedEpoch: expectedEpoch, ExpectedBootID: expectedBootID, Start: meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: r.options.NodeUID, BootID: r.bootID}, Nonce: startNonce}, Receipt: receipt}
	if runner := r.meta.Load(); runner != nil {
		proof, readErr := r.readMetaWithID(ctx, metastore.Query{Kind: metastore.QueryClusterNodes}, r.registrationNonce)
		if readErr != nil {
			return meta.BeginServiceTakeoverInput{}, readErr
		}
		if !currentDirectoryMatches(proof.Value, r.options.NodeUID, receipt) {
			return meta.BeginServiceTakeoverInput{}, errors.New("本机与线性节点目录不匹配")
		}
	} else {
		proof, readErr := r.ReadNodeBootstrap(ctx)
		if readErr != nil {
			return meta.BeginServiceTakeoverInput{}, readErr
		}
		if proof.Proof == nil {
			return meta.BeginServiceTakeoverInput{}, errors.New("缺少线性引导证明")
		}
		view := proof.Proof.Value.BootstrapNode
		if view == nil || view.Validate() != nil || view.Node.State != meta.NodeActive || view.Attributes.Attributes.Roles != meta.NodeRoleData ||
			view.Node.Revision != receipt.Revision || view.Node.Endpoints != receipt.Endpoints || view.Node.Binding != receipt.Binding {
			return meta.BeginServiceTakeoverInput{}, errors.New("纯数据Runtime未由当前ACTIVE目录完整证明")
		}
	}
	signed, err := r.sessionSigner.SignServiceStart(r.options.ClusterUID, r.options.MetaGroupUID, admin, input)
	if err != nil {
		return meta.BeginServiceTakeoverInput{}, err
	}
	return signed, nil
}

// BeginServiceTakeover 是可信controller内部入口；调用者保留原动作与输入以查询不明结果。
func (r *Runtime) BeginServiceTakeover(ctx context.Context, admin meta.AdminContext, input meta.BeginServiceTakeoverInput) (meta.Result, error) {
	if r == nil {
		return meta.Result{}, metaraft.ErrClosed
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return meta.Result{}, err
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
	input = input.Clone()
	command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &input}
	if err := command.Validate(); err != nil {
		return meta.Result{}, err
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return meta.Result{}, err
	}
	runner := r.meta.Load()
	localID := localMetaReplica(r.options)
	if runner == nil || localID == 0 {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	status := runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != localID || !metaConfMember(status.ConfState, localID) {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	read := func(query metastore.Query) (metaraft.ReadProof, error) {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: nonce, Query: query})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err = validateReadProof(proof, nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		m := proof.Value.Meta
		if m.Validate() != nil || proof.ReplicaID != localID || m.ClusterUID != r.options.ClusterUID || m.MetaGroupUID != r.options.MetaGroupUID || m.BootstrapDigest != r.options.metaBootstrapDigest() || m.AppliedPosition.Index != proof.AppliedIndex || m.AppliedPosition.Ordinal != 0 {
			return metaraft.ReadProof{}, errors.New("接管前置线性事实不完整")
		}
		return proof, nil
	}
	history, err := read(metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil {
		return meta.Result{}, err
	}
	if history.Value.Found {
		previous := history.Value.Action
		if previous == nil || previous.ActionID != admin.ActionID || previous.Fingerprint != fingerprint || previous.FirstResult.ActionID != admin.ActionID || previous.FirstResult.NodeUID != input.NodeUID {
			return meta.Result{}, errors.New("接管动作与历史原命令冲突")
		}
		return previous.FirstResult, nil
	}
	proof, err := read(metastore.Query{Kind: metastore.QueryClusterNodes})
	if err != nil {
		return meta.Result{}, err
	}
	receipt := input.Receipt
	if !currentDirectoryMatches(proof.Value, input.NodeUID, receipt) || meta.VerifyServiceStartProof(r.options.ClusterUID, r.options.MetaGroupUID, admin, input) != nil {
		return meta.Result{}, errors.New("启动证明或接管回执不匹配当前ACTIVE节点目录")
	}
	index := directoryNodeIndex(proof.Value, input.NodeUID)
	node := proof.Value.Nodes[index]
	peer := raftplane.Peer{NodeUID: string(node.UID), Endpoint: node.Endpoints.Raft, SAN: node.Binding.SAN, Fingerprint: node.Binding.Fingerprint}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return meta.Result{}, err
	}
	request := raftplane.InitRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(input.NodeUID), ControllerReplicaID: localID, FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest(), ExpectedRevision: receipt.Revision, ExpectedBootID: receipt.BootID}
	var confirmed meta.InitReceipt
	var serviceKey [32]byte
	if input.NodeUID == r.options.NodeUID {
		confirmed, err = r.localInitReceipt(ctx, nonce)
		if err == nil && r.sessionSigner != nil {
			serviceKey = r.sessionSigner.PublicKey()
		}
	} else if proof.Value.NodeAttributes[index].Attributes.Roles&meta.NodeRoleController != 0 {
		header, headerErr := r.controlHeader(string(input.NodeUID), nonce)
		if headerErr != nil {
			return meta.Result{}, headerErr
		}
		response, callErr := r.client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlInitProbe, Nonce: nonce})
		err = callErr
		if err == nil && response.Init != nil {
			confirmed = *response.Init
			serviceKey = response.ServicePublicKey
			if response.BootID != confirmed.BootID {
				err = errors.New("INIT响应外层Boot与回执不一致")
			}
		}
	} else {
		bootstrap, readErr := read(metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: input.NodeUID})
		if readErr != nil {
			return meta.Result{}, readErr
		}
		if bootstrap.Value.BootstrapNode == nil || bootstrap.Value.BootstrapNode.Validate() != nil ||
			bootstrap.Value.BootstrapNode.Node != node || bootstrap.Value.BootstrapNode.Attributes.Attributes != proof.Value.NodeAttributes[index].Attributes {
			return meta.Result{}, errors.New("纯数据节点原始引导来源与当前线性目录不一致")
		}
		peer, err = bootstrapPeer(*bootstrap.Value.BootstrapNode, string(input.NodeUID))
		if err != nil {
			return meta.Result{}, err
		}
		response, callErr := r.client.ProbeNode(ctx, peer, request)
		err = callErr
		if err == nil {
			confirmed = response.Receipt
			serviceKey = response.ServicePublicKey
		}
	}
	if err != nil {
		return meta.Result{}, err
	}
	confirmed.Nonce = receipt.Nonce
	if confirmed != receipt || serviceKey == ([32]byte{}) || serviceKey != input.Start.PublicKey {
		return meta.Result{}, errors.New("反向挑战与接管原回执不一致")
	}
	status = runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != localID || !metaConfMember(status.ConfState, localID) {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	proposal, err := r.ProposeMeta(ctx, command)
	if err != nil {
		return meta.Result{}, err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return meta.Result{}, metaraft.ErrClosed
		}
		return outcome.Result, outcome.Err
	case <-ctx.Done():
		return meta.Result{}, ctx.Err()
	}
}

func directoryNodeIndex(value metastore.ReadValue, uid meta.NodeUID) int {
	for i := range value.Nodes {
		if value.Nodes[i].UID == uid {
			return i
		}
	}
	return -1
}

func currentDirectoryMatches(value metastore.ReadValue, uid meta.NodeUID, receipt meta.InitReceipt) bool {
	index := directoryNodeIndex(value, uid)
	if !value.Found || index < 0 || len(value.NodeAttributes) != len(value.Nodes) {
		return false
	}
	node, attributes := value.Nodes[index], value.NodeAttributes[index]
	roles := attributes.Attributes.Roles
	knownRoles := meta.NodeRoleController | meta.NodeRoleData
	return node.State == meta.NodeActive && node.UID == uid && node.Revision == receipt.Revision && node.Endpoints == receipt.Endpoints && node.Binding == receipt.Binding &&
		attributes.Source != "" && attributes.Attributes.NodeUID == uid && attributes.Attributes.NodeRevision == node.Revision && roles != 0 && roles&^knownRoles == 0
}

// dataSession 先发现本次leader，只向该固定目标发送一次会话操作。
func (r *Runtime) dataSession(ctx context.Context, control raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	if r == nil || localMetaReplica(r.options) != 0 {
		return raftplane.ControlResponse{}, errors.New("会话引导仅供纯数据节点")
	}
	bootstrap, err := r.ReadNodeBootstrap(ctx)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	if bootstrap.Proof == nil || bootstrap.Proof.Value.BootstrapNode == nil || bootstrap.Proof.Value.BootstrapNode.Node.State != meta.NodeActive {
		return raftplane.ControlResponse{}, errors.New("数据节点尚未ACTIVE")
	}
	if r.metaReplica(meta.NodeUID(bootstrap.FromNodeUID)) != bootstrap.Proof.ReplicaID {
		return raftplane.ControlResponse{}, errors.New("引导leader不属于固定Meta成员")
	}
	request := raftplane.SessionRequest{Bootstrap: raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: bootstrap.FromNodeUID, ControllerReplicaID: bootstrap.Proof.ReplicaID, FromBootID: r.bootID, Nonce: control.Nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}, Control: control}
	if raftplane.IsSessionRead(control.Kind) {
		digest, err := raftplane.SessionReadDigest(request)
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		request.ReadProofSignature, err = r.sessionSigner.SignSessionRead(digest)
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
	}
	response, err := r.client.Session(ctx, request)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	return response.Control, nil
}

// HandleNodeInit 只为固定controller提供本次挑战回执，不开放一般控制权限。
func (r *Runtime) HandleNodeInit(ctx context.Context, peer string, request raftplane.InitRequest) (raftplane.InitResponse, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.InitResponse{}, err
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
	if localMetaReplica(r.options) != 0 || r.meta.Load() != nil || r.metaReplica(meta.NodeUID(peer)) == 0 || request.ControllerReplicaID != r.metaReplica(meta.NodeUID(peer)) || request.FromNodeUID != peer || request.ToNodeUID != string(r.options.NodeUID) || request.ClusterUID != string(r.options.ClusterUID) || request.MetaGroupUID != string(r.options.MetaGroupUID) || request.MetaBootstrapDigest != r.options.metaBootstrapDigest() || request.FromBootID == ([16]byte{}) || request.Nonce == ([16]byte{}) || request.ExpectedRevision == 0 {
		return raftplane.InitResponse{}, errors.New("初始化挑战不属于本机及固定controller")
	}
	if request.DiscoverBoot {
		if request.ExpectedBootID != ([16]byte{}) {
			return raftplane.InitResponse{}, errors.New("首次发现不能混入预期Boot")
		}
		// 发现模式必须重新取得当前JOINING事实，不能沿用启动时缓存或ACTIVE身份。
		proof, err := r.ReadNodeBootstrap(ctx)
		if err != nil {
			return raftplane.InitResponse{}, err
		}
		if proof.Proof == nil || proof.Proof.Value.BootstrapNode == nil {
			return raftplane.InitResponse{}, errors.New("首次Boot发现缺少当前登记证明")
		}
		view := proof.Proof.Value.BootstrapNode
		if view.Validate() != nil || view.Node.State != meta.NodeJoining || view.Node.Revision != request.ExpectedRevision {
			return raftplane.InitResponse{}, errors.New("首次Boot发现要求同版本JOINING DATA节点")
		}
	} else if request.ExpectedBootID != r.bootID {
		return raftplane.InitResponse{}, errors.New("初始化挑战Boot不匹配")
	}
	receipt, err := r.localInitReceipt(ctx, request.Nonce)
	if err != nil {
		return raftplane.InitResponse{}, err
	}
	if receipt.Revision != request.ExpectedRevision || !request.DiscoverBoot && receipt.BootID != request.ExpectedBootID {
		return raftplane.InitResponse{}, errors.New("初始化挑战目标版本或boot已改变")
	}
	if err := ctx.Err(); err != nil {
		return raftplane.InitResponse{}, err
	}
	if r.sessionSigner == nil {
		return raftplane.InitResponse{}, errors.New("INIT挑战缺少当前服务签名器")
	}
	return raftplane.InitResponse{Request: request, Receipt: receipt, ServicePublicKey: r.sessionSigner.PublicKey()}, nil
}

// ActivateDataNode 在真实反向挑战后只提交一次固定原命令；错误不证明未提交。
func (r *Runtime) ActivateDataNode(ctx context.Context, admin meta.AdminContext, receipt meta.InitReceipt) (meta.Result, error) {
	if r == nil {
		return meta.Result{}, metaraft.ErrClosed
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return meta.Result{}, err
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
	command := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: &admin, ActivateNode: &meta.ActivateNodeInput{NodeUID: receipt.NodeUID, ExpectedRevision: receipt.Revision, Receipt: receipt}}
	if err := command.Validate(); err != nil {
		return meta.Result{}, err
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		return meta.Result{}, err
	}
	runner := r.meta.Load()
	localID := localMetaReplica(r.options)
	if runner == nil || localID == 0 {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	status := runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != localID || !metaConfMember(status.ConfState, localID) {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	read := func(query metastore.Query) (metaraft.ReadProof, error) {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: nonce, Query: query})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		proof, err = validateReadProof(proof, nonce, r.options.MetaIdentity(), query)
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		m := proof.Value.Meta
		if m.Validate() != nil || proof.ReplicaID != localID || m.ClusterUID != r.options.ClusterUID || m.MetaGroupUID != r.options.MetaGroupUID || m.BootstrapDigest != r.options.metaBootstrapDigest() || m.AppliedPosition.Index != proof.AppliedIndex || m.AppliedPosition.Ordinal != 0 {
			return metaraft.ReadProof{}, errors.New("激活前置线性事实不完整")
		}
		return proof, nil
	}
	history, err := read(metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil {
		return meta.Result{}, err
	}
	if history.Value.Found {
		previous := history.Value.Action
		if previous == nil || previous.ActionID != admin.ActionID || previous.Fingerprint != fingerprint || previous.FirstResult.ActionID != admin.ActionID || previous.FirstResult.NodeUID != receipt.NodeUID {
			return meta.Result{}, errors.New("激活动作与历史原命令冲突")
		}
		return previous.FirstResult, nil
	}
	proof, err := read(metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: receipt.NodeUID})
	if err != nil {
		return meta.Result{}, err
	}
	view := proof.Value.BootstrapNode
	if !proof.Value.Found || view == nil || view.Node.State != meta.NodeJoining || view.Node.Revision != receipt.Revision || view.Node.Endpoints != receipt.Endpoints || view.Node.Binding != receipt.Binding {
		return meta.Result{}, errors.New("激活原回执不匹配当前JOINING登记")
	}
	peer, err := bootstrapPeer(*view, string(receipt.NodeUID))
	if err != nil {
		return meta.Result{}, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return meta.Result{}, err
	}
	request := raftplane.InitRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID), FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(receipt.NodeUID), ControllerReplicaID: localID, FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest(), ExpectedRevision: receipt.Revision, ExpectedBootID: receipt.BootID}
	response, err := r.client.ProbeNode(ctx, peer, request)
	if err != nil {
		return meta.Result{}, err
	}
	confirmed := response.Receipt
	confirmed.Nonce = receipt.Nonce
	if confirmed != receipt {
		return meta.Result{}, errors.New("反向挑战与激活原回执不一致")
	}
	status = runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != localID {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	proposal, err := r.ProposeMeta(ctx, command)
	if err != nil {
		return meta.Result{}, err
	}
	select {
	case outcome, ok := <-proposal.Done:
		if !ok {
			return meta.Result{}, metaraft.ErrClosed
		}
		if outcome.Err == nil && outcome.Result.Code == meta.CodeApplied {
			if hook := securityTestHooks.AfterDataActivationResult; hook != nil {
				if err := hook(command.Clone(), outcome.Result); err != nil {
					return meta.Result{}, errors.Join(metaraft.ErrUnknown, err)
				}
			}
		}
		return outcome.Result, outcome.Err
	case <-ctx.Done():
		return meta.Result{}, ctx.Err()
	}
}

// ReadNodeBootstrap 只读取本机登记事实，不缓存服务资格，也不提交任何写入。
func (r *Runtime) ReadNodeBootstrap(ctx context.Context) (raftplane.BootstrapResponse, error) {
	if r == nil {
		return raftplane.BootstrapResponse{}, metaraft.ErrClosed
	}
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	defer done()
	if localMetaReplica(r.options) != 0 || r.meta.Load() != nil || r.client == nil || len(r.options.MetaPeers) == 0 {
		return raftplane.BootstrapResponse{}, errors.New("仅无本机Meta的data-only Runtime可读取节点引导事实")
	}
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, timeoutCancel := context.WithTimeout(ctx, budget)
	defer timeoutCancel()
	return readBootstrapSeeds(ctx, r.options.MetaPeers, func(seedCtx context.Context, seed metastore.Peer, nonce [16]byte) (raftplane.BootstrapResponse, error) {
		request := raftplane.BootstrapRequest{ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID),
			FromNodeUID: string(r.options.NodeUID), ToNodeUID: string(seed.NodeUID), ControllerReplicaID: seed.ReplicaID,
			FromBootID: r.bootID, Nonce: nonce, MetaBootstrapDigest: r.options.metaBootstrapDigest()}
		return r.client.BootstrapNode(seedCtx, request)
	})
}

// resolveBootstrapPeer只用真实已提交的内存目录候选认证握手；授权仍由端点重新线性读取。
func (r *Runtime) resolveBootstrapPeer(ctx context.Context, node string) (resolved raftplane.Peer, resolveErr error) {
	started := time.Now()
	defer func() {
		if r != nil {
			if hook := securityTestHooks.AfterBootstrapCandidateRead; hook != nil {
				hook(r.options.NodeUID, node, time.Since(started), resolveErr)
			}
		}
	}()
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.Peer{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	ctx, timeoutCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer timeoutCancel()
	query := metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: meta.NodeUID(node)}
	if err := query.Validate(); err != nil {
		return raftplane.Peer{}, err
	}
	for _, peer := range r.options.Peers {
		if peer.NodeUID == node {
			return raftplane.Peer{}, errors.New("固定节点不能使用动态引导身份")
		}
	}
	if r.metaReplica(meta.NodeUID(node)) != 0 {
		return raftplane.Peer{}, errors.New("Meta 成员不能使用动态引导身份")
	}
	runner := r.meta.Load()
	if runner == nil {
		return raftplane.Peer{}, errors.Join(raftplane.ErrBootstrapMetadataUnavailable, metaraft.ErrClosed)
	}
	candidate, found, err := runner.BootstrapCandidate(ctx, query.NodeUID)
	if err != nil {
		if errors.Is(err, metastore.ErrBootstrapCandidateUnavailable) || errors.Is(err, metaraft.ErrClosed) {
			return raftplane.Peer{}, errors.Join(raftplane.ErrBootstrapMetadataUnavailable, err)
		}
		return raftplane.Peer{}, err
	}
	if !found || candidate.Meta.Validate() != nil || candidate.Meta.ClusterUID != r.options.ClusterUID || candidate.Meta.MetaGroupUID != r.options.MetaGroupUID || candidate.Meta.BootstrapDigest != r.options.metaBootstrapDigest() || candidate.Meta.AppliedPosition.Index == 0 || candidate.Meta.AppliedPosition.Ordinal != 0 {
		return raftplane.Peer{}, errors.New("引导节点缺少当前登记事实")
	}
	n := candidate.Node
	if n.Validate() != nil || string(n.UID) != node || candidate.Attributes.Validate() != nil || candidate.Attributes.Attributes.NodeUID != n.UID || candidate.Attributes.Attributes.NodeRevision != n.Revision || candidate.Attributes.Attributes.Roles != meta.NodeRoleData {
		return raftplane.Peer{}, errors.New("引导内存候选身份或目录属性不一致")
	}
	host, _, err := net.SplitHostPort(n.Endpoints.Raft)
	if err != nil || host != n.Binding.SAN {
		return raftplane.Peer{}, errors.New("引导内存候选端点与SAN不匹配")
	}
	peer := raftplane.Peer{NodeUID: node, Endpoint: n.Endpoints.Raft, SAN: n.Binding.SAN, Fingerprint: n.Binding.Fingerprint, FaultDomain: candidate.Attributes.Attributes.FaultDomain}
	if err := ctx.Err(); err != nil {
		return raftplane.Peer{}, err
	}
	return peer, nil
}

// bootstrapPeer 从当前真实绑定构造有限动态身份，未知故障域保持为空。
func bootstrapPeer(view metastore.NodeBootstrapView, uid string) (raftplane.Peer, error) {
	if err := view.Validate(); err != nil {
		return raftplane.Peer{}, err
	}
	node := view.Node
	if string(node.UID) != uid {
		return raftplane.Peer{}, errors.New("引导记录与真实节点身份不匹配")
	}
	host, _, err := net.SplitHostPort(node.Endpoints.Raft)
	if err != nil || host != node.Binding.SAN {
		return raftplane.Peer{}, errors.New("引导节点端点与证书 SAN 不匹配")
	}
	return raftplane.Peer{NodeUID: uid, Endpoint: node.Endpoints.Raft, SAN: node.Binding.SAN, Fingerprint: node.Binding.Fingerprint, FaultDomain: view.Attributes.Attributes.FaultDomain}, nil
}

// HandleNodeBootstrap 只返回真实 TLS 调用者自身的一次本机 quorum 读取证明。
func (r *Runtime) HandleNodeBootstrap(ctx context.Context, peer raftplane.Peer, request raftplane.BootstrapRequest) (raftplane.BootstrapResponse, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, timeoutCancel := context.WithTimeout(ctx, budget)
	defer timeoutCancel()
	query := metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: meta.NodeUID(request.FromNodeUID)}
	if err := query.Validate(); err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	if request.FromNodeUID != peer.NodeUID || request.FromNodeUID == request.ToNodeUID || request.ClusterUID != string(r.options.ClusterUID) || request.MetaGroupUID != string(r.options.MetaGroupUID) || request.ToNodeUID != string(r.options.NodeUID) || request.ControllerReplicaID == 0 || request.ControllerReplicaID != r.metaReplica(r.options.NodeUID) || request.FromBootID == ([16]byte{}) || request.Nonce == ([16]byte{}) || request.MetaBootstrapDigest == ([32]byte{}) || request.MetaBootstrapDigest != r.options.metaBootstrapDigest() {
		return raftplane.BootstrapResponse{}, errors.New("引导读取 scope、目标或调用者身份不匹配")
	}
	for _, fixed := range r.options.Peers {
		if fixed.NodeUID == request.FromNodeUID {
			return raftplane.BootstrapResponse{}, errors.New("固定节点不能使用动态引导读取")
		}
	}
	if r.metaReplica(meta.NodeUID(request.FromNodeUID)) != 0 {
		return raftplane.BootstrapResponse{}, errors.New("Meta 成员不能使用动态引导读取")
	}
	runner := r.meta.Load()
	if runner == nil {
		return raftplane.BootstrapResponse{}, metaraft.ErrClosed
	}
	status := runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != request.ControllerReplicaID || !metaConfMember(status.ConfState, request.ControllerReplicaID) {
		return raftplane.BootstrapResponse{}, metaraft.ErrNotLeader
	}
	proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: request.Nonce, Query: query})
	if err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	proof, err = validateReadProof(proof, request.Nonce, r.options.MetaIdentity(), query)
	if err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	value := proof.Value
	if proof.ReplicaID != request.ControllerReplicaID || !value.Found || value.BootstrapNode == nil || value.Meta.Validate() != nil || value.Meta.ClusterUID != r.options.ClusterUID || value.Meta.MetaGroupUID != r.options.MetaGroupUID || value.Meta.BootstrapDigest != request.MetaBootstrapDigest || value.Meta.AppliedPosition.Index != proof.AppliedIndex || value.Meta.AppliedPosition.Ordinal != 0 {
		return raftplane.BootstrapResponse{}, errors.New("引导读取证明与当前 Meta 事实不匹配")
	}
	if !reflect.DeepEqual(value, metastore.ReadValue{Found: true, Meta: value.Meta, BootstrapNode: value.BootstrapNode}) {
		return raftplane.BootstrapResponse{}, errors.New("引导读取证明包含额外业务载荷")
	}
	current, err := bootstrapPeer(*value.BootstrapNode, peer.NodeUID)
	if err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	op := value.BootstrapNode.Operation
	if current.SAN != peer.SAN || current.Fingerprint != peer.Fingerprint || op.ClusterUID != value.Meta.ClusterUID || op.MetaGroupUID != value.Meta.MetaGroupUID || op.FirstResult.AppliedPosition.Index > proof.AppliedIndex {
		return raftplane.BootstrapResponse{}, errors.New("真实 TLS 身份与最新登记绑定不匹配")
	}
	if err := ctx.Err(); err != nil {
		return raftplane.BootstrapResponse{}, err
	}
	return raftplane.BootstrapResponse{ClusterUID: request.ClusterUID, MetaGroupUID: request.MetaGroupUID, FromNodeUID: request.ToNodeUID, ToNodeUID: request.FromNodeUID, ControllerBootID: r.bootID, CallerBootID: request.FromBootID, Nonce: request.Nonce, Proof: &proof}, nil
}

var _ raftplane.NodeBootstrapHandler = (*Runtime)(nil)

// HandleServiceLifecycle 以当前TLS目录绑定约束自身启动；历史查询不产生资格或重发写入。
func (r *Runtime) HandleServiceLifecycle(ctx context.Context, peer raftplane.Peer, request raftplane.ServiceLifecycleRequest) (_ raftplane.ServiceLifecycleResponse, err error) {
	beforeOwnGrantProposal := request.Kind == raftplane.ServiceLifecycleOwnGrant
	defer func() {
		if beforeOwnGrantProposal && err != nil {
			err = errors.Join(raftplane.ErrOwnGrantNotAdmitted, err)
		}
	}()
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	defer done()
	if err := request.Validate(); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	b := request.Bootstrap
	localID := localMetaReplica(r.options)
	if b.ClusterUID != string(r.options.ClusterUID) || b.MetaGroupUID != string(r.options.MetaGroupUID) || b.MetaBootstrapDigest != r.options.metaBootstrapDigest() || b.ToNodeUID != string(r.options.NodeUID) || b.ControllerReplicaID != localID && request.Retirement == nil || localID == 0 && request.Control == nil && request.Retirement == nil || peer.NodeUID != b.FromNodeUID {
		return raftplane.ServiceLifecycleResponse{}, errors.New("自身启动信封与实际TLS节点或固定controller不匹配")
	}
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	budget := r.options.Limits.RequestTimeout
	if budget == 0 {
		budget = raftplane.DefaultLimits().RequestTimeout
	}
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	if request.Control != nil {
		return r.handleTargetCapabilityControl(ctx, peer, request)
	}
	if request.Retirement != nil {
		return r.handleServiceRetirementTarget(ctx, peer, request)
	}
	runner := r.meta.Load()
	if runner == nil {
		return raftplane.ServiceLifecycleResponse{}, metaraft.ErrClosed
	}
	status := runner.Status()
	if !status.Ready || !status.Leader || status.LeaderID != localID || !metaConfMember(status.ConfState, localID) {
		return raftplane.ServiceLifecycleResponse{}, metaraft.ErrNotLeader
	}
	read := func(q metastore.Query, nonce [16]byte) (metaraft.ReadProof, error) {
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: nonce, Query: q})
		if err != nil {
			return metaraft.ReadProof{}, err
		}
		return validateReadProof(proof, nonce, r.options.MetaIdentity(), q)
	}
	var directoryNonce [16]byte
	if _, err = rand.Read(directoryNonce[:]); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	directory, err := read(metastore.Query{Kind: metastore.QueryClusterNodes}, directoryNonce)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	if err := r.validateServiceStartDirectory(directory); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	index := directoryNodeIndex(directory.Value, meta.NodeUID(peer.NodeUID))
	if index < 0 || directory.Value.Nodes[index].Binding.SAN != peer.SAN || directory.Value.Nodes[index].Binding.Fingerprint != peer.Fingerprint {
		return raftplane.ServiceLifecycleResponse{}, errors.New("自身启动的实际TLS绑定与当前线性目录不符")
	}
	if request.Kind == raftplane.ServiceLifecycleReplicaProgress {
		input := request.ReplicaProgress
		result, err := r.proposeMetaResult(ctx, meta.Command{Kind: meta.CmdAdvanceReplicaReplacement, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, AdvanceReplicaReplacement: input})
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		if result.Code != meta.CodeApplied && result.Code != meta.CodeAlreadyApplied {
			return raftplane.ServiceLifecycleResponse{}, errors.New("当前替换证据未被 Meta 接受")
		}
		return raftplane.ServiceLifecycleResponse{Bootstrap: b, Kind: request.Kind}, nil
	}
	if request.Kind == raftplane.ServiceLifecycleOwnStart {
		if _, err := r.BeginServiceTakeover(ctx, request.Admin, request.Takeover); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
	} else if request.Kind == raftplane.ServiceLifecycleOwnGrant {
		beforeOwnGrantProposal = false
		if err := r.commitOwnServiceDataGrant(ctx, request, directory.Value, index); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
	}
	proof, err := read(metastore.Query{Kind: metastore.QueryAction, ActionID: request.Admin.ActionID}, b.Nonce)
	if err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	response := raftplane.ServiceLifecycleResponse{Bootstrap: b, Kind: request.Kind, ActionProof: &proof}
	if proof.Value.Found {
		if proof.Value.Action == nil {
			return raftplane.ServiceLifecycleResponse{}, errors.New("原动作证明缺少回执")
		}
		var auditNonce [16]byte
		if _, err := rand.Read(auditNonce[:]); err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		if auditNonce == b.Nonce {
			return raftplane.ServiceLifecycleResponse{}, errors.New("原动作与审计读取标识意外重复")
		}
		auditProof, err := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: proof.Value.Action.AuditSequence}, auditNonce)
		if err != nil {
			return raftplane.ServiceLifecycleResponse{}, err
		}
		if request.Grant != nil {
			response.GrantProof = &auditProof
		} else {
			response.ClaimProof = &auditProof
		}
	}
	if err := request.ValidateResponse(response); err != nil {
		return raftplane.ServiceLifecycleResponse{}, err
	}
	return response, nil
}

var _ raftplane.NodeServiceLifecycleHandler = (*Runtime)(nil)

func (r *Runtime) validateServiceStartDirectory(proof metaraft.ReadProof) error {
	v := proof.Value
	m := v.Meta
	if !v.Found || m.Validate() != nil || m.ClusterUID != r.options.ClusterUID || m.MetaGroupUID != r.options.MetaGroupUID || m.BootstrapDigest != r.options.metaBootstrapDigest() || m.AppliedPosition.Index != proof.AppliedIndex || m.AppliedPosition.Ordinal != 0 || len(v.Nodes) == 0 || len(v.Nodes) > metastore.MaxClusterNodes || len(v.NodeAttributes) != len(v.Nodes) || !reflect.DeepEqual(v, metastore.ReadValue{Found: true, Meta: m, Nodes: v.Nodes, NodeAttributes: v.NodeAttributes}) {
		return errors.New("自身启动目录证明范围、位置或载荷不完整")
	}
	for i, node := range v.Nodes {
		attribute := v.NodeAttributes[i]
		if node.Validate() != nil || attribute.Validate() != nil || attribute.Attributes.NodeUID != node.UID || attribute.Attributes.NodeRevision != node.Revision || i > 0 && v.Nodes[i-1].UID >= node.UID {
			return errors.New("自身启动目录节点或属性不一致")
		}
	}
	return nil
}

// handleSecurityControl 只处理协议固定的安全载荷；网络层已先验证mTLS和签名。
func (r *Runtime) handleSecurityControl(ctx context.Context, peer string, header raftplane.Header, request raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	status := r.MetaStatus()
	if !status.Ready || !metaConfMember(status.ConfState, header.From) || !metaConfMember(status.ConfState, header.To) || r.peerForReplica(header.From) != peer {
		return raftplane.ControlResponse{}, metaraft.ErrNotLeader
	}
	if !status.Leader || r.peerForReplica(status.LeaderID) != string(r.options.NodeUID) {
		return raftplane.ControlResponse{}, metaraft.ErrNotLeader
	}
	if request.Kind == raftplane.ControlAuthority {
		q := metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: request.Authority.Claim, Use: request.Authority.Use, Instance: request.Authority.Instance, PublicKey: request.Authority.PublicKey, QueueUIDs: request.Authority.QueueUIDs}}
		proof, err := r.meta.Load().ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: request.Nonce, Query: q})
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		proof, err = validateReadProof(proof, request.Nonce, r.options.MetaIdentity(), q)
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		return raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID, Proof: &proof}, nil
	}
	command, err := r.securityControlCommand(request)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	result, err := r.proposeMetaResult(ctx, command)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	return raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID, Result: &result}, nil
}

func (r *Runtime) securityControlCommand(request raftplane.ControlRequest) (meta.Command, error) {
	var command meta.Command
	switch request.Kind {
	case raftplane.ControlRegisterService:
		instance := request.Registration.Instance
		command = meta.Command{Kind: meta.CmdRegisterService, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: securityAdmin("service-register", instance, "服务实例登记"), RegisterService: request.Registration}
	case raftplane.ControlRecordServiceInstall:
		receipt := request.Install.Receipt
		command = meta.Command{Kind: meta.CmdRecordServiceInstall, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: securityAdmin("service-install", receipt.Instance, fmt.Sprintf("安装 epoch %d", receipt.SecurityEpoch)), RecordServiceInstall: request.Install}
		command.Admin.ActionID = serviceInstallActionID(receipt.Instance, receipt)
	case raftplane.ControlRecordServiceStop:
		receipt := request.Stop.Receipt
		command = meta.Command{Kind: meta.CmdRecordServiceStop, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: securityAdmin("service-stop", receipt.Instance, "服务永久停服"), RecordServiceStop: request.Stop}
		command.Admin.ActionID = securityAction("service-stop", receipt.Instance, fmt.Sprintf("%x", receipt.Nonce))
	case raftplane.ControlRecordPolicyObservation:
		observation := request.Observation.Observation
		instance := meta.ServiceInstanceID{NodeUID: observation.NodeUID, BootID: observation.BootID}
		command = meta.Command{Kind: meta.CmdRecordPolicyObservation, ClusterUID: r.options.ClusterUID, MetaGroupUID: r.options.MetaGroupUID, Admin: securityAdmin("policy-observation", instance, "确认策略已安装"), RecordPolicyObservation: request.Observation}
		command.Admin.ActionID = securityAction("policy-observation", instance, string(request.Observation.ActionID), string(observation.PartitionUID), fmtUint(observation.MetaReadIndex))
	default:
		return command, errors.New("未知安全控制种类")
	}
	return command, nil
}

func (r *Runtime) proposeTypedControl(ctx context.Context, kind raftplane.ControlKind, request raftplane.ControlRequest) (meta.Result, error) {
	if localMetaReplica(r.options) == 0 {
		request.Kind = kind
		command, err := r.securityControlCommand(request)
		if err != nil {
			return meta.Result{}, err
		}
		if err := command.Validate(); err != nil {
			return meta.Result{}, err
		}
		if err := ctx.Err(); err != nil {
			return meta.Result{}, err
		}
		cached, err := r.prepareDataServiceCommand(command)
		if err != nil {
			return meta.Result{}, err
		}
		if cached != nil {
			return *cached, nil
		}
		response, err := r.dataSession(ctx, request)
		if err != nil {
			return meta.Result{}, err
		}
		if response.Result == nil || response.Result.ActionID != command.Admin.ActionID || response.Result.AuditSequence == 0 || response.Result.AppliedPosition.Index == 0 || response.Result.AppliedPosition.Ordinal != 0 {
			return meta.Result{}, errors.New("自身服务写响应与原动作不匹配")
		}
		if err := r.recordDataServiceResult(command, *response.Result); err != nil {
			return meta.Result{}, err
		}
		return *response.Result, nil
	}
	status := r.MetaStatus()
	if !status.Enabled || !status.Ready {
		return meta.Result{}, metaraft.ErrNotLeader
	}
	request.Kind = kind
	target := r.peerForReplica(status.LeaderID)
	if target == "" {
		return meta.Result{}, errors.New("Meta leader不在固定成员表")
	}
	header, err := r.controlHeader(target, request.Nonce)
	if err != nil {
		return meta.Result{}, err
	}
	if err := request.Validate(header); err != nil {
		return meta.Result{}, err
	}
	if status.Leader && r.peerForReplica(status.LeaderID) == string(r.options.NodeUID) {
		if kind == raftplane.ControlAuthority {
			return meta.Result{}, errors.New("AUTHORITY不是写控制")
		}
		command, err := r.securityControlCommand(request)
		if err != nil {
			return meta.Result{}, err
		}
		return r.proposeMetaResult(ctx, command)
	}
	response, err := r.client.Control(ctx, header, request)
	if err != nil {
		return meta.Result{}, err
	}
	if response.Result == nil || response.Nonce != request.Nonce || response.BootID == ([16]byte{}) {
		return meta.Result{}, errors.New("安全控制Meta响应无效")
	}
	return *response.Result, nil
}
