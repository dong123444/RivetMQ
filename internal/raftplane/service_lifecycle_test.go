package raftplane

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func serviceLifecycleGrantFixture(t *testing.T) ServiceLifecycleRequest {
	t.Helper()
	start := serviceLifecycleOwnStartFixture()
	admin := meta.AdminContext{ActionID: "own-grant-1", Principal: "node", Reason: "申请固定DATA目标"}
	input := meta.GrantServiceDataInput{Claim: meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}, PublicKey: start.Takeover.Start.PublicKey, ActionID: "claim-1", Position: queue.Position{Index: 1}}, SecurityEpoch: 1, SecurityDigest: [32]byte{7}, Nonce: [16]byte{8}, Targets: []queue.ServiceTarget{{ClusterUID: "cluster", MetaGroupUID: "meta", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "o", LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{9}}}}
	message, err := meta.ServiceDataGrantSigningBytes(admin, input)
	if err != nil {
		t.Fatal(err)
	}
	seed := [32]byte{21}
	input.Signature = ed25519.Sign(ed25519.NewKeyFromSeed(seed[:]), message)
	if err := meta.VerifyServiceDataGrantRequest(admin, input); err != nil {
		t.Fatal(err)
	}
	bootstrap := start.Bootstrap
	bootstrap.Nonce = input.Nonce
	raw, err := json.Marshal(map[string]any{"Bootstrap": bootstrap, "Kind": "OWN_GRANT", "Admin": admin, "Grant": input})
	if err != nil {
		t.Fatal(err)
	}
	var request ServiceLifecycleRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		t.Fatal(err)
	}
	return request
}

func TestServiceLifecycleOwnGrantAcceptsValidSignedRequest(t *testing.T) {
	if err := serviceLifecycleGrantFixture(t).Validate(); err != nil {
		t.Fatal("完整签名的自身DATA授权请求应通过窄协议", err)
	}
}

func TestServiceLifecycleOwnGrantRejectsSubstitution(t *testing.T) {
	for name, mutate := range map[string]func(*ServiceLifecycleRequest){
		"signature":         func(r *ServiceLifecycleRequest) { r.Grant.Signature[0] ^= 1 },
		"subject":           func(r *ServiceLifecycleRequest) { r.Bootstrap.FromNodeUID = "other" },
		"meta scope":        func(r *ServiceLifecycleRequest) { r.Bootstrap.MetaGroupUID = "other" },
		"boot":              func(r *ServiceLifecycleRequest) { r.Bootstrap.FromBootID[0]++ },
		"nonce":             func(r *ServiceLifecycleRequest) { r.Bootstrap.Nonce[0]++ },
		"fingerprint":       func(r *ServiceLifecycleRequest) { r.ExpectedFingerprint[0]++ },
		"mixed takeover":    func(r *ServiceLifecycleRequest) { r.Takeover = serviceLifecycleOwnStartFixture().Takeover },
		"missing grant":     func(r *ServiceLifecycleRequest) { r.Grant = nil },
		"oversized targets": func(r *ServiceLifecycleRequest) { r.Grant.Targets = make([]queue.ServiceTarget, 1025) },
		"start kind":        func(r *ServiceLifecycleRequest) { r.Kind = ServiceLifecycleOwnStart },
	} {
		t.Run(name, func(t *testing.T) {
			r := serviceLifecycleGrantFixture(t)
			mutate(&r)
			if err := r.Validate(); err == nil {
				t.Fatal("篡改或混合授权请求被接受")
			}
		})
	}
	r := serviceLifecycleGrantFixture(t)
	r.Kind = ServiceLifecycleOwnGrantResult
	r.Bootstrap.FromBootID[0]++
	r.Bootstrap.Nonce[0]++
	if err := r.Validate(); err != nil {
		t.Fatal("同节点新Boot必须能只读确认旧签名请求", err)
	}
}

func serviceLifecycleGrantProofFixture(t *testing.T) (ServiceLifecycleRequest, ServiceLifecycleResponse) {
	t.Helper()
	request, response := serviceLifecycleAppliedProofFixture(t)
	request = serviceLifecycleGrantFixture(t)
	fp, err := meta.AdminFingerprint(request.signedCommand())
	if err != nil {
		t.Fatal(err)
	}
	result := meta.Result{Code: meta.CodeApplied, ActionID: request.Admin.ActionID, NodeUID: request.Grant.Claim.Instance.NodeUID, Revision: request.Grant.Claim.Instance.ServiceEpoch, AuditSequence: 1, AppliedPosition: queue.Position{Index: 5}}
	original := request.Grant.Clone()
	audit := meta.AuditRecord{Sequence: 1, Position: result.AppliedPosition, Context: request.Admin, Kind: meta.CmdGrantServiceData, Fingerprint: fp, GrantRequest: &original, Result: result, ServiceLifecycleDigest: [32]byte{9}}
	if err := audit.Validate(); err != nil {
		t.Fatal(err)
	}
	response.Bootstrap, response.Kind = request.Bootstrap, request.Kind
	response.ActionProof.RequestID = request.Bootstrap.Nonce
	response.ActionProof.Value.Action = &meta.ActionReceipt{ActionID: request.Admin.ActionID, Fingerprint: fp, AuditSequence: 1, FirstResult: result}
	response.GrantProof = response.ClaimProof
	response.ClaimProof = nil
	response.GrantProof.Value.Audit = &audit
	return request, response
}

func TestServiceLifecycleOwnGrantRequiresOriginalAudit(t *testing.T) {
	request, response := serviceLifecycleGrantProofFixture(t)
	if err := request.ValidateResponse(response); err != nil {
		t.Fatal("原始授权证明应成立", err)
	}
	for name, mutate := range map[string]func(*ServiceLifecycleResponse){
		"missing audit": func(r *ServiceLifecycleResponse) { r.GrantProof = nil },
		"claim proof":   func(r *ServiceLifecycleResponse) { r.ClaimProof = r.GrantProof },
		"nonce":         func(r *ServiceLifecycleResponse) { r.ActionProof.RequestID[0]++ },
		"subject":       func(r *ServiceLifecycleResponse) { r.ActionProof.Value.Action.FirstResult.NodeUID = "other" },
		"epoch":         func(r *ServiceLifecycleResponse) { r.ActionProof.Value.Action.FirstResult.Revision++ },
		"run":           func(r *ServiceLifecycleResponse) { r.GrantProof.RunID[0]++ },
		"old read":      func(r *ServiceLifecycleResponse) { r.GrantProof.ReadIndex-- },
		"extra value":   func(r *ServiceLifecycleResponse) { r.GrantProof.Value.Node = &meta.NodeRecord{} },
		"request":       func(r *ServiceLifecycleResponse) { r.GrantProof.Value.Audit.GrantRequest.Targets[0].PlacementEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			r, p := serviceLifecycleGrantProofFixture(t)
			mutate(&p)
			if err := r.ValidateResponse(p); err == nil {
				t.Fatal("不完整或篡改授权证明被接受")
			}
		})
	}
	request.Kind = ServiceLifecycleOwnGrantResult
	response.Kind = request.Kind
	response.ActionProof.Value.Found, response.ActionProof.Value.Action, response.GrantProof = false, nil, nil
	if err := request.ValidateResponse(response); err != nil {
		t.Fatal("原Action查无应保留只读Absent", err)
	}
	request.Kind, response.Kind = ServiceLifecycleOwnGrant, ServiceLifecycleOwnGrant
	if err := request.ValidateResponse(response); err == nil {
		t.Fatal("写申请不得以Absent冒充已提交")
	}
}

func serviceLifecycleOwnStartFixture() ServiceLifecycleRequest {
	seed := [32]byte{21}
	private := ed25519.NewKeyFromSeed(seed[:])
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	admin := meta.AdminContext{ActionID: "own-start-1", Principal: "node-bootstrap", Reason: "恢复本节点服务"}
	input := meta.BeginServiceTakeoverInput{
		NodeUID: "a",
		Start: meta.ServiceStartProof{
			Identity:  meta.ServiceBootIdentity{NodeUID: "a", BootID: [16]byte{1}},
			PublicKey: public,
			Nonce:     [16]byte{2},
		},
		Receipt: meta.InitReceipt{
			NodeUID: "a", Revision: 1, Capacity: 1, BootID: [16]byte{1}, Nonce: [16]byte{3},
			Endpoints: meta.EndpointSet{Client: "127.0.0.1:6001", Admin: "127.0.0.1:6002", Raft: "127.0.0.1:7001"},
			Binding:   meta.CertificateBinding{SAN: "a.test", Fingerprint: [32]byte{4}},
		},
	}
	input.Start.Signature = ed25519.Sign(private, meta.ServiceStartSigningBytes("cluster", "meta", admin, input))
	return ServiceLifecycleRequest{
		Bootstrap: BootstrapRequest{
			ClusterUID: "cluster", MetaGroupUID: "meta", FromNodeUID: "a", ToNodeUID: "b",
			ControllerReplicaID: 2, FromBootID: [16]byte{1}, Nonce: [16]byte{2}, MetaBootstrapDigest: [32]byte{5},
		},
		Kind: ServiceLifecycleOwnStart, Admin: admin, Takeover: input,
	}
}

func TestServiceLifecycleOwnStartAcceptsValidSignedCurrentBoot(t *testing.T) {
	request := serviceLifecycleOwnStartFixture()
	if err := request.Validate(); err != nil {
		t.Fatalf("有效的当前启动接管请求应通过协议校验: %v", err)
	}
}

func TestServiceLifecycleOwnStartAllowsControllerSelfRequest(t *testing.T) {
	request := serviceLifecycleOwnStartFixture()
	request.Bootstrap.ToNodeUID = request.Bootstrap.FromNodeUID
	request.Bootstrap.ControllerReplicaID = 1
	if err := request.Validate(); err != nil {
		t.Fatal("RF1自身启动不能沿用动态bootstrap的禁止自请求限制", err)
	}
}

func TestServiceLifecycleOwnStartRejectsEnvelopeAndSignatureSubstitution(t *testing.T) {
	mutations := map[string]func(*ServiceLifecycleRequest){
		"boot mismatch":        func(r *ServiceLifecycleRequest) { r.Bootstrap.FromBootID = [16]byte{9} },
		"nonce mismatch":       func(r *ServiceLifecycleRequest) { r.Bootstrap.Nonce = [16]byte{9} },
		"requester mismatch":   func(r *ServiceLifecycleRequest) { r.Bootstrap.FromNodeUID = "other" },
		"target missing":       func(r *ServiceLifecycleRequest) { r.Bootstrap.ToNodeUID = "" },
		"bad signature":        func(r *ServiceLifecycleRequest) { r.Takeover.Start.Signature[0] ^= 1 },
		"unknown kind":         func(r *ServiceLifecycleRequest) { r.Kind = "ARBITRARY_META_COMMAND" },
		"fingerprint mismatch": func(r *ServiceLifecycleRequest) { r.ExpectedFingerprint = [32]byte{8} },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			request := serviceLifecycleOwnStartFixture()
			mutate(&request)
			if err := request.Validate(); err == nil {
				t.Fatal("篡改的服务生命周期请求被接受")
			}
		})
	}
}

func TestServiceLifecycleOwnClaimResultAllowsHistoricalBootReadOnly(t *testing.T) {
	request := serviceLifecycleOwnStartFixture()
	request.Kind = ServiceLifecycleOwnClaimResult
	request.Bootstrap.FromBootID = [16]byte{7}
	request.Bootstrap.Nonce = [16]byte{8}
	if err := request.Validate(); err != nil {
		t.Fatalf("历史签名Boot的只读结果查询应通过校验: %v", err)
	}
	request.Kind = ServiceLifecycleOwnStart
	if err := request.Validate(); err == nil {
		t.Fatal("旧Boot签名被当作当前OwnStart接受")
	}
}

func serviceLifecycleAppliedProofFixture(t *testing.T) (ServiceLifecycleRequest, ServiceLifecycleResponse) {
	t.Helper()
	request := serviceLifecycleOwnStartFixture()
	command := request.signedCommand()
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	position := queue.Position{Index: 5}
	result := meta.Result{Code: meta.CodeApplied, ActionID: request.Admin.ActionID, AuditSequence: 1, AppliedPosition: position, NodeUID: request.Takeover.NodeUID, Revision: 1}
	session := meta.ServiceSessionRecord{
		ClusterUID: "cluster", NodeUID: "a", Epoch: 1,
		Instance:  meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: request.Takeover.Start.Identity.BootID},
		PublicKey: request.Takeover.Start.PublicKey, Phase: meta.ServiceSessionClaimed,
		ClaimActionID: request.Admin.ActionID, ClaimPosition: position,
	}
	audit := meta.AuditRecord{
		ServiceLifecycleDigest: [32]byte{9}, Sequence: 1, Position: position,
		Context: request.Admin, Kind: meta.CmdBeginServiceTakeover, Fingerprint: fingerprint,
		Result: result, AfterServiceSession: &session,
		ServiceSessionRequest: func() *meta.BeginServiceTakeoverInput { in := request.Takeover.Clone(); return &in }(),
	}
	if err := audit.Validate(); err != nil {
		t.Fatalf("fixture 的接管审计无效: %v", err)
	}
	metaState := meta.StateMeta{FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", BootstrapDigest: request.Bootstrap.MetaBootstrapDigest, GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 6}, AuditSequence: 1}
	actionProof := &metaraft.ReadProof{
		RequestID: request.Bootstrap.Nonce, ClusterUID: "cluster", MetaGroupUID: "meta", ReplicaID: 2,
		RunID: [16]byte{5}, ReadIndex: 6, ObservedTerm: 1, CommitIndex: 6, AppliedIndex: 6,
		Value: metastore.ReadValue{Found: true, Meta: metaState, Action: &meta.ActionReceipt{ActionID: request.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: result}},
	}
	claimProof := &metaraft.ReadProof{
		RequestID: [16]byte{7}, ClusterUID: "cluster", MetaGroupUID: "meta", ReplicaID: 2,
		RunID: [16]byte{5}, ReadIndex: 6, ObservedTerm: 1, CommitIndex: 6, AppliedIndex: 6,
		Value: metastore.ReadValue{Found: true, Meta: metaState, Audit: &audit},
	}
	return request, ServiceLifecycleResponse{Bootstrap: request.Bootstrap, Kind: request.Kind, ActionProof: actionProof, ClaimProof: claimProof}
}

func TestServiceLifecycleAppliedActionRequiresOriginalClaimAuditProof(t *testing.T) {
	request, response := serviceLifecycleAppliedProofFixture(t)
	if err := request.ValidateResponse(response); err != nil {
		t.Fatalf("原动作与claim审计证明应通过: %v", err)
	}
	badNode := response
	badAction := *response.ActionProof
	badValue := badAction.Value
	badAction.Value = badValue.Clone()
	badAction.Value.Action.FirstResult.NodeUID = "other"
	badNode.ActionProof = &badAction
	if err := request.ValidateResponse(badNode); err == nil {
		t.Fatal("Action回执的NodeUID与接管目标不一致却被接受")
	}
	badAudit := response
	badClaim := *response.ClaimProof
	badAuditValue := badClaim.Value.Clone()
	badAuditValue.Audit.AfterServiceSession.ClaimPosition = queue.Position{Index: 6}
	badClaim.Value = badAuditValue
	badAudit.ClaimProof = &badClaim
	if err := request.ValidateResponse(badAudit); err == nil {
		t.Fatal("审计claim位置替换后仍被接受")
	}
}

type serviceLifecycleTestHandler struct {
	*testNetworkHandler
	err error
}

func (h *serviceLifecycleTestHandler) HandleServiceLifecycle(_ context.Context, _ Peer, request ServiceLifecycleRequest) (ServiceLifecycleResponse, error) {
	if h.err != nil {
		return ServiceLifecycleResponse{}, h.err
	}
	_, response := bootstrapFixture()
	proof := *response.Proof
	proof.RequestID = request.Bootstrap.Nonce
	proof.ClusterUID = meta.ClusterUID(request.Bootstrap.ClusterUID)
	proof.MetaGroupUID = meta.MetaGroupUID(request.Bootstrap.MetaGroupUID)
	proof.ReplicaID = request.Bootstrap.ControllerReplicaID
	proof.Value.Meta.BootstrapDigest = request.Bootstrap.MetaBootstrapDigest
	proof.Value = metastore.ReadValue{Meta: proof.Value.Meta}
	return ServiceLifecycleResponse{Bootstrap: request.Bootstrap, Kind: request.Kind, ActionProof: &proof}, nil
}

func TestServiceLifecycleEndpointUsesFixedMTLSPeerAndReturnsProof(t *testing.T) {
	handler := &serviceLifecycleTestHandler{testNetworkHandler: &testNetworkHandler{}}
	request := serviceLifecycleOwnStartFixture()
	client := serviceLifecycleTestClient(t, request, handler)
	response, err := client.ServiceLifecycle(context.Background(), request)
	if err != nil {
		t.Fatalf("窄服务生命周期mTLS请求失败: %v", err)
	}
	if err := request.ValidateResponse(response); err != nil {
		t.Fatalf("服务端响应证明无效: %v", err)
	}
}

func TestServiceLifecyclePreservesOnlyDefiniteOwnGrantRejection(t *testing.T) {
	grant := serviceLifecycleGrantFixture(t)
	for _, test := range []struct {
		name     string
		request  ServiceLifecycleRequest
		err      error
		definite bool
	}{
		{"known_before_admission", grant, errors.Join(ErrOwnGrantNotAdmitted, context.DeadlineExceeded), true},
		{"unknown_after_dispatch", grant, errors.Join(metaraft.ErrUnknown, context.DeadlineExceeded), false},
		{"start_is_outside_grant_contract", serviceLifecycleOwnStartFixture(), ErrOwnGrantNotAdmitted, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := serviceLifecycleTestClient(t, test.request, &serviceLifecycleTestHandler{testNetworkHandler: &testNetworkHandler{}, err: test.err})
			_, err := client.ServiceLifecycle(context.Background(), test.request)
			if err == nil || errors.Is(err, ErrOwnGrantNotAdmitted) != test.definite {
				t.Fatalf("mTLS 自身授权结果分类不符: %v", err)
			}
		})
	}
}

func serviceLifecycleTestClient(t *testing.T, request ServiceLifecycleRequest, handler *serviceLifecycleTestHandler) *Client {
	t.Helper()
	pair := testPair(t, "127.0.0.1:1")
	pair.client.MetaBootstrapDigest = request.Bootstrap.MetaBootstrapDigest
	pair.server.MetaBootstrapDigest = request.Bootstrap.MetaBootstrapDigest
	server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", handler)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	pair.client.Peers[1].Endpoint = server.Addr().String()
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

var _ NodeServiceLifecycleHandler = (*serviceLifecycleTestHandler)(nil)

func serviceLifecycleTargetFixture(t *testing.T, kind string) (ServiceLifecycleRequest, ServiceLifecycleResponse) {
	t.Helper()
	own := serviceLifecycleGrantFixture(t)
	grant, err := meta.ServiceDataGrantFromRequest(own.Admin, *own.Grant, queue.Position{Index: 5})
	if err != nil {
		t.Fatal(err)
	}
	seed := [32]byte{21}
	private := ed25519.NewKeyFromSeed(seed[:])
	control := meta.ServiceTargetControl{Kind: kind, Coordinator: grant.Claim, Grant: grant, Target: grant.Targets[0], Owner: "b", OwnerReplicaID: 7, BootstrapDigest: own.Bootstrap.MetaBootstrapDigest, Nonce: own.Bootstrap.Nonce}
	message, err := meta.ServiceTargetControlSigningBytes(control)
	if err != nil {
		t.Fatal(err)
	}
	control.Signature = ed25519.Sign(private, message)
	r := ServiceLifecycleRequest{Kind: kind, Bootstrap: own.Bootstrap, Control: &control}
	fence := queue.ServiceFenceRecord{Token: queue.ServiceToken{ClusterUID: "cluster", MetaGroupUID: "meta", NodeUID: "a", Epoch: 1, BootID: grant.Claim.Instance.BootID, PublicKey: grant.Claim.PublicKey}, ClaimActionID: string(grant.Claim.ActionID), ClaimPosition: grant.Claim.Position, InstalledPosition: queue.Position{Index: 2}}
	record := queue.ServiceCapabilityRecord{Input: queue.ServiceCapabilityInput{Fence: queue.ServiceFenceInput{Token: fence.Token, ClaimActionID: fence.ClaimActionID, ClaimPosition: fence.ClaimPosition}, GrantActionID: string(grant.ActionID), GrantPosition: grant.Position, Target: control.Target}, InstalledPosition: queue.Position{Index: 3}}
	response := ServiceLifecycleResponse{Bootstrap: r.Bootstrap, Kind: kind}
	if kind == ServiceLifecycleProbeTarget {
		reporter := control.Coordinator
		reporter.Instance.NodeUID = "b"
		reporter.ActionID = "probe-reporter"
		probe := meta.ServiceTargetProbe{Reporter: reporter, ReplicaID: 7, RunID: [16]byte{1}, RuntimeEpoch: 2, Term: 3, Leader: true, ConfigurationDigest: [32]byte{1}}
		copy(probe.RequestDigest[:], message)
		message, err := meta.ServiceTargetProbeSigningBytes(probe)
		if err != nil {
			t.Fatal(err)
		}
		probe.Signature = ed25519.Sign(private, message)
		response.TargetProbe = &probe
	} else if kind == ServiceLifecycleInstallCapability {
		response.CapabilityInstalled = &ServiceCapabilityInstallResult{Code: queue.ServiceFenceApplied, Record: &record, AppliedPosition: queue.Position{Index: 3}}
	} else {
		reporter := control.Coordinator
		reporter.Instance.NodeUID, reporter.ActionID = "b", "b-claim"
		o := meta.ServiceTargetObservation{Subject: grant.Claim, GrantActionID: grant.ActionID, GrantPosition: grant.Position, GrantDigest: grant.Digest, Target: control.Target, Reporter: reporter, Nonce: control.Nonce, ReplicaID: 7, RunID: [16]byte{1}, RequestID: [16]byte{2}, Term: 1, LeaderSession: 1, RuntimeEpoch: 1, ReadIndex: 3, AppliedIndex: 3, CommitIndex: 3, ConfigurationDigest: [32]byte{1}, Fence: fence, Capability: record}
		copy(o.RequestDigest[:], message)
		message, err = meta.ServiceTargetObservationSigningBytes(o)
		if err != nil {
			t.Fatal(err)
		}
		o.Signature = ed25519.Sign(private, message)
		response.TargetObservation = &o
	}
	return r, response
}

func TestServiceLifecycleTargetControlRejectsSubstitution(t *testing.T) {
	for _, kind := range []string{ServiceLifecycleInstallCapability, ServiceLifecycleObserveTarget} {
		r, response := serviceLifecycleTargetFixture(t, kind)
		if r.Validate() != nil || r.ValidateResponse(response) != nil {
			t.Fatal("固定控制正例无效", kind, r.Validate(), r.ValidateResponse(response))
		}
	}
	for name, change := range map[string]func(*ServiceLifecycleRequest){
		"nonce":        func(r *ServiceLifecycleRequest) { r.Bootstrap.Nonce[0]++ },
		"boot":         func(r *ServiceLifecycleRequest) { r.Bootstrap.FromBootID[0]++ },
		"peer":         func(r *ServiceLifecycleRequest) { r.Bootstrap.FromNodeUID = "other" },
		"owner":        func(r *ServiceLifecycleRequest) { r.Bootstrap.ToNodeUID = "other" },
		"digest":       func(r *ServiceLifecycleRequest) { r.Bootstrap.MetaBootstrapDigest[0]++ },
		"signature":    func(r *ServiceLifecycleRequest) { r.Control.Signature[0]++ },
		"data replica": func(r *ServiceLifecycleRequest) { r.Control.OwnerReplicaID++ },
		"kind":         func(r *ServiceLifecycleRequest) { r.Kind = ServiceLifecycleInstallCapability },
		"admin":        func(r *ServiceLifecycleRequest) { r.Admin = serviceLifecycleGrantFixture(t).Admin },
		"own grant":    func(r *ServiceLifecycleRequest) { r.Grant = serviceLifecycleGrantFixture(t).Grant },
		"own start":    func(r *ServiceLifecycleRequest) { r.Takeover = serviceLifecycleOwnStartFixture().Takeover },
		"old kind":     func(r *ServiceLifecycleRequest) { r.Kind = ServiceLifecycleOwnStart },
		"missing":      func(r *ServiceLifecycleRequest) { r.Control = nil },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := serviceLifecycleTargetFixture(t, ServiceLifecycleObserveTarget)
			change(&r)
			if r.Validate() == nil {
				t.Fatal("替换或混合目标控制请求被接受")
			}
		})
	}
}

func TestServiceLifecycleTargetResponseRequiresExactSignedFacts(t *testing.T) {
	for name, change := range map[string]func(*ServiceLifecycleResponse){
		"nonce":         func(r *ServiceLifecycleResponse) { r.TargetObservation.Nonce[0]++ },
		"request":       func(r *ServiceLifecycleResponse) { r.TargetObservation.RequestDigest[0]++ },
		"reporter":      func(r *ServiceLifecycleResponse) { r.TargetObservation.Reporter.Instance.NodeUID = "other" },
		"replica":       func(r *ServiceLifecycleResponse) { r.TargetObservation.ReplicaID++ },
		"configuration": func(r *ServiceLifecycleResponse) { r.TargetObservation.ConfigurationDigest[0]++ },
		"grant":         func(r *ServiceLifecycleResponse) { r.TargetObservation.GrantPosition.Index++ },
		"head":          func(r *ServiceLifecycleResponse) { r.TargetObservation.Capability.InstalledPosition.Index++ },
		"mixed proof":   func(r *ServiceLifecycleResponse) { r.ActionProof = &metaraft.ReadProof{} },
		"mixed install": func(r *ServiceLifecycleResponse) { r.CapabilityInstalled = &ServiceCapabilityInstallResult{} },
		"missing":       func(r *ServiceLifecycleResponse) { r.TargetObservation = nil },
	} {
		t.Run(name, func(t *testing.T) {
			r, response := serviceLifecycleTargetFixture(t, ServiceLifecycleObserveTarget)
			change(&response)
			if r.ValidateResponse(response) == nil {
				t.Fatal("不匹配或混合的目标观察结果被接受")
			}
		})
	}
	for name, change := range map[string]func(*ServiceCapabilityInstallResult){
		"record":   func(r *ServiceCapabilityInstallResult) { r.Record = nil },
		"grant":    func(r *ServiceCapabilityInstallResult) { r.Record.Input.GrantPosition.Index++ },
		"code":     func(r *ServiceCapabilityInstallResult) { r.Code = "UNKNOWN_CODE" },
		"position": func(r *ServiceCapabilityInstallResult) { r.AppliedPosition.Index-- },
	} {
		t.Run("install/"+name, func(t *testing.T) {
			r, response := serviceLifecycleTargetFixture(t, ServiceLifecycleInstallCapability)
			change(response.CapabilityInstalled)
			if r.ValidateResponse(response) == nil {
				t.Fatal("不匹配安装结果被接受")
			}
		})
	}
}

func TestServiceTargetProbeResponseCannotBecomeQualification(t *testing.T) {
	request, response := serviceLifecycleTargetFixture(t, ServiceLifecycleProbeTarget)
	if err := request.ValidateResponse(response); err != nil {
		t.Fatal(err)
	}
	bad := response
	probe := response.TargetProbe.Clone()
	probe.Leader = false
	bad.TargetProbe = &probe
	if request.ValidateResponse(bad) == nil {
		t.Fatal("未签名的leader提示替换被接受")
	}
	bad = response
	bad.TargetObservation = &meta.ServiceTargetObservation{}
	if request.ValidateResponse(bad) == nil {
		t.Fatal("路由提示夹带资格结果")
	}
	observation, _ := serviceLifecycleTargetFixture(t, ServiceLifecycleObserveTarget)
	bad = response
	bad.Kind = observation.Kind
	bad.Bootstrap = observation.Bootstrap
	if observation.ValidateResponse(bad) == nil {
		t.Fatal("路由提示被当作资格观察")
	}
	own, _ := serviceLifecycleGrantProofFixture(t)
	bad = response
	bad.Kind = own.Kind
	bad.Bootstrap = own.Bootstrap
	if own.ValidateResponse(bad) == nil {
		t.Fatal("原动作响应夹带路由提示")
	}
}
