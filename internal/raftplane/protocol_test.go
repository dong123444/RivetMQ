package raftplane

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestSessionServiceActionAcceptsOwnHistoricalSignedCommand(t *testing.T) {
	base, _ := sessionFixture(ControlRegisterService)
	command := meta.Command{Kind: meta.CmdRegisterService, ClusterUID: meta.ClusterUID(base.Bootstrap.ClusterUID), MetaGroupUID: meta.MetaGroupUID(base.Bootstrap.MetaGroupUID), Admin: &meta.AdminContext{ActionID: "historical-register", Principal: "test", Reason: "查询历史服务动作"}, RegisterService: base.Control.Registration}
	if err := command.Validate(); err != nil {
		t.Fatalf("历史原命令夹具无效: %v", err)
	}
	if err := meta.VerifyServiceRegistrationProof(command.ClusterUID, *command.RegisterService); err != nil {
		t.Fatalf("历史原命令签名无效: %v", err)
	}
	// 当前会话boot变化，原命令必须保留旧boot；不依赖尚未新增的Go字段以得到行为RED。
	base.Bootstrap.FromBootID = [16]byte{9}
	encoded, err := json.Marshal(map[string]any{"Bootstrap": base.Bootstrap, "Control": map[string]any{"Kind": "SERVICE_ACTION", "Nonce": base.Bootstrap.Nonce, "ServiceAction": command}})
	if err != nil {
		t.Fatal(err)
	}
	var request SessionRequest
	if err := json.Unmarshal(encoded, &request); err != nil {
		t.Fatal(err)
	}
	if err := request.Validate(); err != nil {
		t.Fatalf("应允许本节点真实签名的历史boot服务动作查询: %v", err)
	}
}

func TestSessionAuthorityReadNeedsPossessionProof(t *testing.T) {
	request, _ := sessionFixture(ControlAuthority)
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	delete(fields, "ReadProofSignature")
	encoded, err = json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var unsigned SessionRequest
	if err := json.Unmarshal(encoded, &unsigned); err != nil {
		t.Fatal(err)
	}
	if err := unsigned.Validate(); err == nil {
		t.Fatal("当前Claim和Boot本身不能证明请求者持有该代服务私钥")
	}
}

func serviceActionFixture(kind ControlKind) (SessionRequest, SessionResponse) {
	base, _ := sessionFixture(kind)
	command := &meta.Command{ClusterUID: meta.ClusterUID(base.Bootstrap.ClusterUID), MetaGroupUID: meta.MetaGroupUID(base.Bootstrap.MetaGroupUID), Admin: &meta.AdminContext{ActionID: "historical-service", Principal: "test", Reason: "查询原服务动作"}}
	switch kind {
	case ControlRegisterService:
		command.Kind, command.RegisterService = meta.CmdRegisterService, base.Control.Registration
	case ControlRecordServiceInstall:
		command.Kind, command.RecordServiceInstall = meta.CmdRecordServiceInstall, base.Control.Install
	case ControlRecordServiceStop:
		command.Kind, command.RecordServiceStop = meta.CmdRecordServiceStop, base.Control.Stop
	case ControlRecordPolicyObservation:
		command.Kind, command.RecordPolicyObservation = meta.CmdRecordPolicyObservation, base.Control.Observation
	}
	base.Bootstrap.FromBootID = [16]byte{9}
	base.Control = ControlRequest{Kind: ControlServiceAction, Nonce: base.Bootstrap.Nonce, ServiceAction: command}
	_, bootstrap := bootstrapFixture()
	proof := bootstrap.Proof
	proof.RequestID = base.Bootstrap.Nonce
	proof.Value = metastore.ReadValue{Found: true, Meta: proof.Value.Meta}
	proof.Value.Meta.AuditSequence = 1
	fingerprint, _ := meta.AdminFingerprint(*command)
	proof.Value.Action = &meta.ActionReceipt{ActionID: command.Admin.ActionID, Fingerprint: fingerprint, AuditSequence: 1, FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: command.Admin.ActionID, AuditSequence: 1, AppliedPosition: queue.Position{Index: 5}}}
	if kind == ControlRecordPolicyObservation {
		proof.Value.Action.FirstResult.QueueUID = command.RecordPolicyObservation.Observation.QueueUID
		proof.Value.Action.FirstResult.Revision = command.RecordPolicyObservation.Observation.DefinitionRevision
	}
	return base, SessionResponse{Bootstrap: base.Bootstrap, Control: ControlResponse{Nonce: base.Control.Nonce, BootID: [16]byte{8}, Proof: proof}}
}

func TestServiceActionValidatesAllOwnHistoricalSignedKinds(t *testing.T) {
	for _, kind := range []ControlKind{ControlRegisterService, ControlRecordServiceInstall, ControlRecordServiceStop, ControlRecordPolicyObservation} {
		t.Run(string(kind), func(t *testing.T) {
			request, response := serviceActionFixture(kind)
			instance, err := ValidateServiceAction(*request.Control.ServiceAction, "cluster", "meta", "a")
			if err != nil || instance.NodeUID != "a" || instance.BootID != ([16]byte{1}) {
				t.Fatalf("历史实例未保留: instance=%+v err=%v", instance, err)
			}
			if err := request.Validate(); err != nil {
				t.Fatal(err)
			}
			if err := validateSessionResponse(request, response); err != nil {
				t.Fatal(err)
			}
			if _, err := ValidateServiceAction(*request.Control.ServiceAction, "other", "meta", "a"); err == nil {
				t.Fatal("跨cluster历史查询被接受")
			}
			if _, err := ValidateServiceAction(*request.Control.ServiceAction, "cluster", "other", "a"); err == nil {
				t.Fatal("跨group历史查询被接受")
			}
			if _, err := ValidateServiceAction(*request.Control.ServiceAction, "cluster", "meta", "other"); err == nil {
				t.Fatal("查询其他节点命令被接受")
			}
			switch kind {
			case ControlRegisterService:
				request.Control.ServiceAction.RegisterService.ProofSignature[0]++
			case ControlRecordServiceInstall:
				request.Control.ServiceAction.RecordServiceInstall.Receipt.Signature[0]++
			case ControlRecordServiceStop:
				request.Control.ServiceAction.RecordServiceStop.Receipt.Signature[0]++
			case ControlRecordPolicyObservation:
				request.Control.ServiceAction.RecordPolicyObservation.Observation.Signature[0]++
			}
			if request.Validate() == nil {
				t.Fatal("坏历史签名被接受")
			}
		})
	}
	for _, kind := range []ControlKind{ControlRecordServiceInstall, ControlRecordServiceStop} {
		request, _ := serviceActionFixture(kind)
		private := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
		if kind == ControlRecordServiceInstall {
			r := &request.Control.ServiceAction.RecordServiceInstall.Receipt
			r.ClusterUID = "other"
			r.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(*r))
		} else {
			r := &request.Control.ServiceAction.RecordServiceStop.Receipt
			r.ClusterUID = "other"
			r.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(*r))
		}
		if request.Validate() == nil {
			t.Fatal("真实签名但内层cluster错误的历史回执被接受")
		}
	}
}

func TestServiceActionRejectsMixedPayloadAndOrdinaryControl(t *testing.T) {
	for name, mutate := range map[string]func(*SessionRequest){
		"missing":       func(v *SessionRequest) { v.Control.ServiceAction = nil },
		"nonce":         func(v *SessionRequest) { v.Control.Nonce[0]++ },
		"query":         func(v *SessionRequest) { v.Control.Query = &metastore.Query{Kind: metastore.QueryMeta} },
		"authority":     func(v *SessionRequest) { v.Control.Authority = &AuthorityRequest{} },
		"registration":  func(v *SessionRequest) { v.Control.Registration = &meta.RegisterServiceInput{} },
		"install":       func(v *SessionRequest) { v.Control.Install = &meta.RecordServiceInstallInput{} },
		"stop":          func(v *SessionRequest) { v.Control.Stop = &meta.RecordServiceStopInput{} },
		"observation":   func(v *SessionRequest) { v.Control.Observation = &meta.RecordPolicyObservationInput{} },
		"queue":         func(v *SessionRequest) { v.Control.QueueUID = "queue" },
		"partition":     func(v *SessionRequest) { v.Control.PartitionUID = "partition" },
		"attempt":       func(v *SessionRequest) { v.Control.AttemptID = meta.AttemptID{1} },
		"mixed command": func(v *SessionRequest) { v.Control.ServiceAction.RecordServiceStop = &meta.RecordServiceStopInput{} },
		"other command": func(v *SessionRequest) { v.Control.ServiceAction.Kind = meta.CmdUpsertRole },
	} {
		t.Run(name, func(t *testing.T) {
			request, _ := serviceActionFixture(ControlRegisterService)
			mutate(&request)
			if request.Validate() == nil {
				t.Fatal("混合或非服务历史查询被接受")
			}
		})
	}
	for _, kind := range []ControlKind{ControlRegisterService, ControlAuthority, ControlRecordServiceInstall, ControlRecordServiceStop} {
		request, _ := sessionFixture(kind)
		history, _ := serviceActionFixture(ControlRegisterService)
		request.Control.ServiceAction = history.Control.ServiceAction
		if request.Validate() == nil {
			t.Fatalf("%s混入历史命令被接受", kind)
		}
	}
	request, _ := serviceActionFixture(ControlRegisterService)
	header := Header{Scope: GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}, FromNode: "a", BootID: request.Bootstrap.FromBootID, Nonce: request.Control.Nonce}
	if validateControlRequest(request.Control, header) == nil {
		t.Fatal("普通Control接受了历史服务查询")
	}
	_, bootstrap := bootstrapFixture()
	other := meta.Command{Kind: meta.CmdRegisterNode, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: request.Control.ServiceAction.Admin, RegisterNode: &meta.RegisterNodeInput{Node: bootstrap.Proof.Value.BootstrapNode.Node}}
	if err := other.Validate(); err != nil {
		t.Fatalf("非服务命令正当夹具无效: %v", err)
	}
	if _, err := ValidateServiceAction(other, "cluster", "meta", "a"); err == nil {
		t.Fatal("有效但非服务的Meta命令被接受")
	}
}

func TestServiceActionResponseBindsOriginalReceiptAndLinearProof(t *testing.T) {
	for name, mutate := range map[string]func(*SessionResponse){
		"echo":              func(v *SessionResponse) { v.Bootstrap.FromBootID[0]++ },
		"nonce":             func(v *SessionResponse) { v.Control.Nonce[0]++ },
		"boot":              func(v *SessionResponse) { v.Control.BootID = [16]byte{} },
		"proof nonce":       func(v *SessionResponse) { v.Control.Proof.RequestID[0]++ },
		"scope":             func(v *SessionResponse) { v.Control.Proof.ClusterUID = "other" },
		"replica":           func(v *SessionResponse) { v.Control.Proof.ReplicaID++ },
		"run":               func(v *SessionResponse) { v.Control.Proof.RunID = [16]byte{} },
		"term":              func(v *SessionResponse) { v.Control.Proof.ObservedTerm = 0 },
		"read":              func(v *SessionResponse) { v.Control.Proof.ReadIndex = 0 },
		"commit":            func(v *SessionResponse) { v.Control.Proof.CommitIndex-- },
		"applied":           func(v *SessionResponse) { v.Control.Proof.AppliedIndex-- },
		"meta digest":       func(v *SessionResponse) { v.Control.Proof.Value.Meta.BootstrapDigest[0]++ },
		"meta scope":        func(v *SessionResponse) { v.Control.Proof.Value.Meta.MetaGroupUID = "other" },
		"payload":           func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot = &metastore.AuthSnapshot{} },
		"missing action":    func(v *SessionResponse) { v.Control.Proof.Value.Action = nil },
		"action":            func(v *SessionResponse) { v.Control.Proof.Value.Action.ActionID = "other" },
		"fingerprint":       func(v *SessionResponse) { v.Control.Proof.Value.Action.Fingerprint[0]++ },
		"audit":             func(v *SessionResponse) { v.Control.Proof.Value.Action.AuditSequence = 0 },
		"future audit":      func(v *SessionResponse) { v.Control.Proof.Value.Action.AuditSequence = 99 },
		"first action":      func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.ActionID = "other" },
		"first audit":       func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.AuditSequence++ },
		"first position":    func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.AppliedPosition.Index = 0 },
		"first ordinal":     func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.AppliedPosition.Ordinal = 1 },
		"future position":   func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.AppliedPosition.Index = 99 },
		"already first":     func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.Code = meta.CodeAlreadyApplied },
		"unknown code":      func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.Code = "UNKNOWN" },
		"business queue":    func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.QueueUID = "queue" },
		"business node":     func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.NodeUID = "a" },
		"business revision": func(v *SessionResponse) { v.Control.Proof.Value.Action.FirstResult.Revision = 1 },
		"mixed result":      func(v *SessionResponse) { v.Control.Result = &meta.Result{} },
	} {
		t.Run(name, func(t *testing.T) {
			request, response := serviceActionFixture(ControlRegisterService)
			mutate(&response)
			if validateSessionResponse(request, response) == nil {
				t.Fatal("被篡改历史服务动作响应被接受")
			}
		})
	}
	for _, code := range []meta.ResultCode{meta.CodeApplied, meta.CodeConflict, meta.CodeStaleFence, meta.CodeNotFound, meta.CodeInvalidState} {
		request, response := serviceActionFixture(ControlRegisterService)
		response.Control.Proof.Value.Action.FirstResult.Code = code
		if err := validateSessionResponse(request, response); err != nil {
			t.Fatalf("合法首次结果%s被拒: %v", code, err)
		}
	}
	request, response := serviceActionFixture(ControlRegisterService)
	response.Control.Proof.Value.Found = false
	response.Control.Proof.Value.Action = nil
	if err := validateSessionResponse(request, response); err != nil {
		t.Fatalf("合法查无证明被拒: %v", err)
	}
	response.Control.Proof.Value.Action = &meta.ActionReceipt{}
	if validateSessionResponse(request, response) == nil {
		t.Fatal("查无响应混入回执被接受")
	}
}

func sessionFixture(kind ControlKind) (SessionRequest, SessionResponse) {
	b, bootstrap := bootstrapFixture()
	private := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	instance := meta.ServiceInstanceID{NodeUID: meta.NodeUID(b.FromNodeUID), ServiceEpoch: 1, BootID: b.FromBootID}
	claim := meta.ServiceClaim{ClusterUID: meta.ClusterUID(b.ClusterUID), MetaGroupUID: meta.MetaGroupUID(b.MetaGroupUID), Instance: instance, PublicKey: public, ActionID: "session-claim", Position: queue.Position{Index: 1}}
	c := ControlRequest{Kind: kind, Nonce: b.Nonce}
	switch kind {
	case ControlRegisterService:
		in := &meta.RegisterServiceInput{Claim: claim, Instance: instance, PublicKey: public, ProofNonce: b.Nonce}
		in.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes(meta.ClusterUID(b.ClusterUID), *in))
		c.Registration = in
	case ControlAuthority:
		c.Authority = &AuthorityRequest{Claim: claim, Use: meta.AuthorityManagement, Instance: instance, PublicKey: public}
	case ControlRecordServiceInstall:
		r := meta.ServiceInstallReceipt{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: meta.ClusterUID(b.ClusterUID), Instance: instance, PublicKey: public, SecurityEpoch: 1, SecurityDigest: [32]byte{9}, ReadIndex: 1, AppliedIndex: 1, CommitIndex: 1, Nonce: b.Nonce}
		r.Signature = ed25519.Sign(private, meta.ServiceInstallSigningBytes(r))
		c.Install = &meta.RecordServiceInstallInput{Receipt: r}
	case ControlRecordServiceStop:
		r := meta.ServiceStopReceipt{Claim: claim, ClusterUID: meta.ClusterUID(b.ClusterUID), Instance: instance, PublicKey: public, ReadIndex: 1, Nonce: b.Nonce}
		r.Signature = ed25519.Sign(private, meta.ServiceStopSigningBytes(r))
		c.Stop = &meta.RecordServiceStopInput{Receipt: r}
	case ControlRecordPolicyObservation:
		o := meta.PolicyObservation{Claim: claim, Use: meta.AuthorityData, ClusterUID: claim.ClusterUID, QueueUID: "policy-q", PartitionUID: "policy-p", OwnerGroupUID: "policy-g", NodeUID: instance.NodeUID, BootID: instance.BootID, PublicKey: public, ReplicaID: 11, RunID: [16]byte{2}, Term: 1, LeaderSession: 1, MetaReadIndex: 1, DefinitionRevision: 2, PolicyDigest: [32]byte{3}}
		o.Signature = ed25519.Sign(private, meta.PolicyObservationSigningBytes(o))
		b.Nonce = policyObservationControlNonce(o)
		c.Nonce = b.Nonce
		c.Observation = &meta.RecordPolicyObservationInput{ActionID: "policy-action", Observation: o}
	}
	request := SessionRequest{Bootstrap: b, Control: c}
	if IsSessionRead(kind) {
		signSessionReadFixture(&request)
	}
	response := SessionResponse{Bootstrap: b, Control: ControlResponse{Nonce: b.Nonce, BootID: [16]byte{8}}}
	if kind == ControlAuthority {
		p := bootstrap.Proof
		p.Value = metastore.ReadValue{Found: true, Meta: p.Value.Meta, AuthSnapshot: &metastore.AuthSnapshot{Claim: claim, Use: meta.AuthorityManagement, ClusterUID: meta.ClusterUID(b.ClusterUID), Instance: meta.ServiceInstanceRecord{ClusterUID: meta.ClusterUID(b.ClusterUID), ID: instance, PublicKey: public, RegisteredPosition: queue.Position{Index: 2}}}}
		p.Value.AuthSnapshot.ServiceSession = &meta.ServiceSessionRecord{ClusterUID: claim.ClusterUID, NodeUID: instance.NodeUID, Epoch: 1, Instance: instance, PublicKey: public, Phase: meta.ServiceSessionClaimed, ClaimActionID: claim.ActionID, ClaimPosition: claim.Position}
		response.Control.Proof = p
	} else {
		response.Control.Result = &meta.Result{Code: meta.CodeApplied, ActionID: "service-action", AuditSequence: 1, AppliedPosition: queue.Position{Index: 6}}
	}
	return request, response
}

func signSessionReadFixture(request *SessionRequest) {
	digest, err := SessionReadDigest(*request)
	if err != nil {
		panic(err)
	}
	private := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	request.ReadProofSignature = ed25519.Sign(private, meta.ServiceSessionReadSigningBytes(digest))
}

func TestSessionAuthorityRequiresCurrentServiceSession(t *testing.T) {
	for name, mutate := range map[string]func(*SessionResponse){
		"missing":       func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession = nil },
		"scope":         func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.ClusterUID = "other" },
		"node":          func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.NodeUID = "other" },
		"boot":          func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.Instance.BootID[0]++ },
		"key":           func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.PublicKey[0]++ },
		"epoch":         func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.Epoch = 0 },
		"phase":         func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.Phase = "READY" },
		"claim action":  func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.ClaimActionID = "" },
		"claim ordinal": func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.ClaimPosition.Ordinal = 1 },
		"claim beyond read": func(v *SessionResponse) {
			v.Control.Proof.ReadIndex = 5
			v.Control.Proof.Value.AuthSnapshot.ServiceSession.ClaimPosition.Index = 6
		},
		"claim beyond applied": func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.ServiceSession.ClaimPosition.Index = 7 },
	} {
		t.Run(name, func(t *testing.T) {
			request, response := sessionFixture(ControlAuthority)
			if err := validateSessionResponse(request, response); err != nil {
				t.Fatalf("未篡改的当前会话正例无效: %v", err)
			}
			mutate(&response)
			if validateSessionResponse(request, response) == nil {
				t.Fatal("受限数据节点authority缺少有效当前会话仍被接受")
			}
		})
	}
}

func TestSessionAllowsOnlyOwnSignedServiceOperations(t *testing.T) {
	for _, kind := range []ControlKind{ControlRegisterService, ControlAuthority, ControlRecordServiceInstall, ControlRecordServiceStop} {
		t.Run(string(kind), func(t *testing.T) {
			request, response := sessionFixture(kind)
			if err := request.Validate(); err != nil {
				t.Fatal(err)
			}
			if err := validateSessionResponse(request, response); err != nil {
				t.Fatal(err)
			}
			request.Bootstrap.FromBootID[0]++
			if request.Validate() == nil {
				t.Fatal("签名载荷借用其他boot")
			}
		})
	}
	for name, mutate := range map[string]func(*SessionRequest){
		"duplicate queues": func(v *SessionRequest) { v.Control.Authority.QueueUIDs = []queue.QueueUID{"queue", "queue"} },
		"mixed":            func(v *SessionRequest) { v.Control.Query = &metastore.Query{Kind: metastore.QueryMeta} },
		"nonce":            func(v *SessionRequest) { v.Control.Nonce[0]++ },
		"instance":         func(v *SessionRequest) { v.Control.Authority.Instance.NodeUID = "other" },
		"unknown kind":     func(v *SessionRequest) { v.Control.Kind = ControlMetaQuery },
	} {
		t.Run(name, func(t *testing.T) {
			request, _ := sessionFixture(ControlAuthority)
			mutate(&request)
			if request.Validate() == nil {
				t.Fatal("越界会话请求被接受")
			}
		})
	}
	request, _ := sessionFixture(ControlRegisterService)
	request.Control.Registration.ProofSignature[0]++
	if request.Validate() == nil {
		t.Fatal("伪造登记签名被接受")
	}
}

func TestSessionAuthorityResponseRejectsProofAndPayloadTampering(t *testing.T) {
	for name, mutate := range map[string]func(*SessionResponse){
		"echo":           func(v *SessionResponse) { v.Bootstrap.Nonce[0]++ },
		"response nonce": func(v *SessionResponse) { v.Control.Nonce[0]++ },
		"response boot":  func(v *SessionResponse) { v.Control.BootID = [16]byte{} },
		"proof nonce":    func(v *SessionResponse) { v.Control.Proof.RequestID[0]++ },
		"replica":        func(v *SessionResponse) { v.Control.Proof.ReplicaID++ },
		"scope":          func(v *SessionResponse) { v.Control.Proof.MetaGroupUID = "other" },
		"run":            func(v *SessionResponse) { v.Control.Proof.RunID = [16]byte{} },
		"term":           func(v *SessionResponse) { v.Control.Proof.ObservedTerm = 0 },
		"read":           func(v *SessionResponse) { v.Control.Proof.ReadIndex = 0 },
		"commit":         func(v *SessionResponse) { v.Control.Proof.CommitIndex-- },
		"applied":        func(v *SessionResponse) { v.Control.Proof.Value.Meta.AppliedPosition.Index-- },
		"digest":         func(v *SessionResponse) { v.Control.Proof.Value.Meta.BootstrapDigest[0]++ },
		"whitelist":      func(v *SessionResponse) { v.Control.Proof.Value.Node = &meta.NodeRecord{} },
		"resources": func(v *SessionResponse) {
			v.Control.Proof.Value.AuthSnapshot.Resources = []metastore.AuthResource{{QueueUID: "queue"}}
		},
		"self key":  func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.Instance.PublicKey[0]++ },
		"self boot": func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.Instance.ID.BootID[0]++ },
		"stopped": func(v *SessionResponse) {
			v.Control.Proof.Value.AuthSnapshot.Instance.Stop = &meta.ServiceStopReceipt{}
		},
		"future registration": func(v *SessionResponse) { v.Control.Proof.Value.AuthSnapshot.Instance.RegisteredPosition.Index = 99 },
	} {
		t.Run(name, func(t *testing.T) {
			request, response := sessionFixture(ControlAuthority)
			mutate(&response)
			if validateSessionResponse(request, response) == nil {
				t.Fatal("被篡改authority被接受")
			}
		})
	}
	for name, mutate := range map[string]func(*SessionResponse){
		"action":   func(v *SessionResponse) { v.Control.Result.ActionID = "" },
		"audit":    func(v *SessionResponse) { v.Control.Result.AuditSequence = 0 },
		"position": func(v *SessionResponse) { v.Control.Result.AppliedPosition.Index = 0 },
		"code":     func(v *SessionResponse) { v.Control.Result.Code = "UNKNOWN" },
		"mixed":    func(v *SessionResponse) { v.Control.Proof = &metaraft.ReadProof{} },
	} {
		t.Run(name, func(t *testing.T) {
			request, response := sessionFixture(ControlRegisterService)
			mutate(&response)
			if validateSessionResponse(request, response) == nil {
				t.Fatal("无效会话写结果被接受")
			}
		})
	}
}

func bootstrapFixture() (BootstrapRequest, BootstrapResponse) {
	r := BootstrapRequest{ClusterUID: "cluster", MetaGroupUID: "meta", FromNodeUID: "a", ToNodeUID: "b", ControllerReplicaID: 2, FromBootID: [16]byte{1}, Nonce: [16]byte{2}, MetaBootstrapDigest: [32]byte{3}}
	n := meta.NodeRecord{UID: "a", Revision: 1, State: meta.NodeJoining, Endpoints: meta.EndpointSet{Client: "127.0.0.1:9001", Admin: "127.0.0.1:9002", Raft: "127.0.0.1:9003"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{4}}}
	b := &metastore.NodeBootstrapView{Node: n, Attributes: meta.NodeDirectoryAttributes{Source: meta.NodeAttributesControlCatalog, Attributes: meta.NodeAttributes{NodeUID: "a", NodeRevision: 1, Roles: meta.NodeRoleData}}, Operation: meta.OperationView{ClusterUID: "cluster", MetaGroupUID: "meta", OperationID: "enroll-a", Kind: meta.CmdEnrollDataNode, Source: meta.OperationSourceControlOperation, FirstResult: meta.Result{Code: meta.CodeApplied, ActionID: "enroll-a", AuditSequence: 1, AppliedPosition: queue.Position{Index: 5}, NodeUID: "a", Revision: 1}, Execution: &meta.OperationExecutionView{Revision: 1, Phase: meta.EnrollmentPhaseEnrolled}}}
	v := metastore.ReadValue{Found: true, Meta: meta.StateMeta{FormatVersion: 1, ClusterUID: "cluster", MetaGroupUID: "meta", BootstrapDigest: r.MetaBootstrapDigest, GenesisPosition: queue.Position{Index: 1}, AppliedPosition: queue.Position{Index: 6}}, BootstrapNode: b}
	p := &metaraft.ReadProof{RequestID: r.Nonce, ClusterUID: "cluster", MetaGroupUID: "meta", ReplicaID: 2, RunID: [16]byte{5}, ObservedTerm: 1, ReadIndex: 6, CommitIndex: 6, AppliedIndex: 6, Value: v}
	return r, BootstrapResponse{ClusterUID: "cluster", MetaGroupUID: "meta", FromNodeUID: "b", ToNodeUID: "a", ControllerBootID: [16]byte{6}, CallerBootID: r.FromBootID, Nonce: r.Nonce, Proof: p}
}

func initFixture() (InitRequest, InitResponse) {
	r := InitRequest{ClusterUID: "cluster", MetaGroupUID: "meta", FromNodeUID: "a", ToNodeUID: "b", ControllerReplicaID: 1, FromBootID: [16]byte{1}, Nonce: [16]byte{2}, MetaBootstrapDigest: [32]byte{3}, ExpectedRevision: 2, ExpectedBootID: [16]byte{4}}
	receipt := meta.InitReceipt{NodeUID: "b", Revision: 2, BootID: r.ExpectedBootID, Nonce: r.Nonce, Capacity: 1024, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:9000"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{5}}}
	return r, InitResponse{Request: r, Receipt: receipt, ServicePublicKey: [32]byte{7}}
}

func TestNodeInitServicePublicKeyResponseIsolation(t *testing.T) {
	request, response := initFixture()
	if err := validateInitResponse(request, response); err != nil {
		t.Fatal(err)
	}
	response.ServicePublicKey = [32]byte{}
	if validateInitResponse(request, response) != nil {
		t.Fatal("通用INIT不应因公钥为零而破坏原激活流程")
	}
	control := ControlRequest{Kind: ControlInitProbe, Nonce: response.Receipt.Nonce}
	init := response.Receipt
	if err := validateControlResponse(control, ControlResponse{Nonce: control.Nonce, BootID: init.BootID, Init: &init}); err != nil {
		t.Fatalf("普通控制INIT不依赖服务公钥，接管须在调用侧独立强制: %v", err)
	}
	for _, kind := range []ControlKind{ControlMetaQuery, ControlAuthority, ControlRegisterService, ControlReplicaReady, ControlEnsureReplica} {
		req := ControlRequest{Kind: kind, Nonce: [16]byte{1}}
		resp := ControlResponse{Nonce: req.Nonce, BootID: [16]byte{2}, ServicePublicKey: [32]byte{3}}
		if validateControlResponse(req, resp) == nil {
			t.Fatalf("%s响应混入服务公钥仍被接受", kind)
		}
	}
	failed := ControlRequest{Kind: ControlInitProbe, Nonce: [16]byte{1}}
	if validateControlResponse(failed, ControlResponse{Nonce: failed.Nonce, BootID: [16]byte{2}, Error: "failed", ServicePublicKey: [32]byte{3}}) == nil {
		t.Fatal("错误响应混入服务公钥仍被接受")
	}
}

func TestNodeInitProtocolBindsCompleteChallengeAndReceipt(t *testing.T) {
	request, response := initFixture()
	if err := validateInitResponse(request, response); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*InitResponse){
		"echo scope":       func(v *InitResponse) { v.Request.MetaGroupUID = "other" },
		"echo controller":  func(v *InitResponse) { v.Request.ControllerReplicaID++ },
		"echo nonce":       func(v *InitResponse) { v.Request.Nonce[0]++ },
		"echo boot":        func(v *InitResponse) { v.Request.FromBootID[0]++ },
		"echo digest":      func(v *InitResponse) { v.Request.MetaBootstrapDigest[0]++ },
		"receipt node":     func(v *InitResponse) { v.Receipt.NodeUID = "other" },
		"receipt nonce":    func(v *InitResponse) { v.Receipt.Nonce[0]++ },
		"receipt boot":     func(v *InitResponse) { v.Receipt.BootID[0]++ },
		"receipt revision": func(v *InitResponse) { v.Receipt.Revision++ },
		"receipt capacity": func(v *InitResponse) { v.Receipt.Capacity = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			req, v := initFixture()
			mutate(&v)
			if validateInitResponse(req, v) == nil {
				t.Fatal("错误初始化响应被接受")
			}
		})
	}
	for name, mutate := range map[string]func(*InitRequest){
		"zero nonce":         func(v *InitRequest) { v.Nonce = [16]byte{} },
		"zero boot":          func(v *InitRequest) { v.FromBootID = [16]byte{} },
		"zero expected boot": func(v *InitRequest) { v.ExpectedBootID = [16]byte{} },
		"zero revision":      func(v *InitRequest) { v.ExpectedRevision = 0 },
		"zero controller":    func(v *InitRequest) { v.ControllerReplicaID = 0 },
		"zero digest":        func(v *InitRequest) { v.MetaBootstrapDigest = [32]byte{} },
		"bad text":           func(v *InitRequest) { v.ToNodeUID = "bad\n" },
	} {
		t.Run(name, func(t *testing.T) {
			req, _ := initFixture()
			mutate(&req)
			if validateInitRequest(req) == nil {
				t.Fatal("错误初始化请求被接受")
			}
		})
	}
	for _, value := range []any{request, response} {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		for name, data := range map[string][]byte{
			"unknown":   append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":1}`)...),
			"trailing":  append(append([]byte(nil), raw...), []byte(`{}`)...),
			"oversized": bytes.Repeat([]byte("x"), nodeInitMaxBytes+1),
		} {
			t.Run(name, func(t *testing.T) {
				var dst any
				if _, ok := value.(InitRequest); ok {
					dst = &InitRequest{}
				} else {
					dst = &InitResponse{}
				}
				if decodeBootstrapJSON(data, nodeInitMaxBytes, dst) == nil {
					t.Fatal("错误初始化JSON被接受")
				}
			})
		}
	}
}

func TestBootstrapProtocolStrictRequestAndProofBindings(t *testing.T) {
	r, response := bootstrapFixture()
	if err := validateBootstrapResponse(r, response); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*BootstrapResponse){
		"nonce":            func(v *BootstrapResponse) { v.Nonce[0]++ },
		"caller boot":      func(v *BootstrapResponse) { v.CallerBootID[0]++ },
		"controller boot":  func(v *BootstrapResponse) { v.ControllerBootID = [16]byte{} },
		"target":           func(v *BootstrapResponse) { v.ToNodeUID = "other" },
		"scope":            func(v *BootstrapResponse) { v.MetaGroupUID = "other" },
		"proof request":    func(v *BootstrapResponse) { v.Proof.RequestID[0]++ },
		"proof scope":      func(v *BootstrapResponse) { v.Proof.ClusterUID = "other" },
		"replica":          func(v *BootstrapResponse) { v.Proof.ReplicaID++ },
		"run":              func(v *BootstrapResponse) { v.Proof.RunID = [16]byte{} },
		"term":             func(v *BootstrapResponse) { v.Proof.ObservedTerm = 0 },
		"read index":       func(v *BootstrapResponse) { v.Proof.ReadIndex = 0 },
		"commit":           func(v *BootstrapResponse) { v.Proof.CommitIndex-- },
		"applied":          func(v *BootstrapResponse) { v.Proof.AppliedIndex-- },
		"logical position": func(v *BootstrapResponse) { v.Proof.Value.Meta.AppliedPosition.Index-- },
		"digest":           func(v *BootstrapResponse) { v.Proof.Value.Meta.BootstrapDigest[0]++ },
		"missing":          func(v *BootstrapResponse) { v.Proof.Value.Found = false },
		"other node":       func(v *BootstrapResponse) { v.Proof.Value.BootstrapNode.Node.UID = "other" },
		"role": func(v *BootstrapResponse) {
			v.Proof.Value.BootstrapNode.Attributes.Attributes.Roles |= meta.NodeRoleController
		},
		"auth snapshot":   func(v *BootstrapResponse) { v.Proof.Value.AuthSnapshot = &metastore.AuthSnapshot{} },
		"directory":       func(v *BootstrapResponse) { v.Proof.Value.Nodes = []meta.NodeRecord{} },
		"operation":       func(v *BootstrapResponse) { v.Proof.Value.Operation = &meta.OperationView{} },
		"operation scope": func(v *BootstrapResponse) { v.Proof.Value.BootstrapNode.Operation.MetaGroupUID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			req, v := bootstrapFixture()
			mutate(&v)
			if validateBootstrapResponse(req, v) == nil {
				t.Fatal("无效引导 proof 被接受")
			}
		})
	}
	for name, mutate := range map[string]func(*BootstrapRequest){
		"boot":         func(v *BootstrapRequest) { v.FromBootID = [16]byte{} },
		"nonce":        func(v *BootstrapRequest) { v.Nonce = [16]byte{} },
		"digest":       func(v *BootstrapRequest) { v.MetaBootstrapDigest = [32]byte{} },
		"replica":      func(v *BootstrapRequest) { v.ControllerReplicaID = 0 },
		"control text": func(v *BootstrapRequest) { v.FromNodeUID = "a\n" },
		"spaces":       func(v *BootstrapRequest) { v.MetaGroupUID = " meta" },
	} {
		t.Run(name, func(t *testing.T) {
			req, _ := bootstrapFixture()
			mutate(&req)
			if validateBootstrapRequest(req) == nil {
				t.Fatal("无效请求被接受")
			}
		})
	}
}

func TestBootstrapJSONRejectsUnknownTrailingAndOversizedValues(t *testing.T) {
	r, _ := bootstrapFixture()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var decoded BootstrapRequest
	if err := decodeBootstrapJSON(raw, bootstrapRequestMaxBytes, &decoded); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"unknown":   []byte(strings.Replace(string(raw), `"ClusterUID":`, `"Unknown":1,"ClusterUID":`, 1)),
		"duplicate": []byte(strings.Replace(string(raw), `"ClusterUID":`, `"ClusterUID":"bad","ClusterUID":`, 1)),
		"trailing":  append(append([]byte(nil), raw...), []byte(`{}`)...),
		"oversized": []byte(strings.Repeat("x", bootstrapRequestMaxBytes+1)),
	} {
		t.Run(name, func(t *testing.T) {
			if decodeBootstrapJSON(data, bootstrapRequestMaxBytes, &decoded) == nil {
				t.Fatal("不规范JSON被接受")
			}
		})
	}
}

func testHeader() Header {
	return Header{Scope: GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}, FromNode: "n1", ToNode: "n2", From: 1, To: 2, BootID: [16]byte{1}, RunID: [16]byte{2}, Nonce: [16]byte{3}, Epoch: 1}
}

func TestScopeRequiresExactFields(t *testing.T) {
	if err := testHeader().Validate(); err != nil {
		t.Fatal(err)
	}
	bad := testHeader()
	bad.Scope.QueueUID = queue.QueueUID("q")
	if err := bad.Validate(); err == nil {
		t.Fatal("META accepted a data-scope field")
	}
	bad = testHeader()
	bad.Scope = GroupScope{Kind: "DATA", ClusterUID: "c", QueueUID: "q", PartitionUID: "p"}
	if err := bad.Validate(); err == nil {
		t.Fatal("DATA accepted missing OwnerGroupUID")
	}
}

func TestRecordHeaderRejectsNonCanonicalAndLengthsBeforePayload(t *testing.T) {
	limits := DefaultLimits()
	h := testHeader()
	wire, err := encodeWireHeader(recordMessage, h, 7, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeWireHeader(bytes.NewReader(wire), limits)
	if err != nil {
		t.Fatal(err)
	}
	if got.PayloadBytes != 7 || got.Header != h {
		t.Fatalf("decoded header mismatch: %+v", got)
	}
	mutated := append([]byte(nil), wire...)
	mutated[11] = 1
	if _, err = decodeWireHeader(bytes.NewReader(mutated), limits); err == nil {
		t.Fatal("reserved byte accepted")
	}
	mutated = append([]byte(nil), wire...)
	mutated[16] = 0xff
	if _, err = decodeWireHeader(bytes.NewReader(mutated), limits); err == nil {
		t.Fatal("oversized payload accepted before allocation")
	}
	jsonBytes, _ := json.Marshal(h)
	if len(jsonBytes) > 0 {
		jsonBytes = append(jsonBytes[:len(jsonBytes)-1], ' ', jsonBytes[len(jsonBytes)-1])
	}
	if _, err = decodeWireHeader(bytes.NewReader(makeWireHeader(jsonBytes, 0)), limits); err == nil {
		t.Fatal("noncanonical header accepted")
	}
}

func makeWireHeader(header []byte, payload uint64) []byte {
	b := make([]byte, recordFixedBytes+len(header))
	copy(b[:8], recordMagic[:])
	b[8] = 0
	b[9] = 1
	b[10] = byte(recordMessage)
	binary.BigEndian.PutUint32(b[12:16], uint32(len(header)))
	binary.BigEndian.PutUint64(b[16:24], payload)
	copy(b[24:], header)
	return b
}

func TestPrescanRejectsProtobufAmbiguityBeforeUnmarshal(t *testing.T) {
	for name, data := range map[string][]byte{
		"duplicate singular": {8, 3, 8, 3},
		"unknown":            {112, 1},
		"proposal":           {8, 0},
		"snapshot":           {72, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if err := PrescanRaftMessage(data); err == nil {
				t.Fatal("invalid wire message accepted")
			}
		})
	}
	entry := raftpb.Entry{Index: 1, Term: 1, Data: []byte("x")}
	m := raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 2, Entries: []raftpb.Entry{entry}}
	b, err := m.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err = PrescanRaftMessage(b); err != nil {
		t.Fatal(err)
	}
}

func TestControlQueryAndSnapshotTypedHeaderBounds(t *testing.T) {
	h := testHeader()
	h.Scope = GroupScope{Kind: "META", ClusterUID: "c", MetaGroupUID: "m"}
	req := ControlRequest{Kind: ControlMetaQuery, Nonce: h.Nonce, Query: &metastore.Query{Kind: metastore.QueryKind("RAW_COMMAND")}}
	if err := validateControlRequest(req, h); err == nil {
		t.Fatal("control allowlisted arbitrary query kind")
	}
	limits := DefaultLimits()
	wire, err := encodeTypedRecord(recordSnapshotEnd, h, uint64(4), 0, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeWireHeader(bytes.NewReader(wire), limits)
	if err != nil {
		t.Fatal(err)
	}
	if got.Sequence != 4 || got.Kind != recordSnapshotEnd {
		t.Fatalf("snapshot end sequence lost: %+v", got)
	}
}

func TestSplitAppendPreservesContinuityAndCommit(t *testing.T) {
	entries := make([]raftpb.Entry, 4)
	for i := range entries {
		entries[i] = raftpb.Entry{Index: uint64(i + 11), Term: uint64(i/2 + 3), Data: bytes.Repeat([]byte{byte(i)}, 90)}
	}
	m := raftpb.Message{Type: raftpb.MsgApp, From: 1, To: 2, Index: 10, LogTerm: 2, Commit: 14, Entries: entries}
	parts, err := SplitAppend(m, 180)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) < 2 {
		t.Fatalf("expected split, got %d", len(parts))
	}
	prevIndex, prevTerm := m.Index, m.LogTerm
	for _, part := range parts {
		if part.Index != prevIndex || part.LogTerm != prevTerm || part.Commit != m.Commit {
			t.Fatalf("continuity lost: %+v", part)
		}
		last := part.Entries[len(part.Entries)-1]
		prevIndex, prevTerm = last.Index, last.Term
	}
	if prevIndex != 14 {
		t.Fatalf("final index=%d", prevIndex)
	}
}

func TestFixedMetaQueryAllowsServiceIdentityFacts(t *testing.T) {
	header := securityHeader()
	for _, query := range []metastore.Query{
		{Kind: metastore.QueryServiceSession, NodeUID: "a"},
		{Kind: metastore.QueryService, Instance: meta.ServiceInstanceID{NodeUID: "a", ServiceEpoch: 1, BootID: [16]byte{1}}},
	} {
		request := ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}
		if err := request.Validate(header); err != nil {
			t.Fatal("固定Meta节点应能转发当前服务身份事实", query.Kind, err)
		}
		claimedQuery := query
		claimedQuery.ManagementClaim = securityClaim(header, [32]byte{1})
		claimedRequest := request
		claimedRequest.Query = &claimedQuery
		if claimedRequest.Validate(header) == nil {
			t.Fatal("内部身份事实被作为普通管理查询放行")
		}
		dynamic, _ := sessionFixture(ControlRegisterService)
		dynamic.Control = request
		dynamic.Control.Nonce = dynamic.Bootstrap.Nonce
		if dynamic.Validate() == nil {
			t.Fatal("动态节点取得一般META_QUERY权限")
		}
	}
	query := metastore.Query{Kind: metastore.QueryCredential, KeyID: "00000000000000000000000000000001"}
	if (ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}).Validate(header) == nil {
		t.Fatal("服务身份扩展同时开放凭据查询")
	}
}

func TestFixedMetaOwnReplacementQueryBindsCurrentTransportSubject(t *testing.T) {
	header := securityHeader()
	claim := securityClaim(header, [32]byte{1})
	query := metastore.Query{Kind: metastore.QueryOwnReplicaReplacement, ActionID: "replace-C-with-D", Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: claim.Instance, PublicKey: claim.PublicKey}}
	if err := (ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &query}).Validate(header); err != nil {
		t.Fatal("固定Meta源成员不能读取自己的原替换证明", err)
	}
	for _, name := range []string{"node", "boot", "cluster", "group"} {
		t.Run(name, func(t *testing.T) {
			q := query.Clone()
			a := q.Authority
			switch name {
			case "node":
				a.Claim.Instance.NodeUID = "other"
			case "boot":
				a.Claim.Instance.BootID[0]++
			case "cluster":
				a.Claim.ClusterUID = "other"
			case "group":
				a.Claim.MetaGroupUID = "other"
			}
			a.Instance = a.Claim.Instance
			if (ControlRequest{Kind: ControlMetaQuery, Nonce: header.Nonce, Query: &q}).Validate(header) == nil {
				t.Fatal("替换证明允许冒用其他传输主体")
			}
		})
	}
}
