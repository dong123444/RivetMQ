package partition

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type authorizedOwnerFixture struct {
	session auth.Session
	proof   auth.AuthorityProof
	policy  sync.Mutex
}

var authorizedOwnerFixtures sync.Map // 测试专用，按实际打开的 runner 存放认证 session。

// openAuthorizedOwnerFixture 为测试正常业务准备真实 WAL 能力和正常 DATA gate。
// 同一测试集群的初始已提交前缀完全一致；重开只复用旧 WAL。
func openAuthorizedOwnerFixture(t *testing.T, options Options) (*Runner, error) {
	t.Helper()
	return openOwnerFixture(t, options, true)
}

func openFreshAuthorizedOwnerFixture(t *testing.T, options Options) (*Runner, error) {
	t.Helper()
	return openOwnerFixture(t, options, false)
}

func openOwnerFixture(t *testing.T, options Options, seed bool) (*Runner, error) {
	t.Helper()
	input := capabilityWALInput(options.Identity)
	if options.DataTarget.Validate() == nil {
		input.Target = options.DataTarget
	}
	options.DataTarget, options.PlacementEpoch = input.Target, input.Target.PlacementEpoch
	if options.AuthGate != nil {
		t.Fatal("通用业务夹具不能替换测试指定的独立授权门禁")
	}
	permissions := []meta.Permission{meta.PermissionQueueConsume, meta.PermissionQueueDiscard, meta.PermissionQueueInspect, meta.PermissionQueuePublish}
	gate, session, proof := partitionAuthorityFixture(t, input.Target, meta.AuthorityData, "node", permissions)
	options.AuthGate = gate
	_, err := os.Stat(filepath.Join(options.DataDir, "wal"))
	if errors.Is(err, os.ErrNotExist) && seed {
		if err := prepareAuthorizedOwnerWAL(options.DataDir, options.Identity, input); err != nil {
			return nil, err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	r, err := Open(options)
	if err != nil {
		return nil, err
	}
	authorizedOwnerFixtures.Store(r, &authorizedOwnerFixture{session: session, proof: proof})
	t.Cleanup(func() { authorizedOwnerFixtures.Delete(r) })
	return r, nil
}

func installFixtureOwnerCapability(ctx context.Context, r *Runner) error {
	input := capabilityWALInput(r.identity)
	input.Target = r.options.DataTarget
	installed, err := r.InstallServiceCapability(ctx, input)
	if err != nil || installed.Code != queue.ServiceFenceApplied && installed.Code != queue.ServiceFenceAlreadyApplied {
		return errors.Join(err, fmt.Errorf("测试夹具未安装数据能力: %s", installed.Code))
	}
	return nil
}

func refreshFixtureLifecycle(ctx context.Context, r *Runner, epoch uint64, mode queue.QueueMode) error {
	value, ok := authorizedOwnerFixtures.Load(r)
	if !ok {
		return errors.New("缺少当前授权夹具")
	}
	fixture := value.(*authorizedOwnerFixture)
	fixture.policy.Lock()
	defer fixture.policy.Unlock()
	proof := fixture.proof
	proof.Snapshot = proof.Snapshot.Clone()
	grant := proof.Snapshot.DataGrant
	grant.Position.Index++
	grant.ActionID = meta.ActionID(fmt.Sprintf("fixture-grant-%d", grant.Position.Index))
	grant.Targets[0].LifecycleEpoch = epoch
	target := grant.Targets[0]
	proof.Snapshot.Resources[0].LifecycleEpoch, proof.Snapshot.Resources[0].Mode = epoch, mode
	digest, err := meta.ServiceDataGrantDigest(*grant)
	if err != nil {
		return err
	}
	grant.Digest = digest
	proof.ReadIndex, proof.AppliedIndex, proof.CommitIndex = grant.Position.Index, grant.Position.Index, grant.Position.Index
	if err := r.UpdateDataTarget(ctx, target, proof.ReadIndex); err != nil {
		return err
	}
	input := capabilityWALInput(r.identity)
	input.Target, input.GrantActionID, input.GrantPosition = target, string(grant.ActionID), grant.Position
	installed, err := r.InstallServiceCapability(ctx, input)
	if err != nil || installed.Code != queue.ServiceFenceApplied {
		return errors.Join(err, fmt.Errorf("测试夹具未安装新生命周期能力: %s", installed.Code))
	}
	request, err := r.options.AuthGate.BeginProof([]queue.QueueUID{target.QueueUID})
	if err != nil {
		return err
	}
	proof.RequestID = request.ID()
	if _, err := r.options.AuthGate.Install(request, proof); err != nil {
		return err
	}
	fixture.proof = proof
	return nil
}

func prepareAuthorizedOwnerWAL(root string, identity storage.Identity, input queue.ServiceCapabilityInput) (err error) {
	dir, err := storage.OpenDirectory(root, identity)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	wal, recovered, err := storage.OpenWAL(dir, nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, wal.Close()) }()
	if !recovered.New {
		return errors.New("服务夹具不得重写已有 WAL")
	}
	entries := make([]raftpb.Entry, 0, len(identity.InitialPeers)+2)
	for _, id := range identity.InitialPeers {
		change := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: id}
		data, err := change.Marshal()
		if err != nil {
			return err
		}
		entries = append(entries, raftpb.Entry{Index: uint64(len(entries) + 1), Term: 1, Type: raftpb.EntryConfChange, Data: data})
	}
	frames := []logcodec.Frame{
		{Kind: logcodec.KindGenesis, Scope: identity.Scope, Genesis: &logcodec.Genesis{Scope: identity.Scope, InitialPeers: identity.InitialPeers}},
		{Kind: logcodec.KindServiceCapability, Scope: identity.Scope, Origin: logcodec.Origin{ReplicaID: identity.InitialPeers[0], RunID: [16]byte{1}, Sequence: 1}, ServiceCapability: &input},
	}
	for _, frame := range frames {
		data, err := logcodec.Encode(frame)
		if err != nil {
			return err
		}
		entries = append(entries, raftpb.Entry{Index: uint64(len(entries) + 1), Term: 1, Type: raftpb.EntryNormal, Data: data})
	}
	return wal.Persist(raftpb.HardState{Term: 1, Commit: uint64(len(entries))}, entries)
}

func ownerFixtureSession(r *Runner) (auth.Session, error) {
	fixture, ok := authorizedOwnerFixtures.Load(r)
	if !ok {
		return auth.Session{}, errors.New("测试调用缺少实际 DATA 授权夹具")
	}
	return fixture.(*authorizedOwnerFixture).session, nil
}

func installFixtureOwnerPolicy(ctx context.Context, r *Runner, policy queue.TaskPolicySnapshot) error {
	value, ok := authorizedOwnerFixtures.Load(r)
	if !ok {
		return errors.New("测试调用缺少实际 DATA 策略夹具")
	}
	fixture := value.(*authorizedOwnerFixture)
	fixture.policy.Lock()
	defer fixture.policy.Unlock()
	if current, _, err := r.policyGate.candidate(r.Status()); err == nil && current.Policy == policy {
		return nil
	}
	request, err := r.BeginPolicy()
	if err != nil {
		return err
	}
	revision, index := uint64(1), uint64(3)
	r.policyGate.mu.Lock()
	if current := r.policyGate.installed; current != nil {
		revision, index = current.proof.DefinitionRevision, current.proof.MetaIndex
		if current.proof.Policy != policy {
			revision++
			index++
		}
	}
	r.policyGate.mu.Unlock()
	return r.InstallPolicy(ctx, request, PolicyProof{Scope: request.Scope(), DefinitionRevision: revision, Policy: policy, MetaIndex: index, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession()})
}

func proposeFixtureCommand(r *Runner, ctx context.Context, command queue.Command) (Proposal, error) {
	if _, err := auth.PermissionsForQueueCommand(command.Kind); err != nil {
		return r.Propose(ctx, command)
	}
	session, err := ownerFixtureSession(r)
	if err != nil {
		return Proposal{}, err
	}
	switch command.Kind {
	case queue.CmdPublish:
		if command.Publish != nil {
			if err := installFixtureOwnerPolicy(ctx, r, command.Publish.Policy); err != nil {
				return Proposal{}, err
			}
		}
	case queue.CmdRedrive, queue.CmdForceRedrive:
		if command.Admin != nil {
			if err := installFixtureOwnerPolicy(ctx, r, command.Admin.NewPolicy); err != nil {
				return Proposal{}, err
			}
		}
	}
	return r.ProposeAuthorized(ctx, session, command)
}

func proposeFixtureBatch(r *Runner, ctx context.Context, command queue.BatchCommand) (BatchProposal, error) {
	session, err := ownerFixtureSession(r)
	if err != nil {
		return BatchProposal{}, err
	}
	if command.Kind == queue.CmdPublishBatch && command.Publish != nil {
		if err := installFixtureOwnerPolicy(ctx, r, command.Publish.Policy); err != nil {
			return BatchProposal{}, err
		}
	}
	return r.ProposeBatchAuthorized(ctx, session, command)
}

func claimFixture(r *Runner, ctx context.Context, request apicontract.ClaimRequest) (apicontract.ClaimOutcome, error) {
	session, err := ownerFixtureSession(r)
	if err != nil {
		return apicontract.ClaimOutcome{}, err
	}
	return r.ClaimAuthorized(ctx, session, request)
}

func ownerFixtureSource(r *Runner) (*queue.DataExecutionSource, error) {
	session, err := ownerFixtureSession(r)
	if err != nil {
		return nil, err
	}
	returned, err := r.options.AuthGate.DataExecution(session, r.options.DataTarget)
	if err != nil {
		return nil, err
	}
	return &queue.DataExecutionSource{Service: &returned}, nil
}
