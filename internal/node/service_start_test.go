package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestServiceStartControllerAndDataRoles(t *testing.T) {
	controller, data, receipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	activated, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "service-start-activate", Principal: "test", Reason: "准备数据角色目标"}, receipt)
	if err != nil || activated.Code != meta.CodeApplied {
		t.Fatalf("激活数据目标失败: %+v %v", activated, err)
	}
	_, dataResult := claimDataServiceForTest(t, ctx, controller, data, "service-start-data", 0, [16]byte{})
	if dataResult.Code != meta.CodeApplied {
		t.Fatalf("纯数据目标接管失败: %+v", dataResult)
	}

	activateServiceControllerForTest(t, ctx, controller, controller)
	admin := meta.AdminContext{ActionID: "service-start-controller", Principal: "test", Reason: "controller自身显式启动证明"}
	input, err := controller.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatalf("controller自身准备启动证明失败: %v", err)
	}
	result, err := controller.BeginServiceTakeover(ctx, admin, input)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("controller自身显式接管失败: %+v %v", result, err)
	}
	claimed, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: controller.options.NodeUID})
	if err != nil || claimed.Value.ServiceSession == nil || claimed.Value.ServiceSession.Phase != meta.ServiceSessionClaimed {
		t.Fatalf("controller claim应只形成CLAIMED会话: %+v %v", claimed.Value.ServiceSession, err)
	}
}

// TestServiceStartRejectsSameBootReceiptWithAnotherRegistrationKey 是B1a迁移前的行为RED：
// 同一在线Boot的真实初始化回执不能替另一把登记密钥证明持钥。
func TestServiceStartRejectsSameBootReceiptWithAnotherRegistrationKey(t *testing.T) {
	controller, target, activationReceipt := dataActivationFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	activated, err := controller.ActivateDataNode(ctx, meta.AdminContext{ActionID: "same-boot-wrong-key-activate", Principal: "test", Reason: "准备有效ACTIVE目标"}, activationReceipt)
	if err != nil || activated.Code != meta.CodeApplied {
		t.Fatalf("激活测试目标失败: %+v %v", activated, err)
	}

	admin := meta.AdminContext{ActionID: "same-boot-wrong-key", Principal: "test", Reason: "启动证明必须绑定当前持钥"}
	input, err := target.PrepareServiceStart(ctx, admin, 0, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	otherSigner, err := auth.NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	input.Start.PublicKey = [32]byte{}
	wrongKeyStart, err := otherSigner.SignServiceStart(target.options.ClusterUID, target.options.MetaGroupUID, admin, input)
	if err != nil {
		t.Fatal(err)
	}
	result, err := controller.BeginServiceTakeover(ctx, admin, wrongKeyStart)
	if err == nil && result.Code == meta.CodeApplied {
		t.Fatalf("同Boot真实回执不应让另一把密钥接管成功: %+v", result)
	}
	history, readErr := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if readErr != nil {
		t.Fatal(readErr)
	}
	if history.Value.Found {
		t.Fatalf("拒绝错误持钥后仍写入原动作: %+v", history.Value.Action)
	}
}

// activateServiceControllerForTest 通过真实Meta命令激活尚未自动引导的控制节点。
func activateServiceControllerForTest(t *testing.T, ctx context.Context, leader, target *Runtime) {
	t.Helper()
	err := controllerActivationForTest(func() (*meta.NodeRecord, error) {
		proof, err := leader.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: target.options.NodeUID})
		return proof.Value.Node, err
	}, func() (meta.InitReceipt, error) { return target.localInitReceipt(ctx, [16]byte{77}) }, func(input meta.ActivateNodeInput) (meta.Result, error) {
		proposal, err := leader.meta.Load().Propose(ctx, meta.Command{Kind: meta.CmdActivateNode, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: meta.ActionID("start-activate-" + string(target.options.NodeUID)), Principal: "test", Reason: "控制节点显式接管前置"}, ActivateNode: &input})
		if err != nil {
			return meta.Result{}, err
		}
		out := waitMetaOutcome(t, ctx, proposal.Done)
		return out.Result, out.Err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func controllerActivationForTest(read func() (*meta.NodeRecord, error), receipt func() (meta.InitReceipt, error), submit func(meta.ActivateNodeInput) (meta.Result, error)) error {
	node, err := read()
	if err != nil {
		return err
	}
	if node == nil {
		return errors.New("缺少控制节点")
	}
	if node.State == meta.NodeActive {
		return nil
	}
	probe, err := receipt()
	if err != nil {
		return err
	}
	// 回执读取与最初的节点读取之间，后台协调器可能已经完成同一次激活。
	// 再读当前事实，并且只提交与回执同代的固定命令；不重放或改写已提交动作。
	current, err := read()
	if err != nil {
		return err
	}
	matches := func(n *meta.NodeRecord, activated bool) bool {
		if n == nil || n.UID != node.UID || n.UID != probe.NodeUID || n.Endpoints != node.Endpoints || n.Binding != node.Binding || n.Endpoints != probe.Endpoints || n.Binding != probe.Binding {
			return false
		}
		if activated {
			return n.State == meta.NodeActive && (n.Revision == probe.Revision || probe.Revision != ^uint64(0) && n.Revision == probe.Revision+1)
		}
		return n.State == meta.NodeJoining && n.Revision == probe.Revision
	}
	if matches(current, true) {
		return nil
	}
	if !matches(current, false) {
		return errors.New("控制节点与初始化回执不再匹配")
	}
	result, err := submit(meta.ActivateNodeInput{NodeUID: node.UID, ExpectedRevision: probe.Revision, Receipt: probe})
	if err != nil {
		return err
	}
	if result.Code == meta.CodeApplied {
		return nil
	}
	// 最后一次读取之后仍可能被协调器抢先激活。只对确定的CAS拒绝核验目标，
	// 不将本动作记作成功，也不重试任何写入或消除未知结果。
	if result.Code == meta.CodeStaleFence {
		current, err = read()
		if err != nil {
			return err
		}
		if matches(current, true) && current.Revision == probe.Revision+1 {
			return nil
		}
	}
	return errors.New("控制节点未激活")
}

func TestControllerActivationConcurrentRevision(t *testing.T) {
	for _, test := range []struct {
		name            string
		receiptRevision uint64
		currentRevision uint64
		currentState    meta.NodeState
		wrongBinding    bool
		submitCode      meta.ResultCode
		submitErr       error
		wantWrites      int
		wantErr         bool
	}{
		{name: "协调器先于回执完成", receiptRevision: 2, currentRevision: 2, currentState: meta.NodeActive},
		{name: "协调器后于回执完成", receiptRevision: 1, currentRevision: 2, currentState: meta.NodeActive},
		{name: "同代回执提交一次", receiptRevision: 1, currentRevision: 1, currentState: meta.NodeJoining, submitCode: meta.CodeApplied, wantWrites: 1},
		{name: "最后读取后协调器完成", receiptRevision: 1, currentRevision: 1, currentState: meta.NodeJoining, submitCode: meta.CodeStaleFence, wantWrites: 1},
		{name: "绑定变化拒绝", receiptRevision: 2, currentRevision: 2, currentState: meta.NodeActive, wrongBinding: true, wantErr: true},
		{name: "多次修改拒绝", receiptRevision: 1, currentRevision: 3, currentState: meta.NodeActive, wantErr: true},
		{name: "排空状态拒绝", receiptRevision: 2, currentRevision: 2, currentState: meta.NodeDraining, wantErr: true},
		{name: "未知结果保留", receiptRevision: 1, currentRevision: 1, currentState: meta.NodeJoining, submitErr: context.DeadlineExceeded, wantWrites: 1, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			old := meta.NodeRecord{UID: "n", Revision: 1, State: meta.NodeJoining, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:7001"}, Binding: meta.CertificateBinding{SAN: "n", Fingerprint: [32]byte{1}}}
			current := old
			current.State, current.Revision = test.currentState, test.currentRevision
			if test.wrongBinding {
				current.Binding.Fingerprint[0]++
			}
			reads, writes := 0, 0
			err := controllerActivationForTest(func() (*meta.NodeRecord, error) {
				reads++
				if reads == 1 {
					return &old, nil
				}
				if reads == 3 {
					current.State, current.Revision = meta.NodeActive, 2
				}
				return &current, nil
			}, func() (meta.InitReceipt, error) {
				return meta.InitReceipt{NodeUID: "n", Revision: test.receiptRevision, Endpoints: old.Endpoints, Binding: old.Binding, BootID: [16]byte{1}, Nonce: [16]byte{2}, Capacity: 1}, nil
			}, func(input meta.ActivateNodeInput) (meta.Result, error) {
				writes++
				cmd := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: "c", MetaGroupUID: "m", Admin: &meta.AdminContext{ActionID: "a", Principal: "test", Reason: "确定交错"}, ActivateNode: &input}
				if err := cmd.Validate(); err != nil {
					t.Fatal("构造的命令不合法", err)
				}
				return meta.Result{Code: test.submitCode}, test.submitErr
			})
			if (err != nil) != test.wantErr || writes != test.wantWrites {
				t.Fatal("激活交错结果或写入次数不符", reads, writes, err)
			}
			if test.submitErr != nil && (!errors.Is(err, test.submitErr) || reads != 2) {
				t.Fatal("未知结果被隐藏或重新解释", reads, err)
			}
		})
	}
}

// TestServiceStartRF3RemoteControllerAndLeaderChange 验证真实三个Runtime复制与换主后的原动作查询。
func TestServiceStartRF3RemoteControllerAndLeaderChange(t *testing.T) {
	network := newProcessNetwork(t, 3)
	nodes := make([]*Runtime, 3)
	for i := range nodes {
		nodes[i] = openDataRuntimeFixture(t, dataRuntimeOptions(t, network, i, 3))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	findLeader := func(exclude *Runtime) *Runtime {
		for ctx.Err() == nil {
			for _, r := range nodes {
				if r != exclude && r.MetaStatus().Ready && r.MetaStatus().Leader {
					return r
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
		t.Fatal("未形成Meta leader")
		return nil
	}
	leader := findLeader(nil)
	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	activateServiceControllerForTest(t, ctx, leader, target)
	admin := meta.AdminContext{ActionID: "rf3-remote-start", Principal: "test", Reason: "固定通道绑定远端控制节点持钥"}
	var input meta.BeginServiceTakeoverInput
	var err error
	for ctx.Err() == nil {
		input, err = target.PrepareServiceStart(ctx, admin, 0, [16]byte{})
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	other, err := auth.NewSessionSigner()
	if err != nil {
		t.Fatal(err)
	}
	badAdmin := admin
	badAdmin.ActionID = "rf3-remote-wrong-key"
	wrong := input.Clone()
	wrong.Start.PublicKey = [32]byte{}
	wrong, err = other.SignServiceStart(target.options.ClusterUID, target.options.MetaGroupUID, badAdmin, wrong)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.BeginServiceTakeover(ctx, badAdmin, wrong); err == nil {
		t.Fatal("远端同Boot另一密钥未被拒绝")
	}
	result, err := leader.BeginServiceTakeover(ctx, admin, input)
	if err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("远端controller接管失败: %+v %v", result, err)
	}
	if err := leader.Close(ctx); err != nil {
		t.Fatal(err)
	}
	next := findLeader(leader)
	replay, err := next.BeginServiceTakeover(ctx, admin, input)
	if err != nil || replay != result {
		t.Fatalf("换主后原动作结果变化: before=%+v after=%+v err=%v", result, replay, err)
	}
	proof, err := next.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: target.options.NodeUID})
	if err != nil || proof.Value.ServiceSession == nil || proof.Value.ServiceSession.Epoch != 1 || proof.Value.ServiceSession.PublicKey != input.Start.PublicKey {
		t.Fatalf("换主后claim不一致: %+v %v", proof.Value.ServiceSession, err)
	}
}
