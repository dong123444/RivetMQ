package node

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/protobuf/proto"
)

func TestPublicFollowerMetaReadUsesAuthenticatedLeaderProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	runtimes := make([]*Runtime, 3)
	t.Cleanup(func() {
		for i := len(runtimes) - 1; i >= 0; i-- {
			if runtimes[i] == nil {
				continue
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
			err := runtimes[i].Close(closeCtx)
			closeCancel()
			if err != nil {
				t.Errorf("关闭节点 %d: %v", i, err)
			}
		}
	})
	for i := range runtimes {
		options, err := network.startJSON(i).options()
		if err != nil {
			t.Fatalf("构造节点选项: %v", err)
		}
		addresses := []string{freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t), freeProcessLoopbackAddress(t)}
		listener := func(index int) PublicListenerOptions {
			return PublicListenerOptions{ListenAddress: addresses[index], AdvertiseEndpoint: "https://" + addresses[index]}
		}
		options.Public = &PublicOptions{Client: listener(0), Admin: listener(1), HTTP: listener(2)}
		runtime, openErr := Open(ctx, options)
		if openErr != nil {
			t.Fatalf("启动节点 %d: %v", i, openErr)
		}
		runtimes[i] = runtime
	}

	var leader *Runtime
	for leader == nil {
		for _, runtime := range runtimes {
			state := runtime.MetaStatus()
			if state.Ready && state.Leader && state.Fault == nil {
				leader = runtime
				break
			}
		}
		if leader != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta leader 未就绪: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Discard)
	role := meta.RoleRecord{ID: "public-follower-inspector", Revision: 1, Grants: []meta.Grant{{
		Permission: meta.PermissionClusterInspect,
		Resource:   meta.Resource{Kind: meta.ResourceCluster, ClusterUID: leader.options.ClusterUID},
	}, {
		Permission: meta.PermissionClusterConfigure,
		Resource:   meta.Resource{Kind: meta.ResourceCluster, ClusterUID: leader.options.ClusterUID},
	}, {
		Permission: meta.PermissionCredentialManage,
		Resource:   meta.Resource{Kind: meta.ResourceCluster, ClusterUID: leader.options.ClusterUID},
	}}}
	sort.Slice(role.Grants, func(i, j int) bool { return role.Grants[i].Permission < role.Grants[j].Permission })
	bootstrap := meta.BootstrapSecurityInput{
		Credential: meta.CredentialRecord{ID: meta.KeyID(key.ID()), SecretHash: key.Hash(), Principal: "follower-read-test", Roles: []meta.RoleID{role.ID}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1},
		Role:       role,
	}
	proposal, err := leader.BootstrapSecurity(ctx, bootstrap)
	if err != nil {
		t.Fatalf("初始化测试身份: %v", err)
	}
	if outcome := waitMetaOutcome(t, ctx, proposal.Done); outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("初始化测试身份未提交: %+v", outcome)
	}
	apiKey := key.Reveal()
	if apiKey == "" {
		t.Fatal("测试 API key 为空")
	}
	var follower *Runtime
	for follower == nil {
		for _, runtime := range runtimes {
			state := runtime.MetaStatus()
			if state.Ready && !state.Leader && state.LeaderID != 0 {
				follower = runtime
				break
			}
		}
		if follower != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("没有就绪的 follower: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	var session auth.Session
	for {
		session, err = follower.AuthenticateAPIKey(apiKey)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("follower 尚未安装测试凭据: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()
	message := &apiv1.DescribeClusterRequest{ClusterUid: string(leader.options.ClusterUID)}
	result, err := follower.AdminRPC(callCtx, session, apiv1.Admin_DescribeCluster_FullMethodName, message)
	if err != nil {
		t.Fatalf("follower Admin DescribeCluster: %v", err)
	}
	description, ok := result.(*apiv1.DescribeClusterResponse)
	if !ok {
		t.Fatalf("DescribeCluster 响应类型错误: %T", result)
	}
	if !proto.Equal(message, &apiv1.DescribeClusterRequest{ClusterUid: string(leader.options.ClusterUID)}) || description.GetClusterUid() != string(leader.options.ClusterUID) {
		t.Fatalf("DescribeCluster 身份不匹配: %s", fmt.Sprintf("%+v", description))
	}
	observation := description.GetObservation()
	if observation == nil || observation.GetSourceNodeUid() != string(leader.options.NodeUID) || observation.GetReadIndex() == 0 || observation.GetAppliedIndex() < observation.GetReadIndex() || observation.GetCommitIndex() < observation.GetReadIndex() {
		t.Fatalf("follower 未返回 Meta leader 的真实线性读证明: %+v", observation)
	}
}
