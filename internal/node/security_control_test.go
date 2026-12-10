package node

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestSecurityControlRequiresCurrentMetaLeader(t *testing.T) {
	r := &Runtime{}
	request := raftplane.ControlRequest{Kind: raftplane.ControlAuthority, Nonce: [16]byte{1}}
	_, err := r.handleSecurityControl(context.Background(), "forged-node", raftplane.Header{}, request)
	if err == nil {
		t.Fatal("未就绪副本接受了伪造的安全控制peer")
	}
}

func TestMetaQueryAuditDoesNotExposeCredentialSecretHash(t *testing.T) {
	options := testNodeOptions(t)
	options.DataDir = shortNodeRoot(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		if closeErr := r.Close(closeCtx); closeErr != nil {
			t.Errorf("关闭测试Runtime失败: %v", closeErr)
		}
	})
	for !r.MetaStatus().Ready || !r.MetaStatus().Leader {
		select {
		case <-ctx.Done():
			t.Fatalf("单副本Meta未就绪为leader: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	var invalidNonce [16]byte
	invalidNonce[0] = 9
	badRegistration := &meta.RegisterServiceInput{Instance: meta.ServiceInstanceID{NodeUID: options.NodeUID, BootID: r.bootID}, PublicKey: [32]byte{1}, ProofNonce: invalidNonce, ProofSignature: make([]byte, 64)}
	if _, err := r.proposeTypedControl(ctx, raftplane.ControlRegisterService, raftplane.ControlRequest{Nonce: invalidNonce, Registration: badRegistration}); err == nil {
		t.Fatal("本地leader直达typed安全控制绕过了与网络请求相同的签名验证")
	}

	secretHash := sha256.Sum256([]byte("fixture-secret"))
	clusterResource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: options.ClusterUID}
	role := meta.RoleRecord{ID: "root", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionAuditRead, Resource: clusterResource},
		{Permission: meta.PermissionCredentialManage, Resource: clusterResource},
	}}
	credential := meta.CredentialRecord{ID: "0123456789abcdef0123456789abcdef", SecretHash: secretHash, Principal: "root", Roles: []meta.RoleID{"root"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	proposal, err := r.ProposeMeta(ctx, meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin:             &meta.AdminContext{ActionID: "audit-hash-test-bootstrap", Principal: "system:bootstrap", Reason: "测试安全初始化", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: credential, Role: role}})
	if err != nil {
		t.Fatal(err)
	}
	var outcome metaraft.Outcome
	select {
	case outcome = <-proposal.Done:
	case <-ctx.Done():
		t.Fatalf("Bootstrap提议未完成: %v", ctx.Err())
	}
	if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
		t.Fatalf("Bootstrap失败: %+v", outcome)
	}

	var nonce [16]byte
	nonce[0] = 1
	header := raftplane.Header{From: 1, To: 1}
	response, err := r.controlMeta(ctx, string(options.NodeUID), header, raftplane.ControlRequest{Kind: raftplane.ControlMetaQuery, Nonce: nonce, Query: &metastore.Query{Kind: metastore.QueryAudit, AuditSequence: outcome.Result.AuditSequence}})
	if err != nil {
		t.Fatal(err)
	}
	if response.Proof == nil || response.Proof.Value.Audit == nil {
		t.Fatal("META_QUERY没有返回审计记录")
	}
	if response.Proof.Value.Audit.AfterCredential != nil && response.Proof.Value.Audit.AfterCredential.SecretHash != ([32]byte{}) {
		t.Fatal("旧META_QUERY的Audit响应泄露Credential SecretHash")
	}
}
