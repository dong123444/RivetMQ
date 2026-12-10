package metaraft

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

func TestMetaRaftSecurityCrashHelperProcess(t *testing.T) {
	root := os.Getenv("RIVETMQ_M2DE_CRASH_DIR")
	if root == "" {
		return
	}
	point := os.Getenv("RIVETMQ_M2DE_CRASH_POINT")
	var armed atomic.Bool
	cluster, group := m2bIdentity(1).ClusterUID, m2bIdentity(1).MetaGroupUID
	r, err := Open(Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true, Hook: func(p metastore.Point) error {
		if armed.Load() && string(p) == point {
			_, _ = fmt.Fprintln(os.Stderr, "M2DE_SECURITY_WINDOW="+point)
			select {}
		}
		return nil
	}})
	if err != nil {
		var fault *metastore.Fault
		if errors.As(err, &fault) {
			t.Fatalf("open: %v cause=%v", err, fault.Cause)
		}
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := m2bElectUntilReady(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	if result := m2bCommitRF1(t, ctx, r, m2deBootstrap(t, cluster, group)); result.Code != meta.CodeApplied {
		t.Fatalf("bootstrap: %+v", result)
	}
	node := m2bRegisterNodeCommand("crash-service-node", 19003)
	node.ClusterUID, node.MetaGroupUID = cluster, group
	if result := m2bCommitRF1(t, ctx, r, node); result.Code != meta.CodeApplied {
		t.Fatalf("register node: %+v", result)
	}
	seed := [32]byte{0x51}
	private := ed25519.NewKeyFromSeed(seed[:])
	var public [32]byte
	copy(public[:], private.Public().(ed25519.PublicKey))
	commit := func(c meta.Command) meta.Result { return m2bCommitRF1(t, ctx, r, c) }
	read := func(q metastore.Query) metastore.ReadValue {
		v, e := r.ReadLocal(ctx, q)
		if e != nil {
			t.Fatal(e)
		}
		return v.Value
	}
	m2dePrepareServiceCatalog(t, r.identity, commit, read)
	claim := m2deClaimService(t, cluster, group, *read(metastore.Query{Kind: metastore.QueryNode, NodeUID: "crash-service-node"}).Node, private, 0x61, "crash-service-claim", commit)
	instance := claim.Instance
	register := meta.RegisterServiceInput{Claim: claim, Instance: instance, PublicKey: public, ProofNonce: [16]byte{0x71}}
	register.ProofSignature = ed25519.Sign(private, meta.ServiceRegistrationSigningBytes(cluster, register))
	if result := m2bCommitRF1(t, ctx, r, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("crash-service-register"), RegisterService: &register}); result.Code != meta.CodeApplied {
		t.Fatalf("register service: %+v", result)
	}
	role := meta.RoleRecord{ID: "root", Revision: 2, Grants: []meta.Grant{{Permission: meta.PermissionCredentialManage, Resource: meta.Resource{Kind: meta.ResourceCluster, ClusterUID: cluster}}}}
	command := meta.Command{Kind: meta.CmdUpsertRole, ClusterUID: cluster, MetaGroupUID: group, Admin: m2deAdmin("root-role-v2"), UpsertRole: &meta.UpsertRoleInput{Role: role, ExpectedRevision: 1}}
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	p, err := r.Propose(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case out := <-p.Done:
			if out.Err != nil {
				t.Fatal(out.Err)
			}
			return
		default:
		}
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMetaRaftRealKillInSecurityDBAndWALWindowsIsAtomic(t *testing.T) {
	for _, point := range []metastore.Point{metastore.AfterWALSave, metastore.AfterWALSync, metastore.BeforeDBCommit, metastore.AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "security-crash")
			cmd := exec.Command(os.Args[0], "-test.run=^TestMetaRaftSecurityCrashHelperProcess$")
			cmd.Env = append(os.Environ(), "RIVETMQ_M2DE_CRASH_DIR="+root, "RIVETMQ_M2DE_CRASH_POINT="+string(point))
			stderr, err := cmd.StderrPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			window := make(chan string, 1)
			go func() {
				sc := bufio.NewScanner(stderr)
				for sc.Scan() {
					line := sc.Text()
					if strings.HasPrefix(line, "M2DE_SECURITY_WINDOW=") {
						window <- line
						return
					}
				}
				window <- ""
			}()
			select {
			case line := <-window:
				if line != "M2DE_SECURITY_WINDOW="+string(point) {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					t.Fatalf("未到达真实窗口 %s：%q", point, line)
				}
			case <-time.After(20 * time.Second):
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("等待真实 crash window 超时: %s", point)
			}
			if err = cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = cmd.Wait()
			r, err := Open(Options{DataDir: root, Identity: m2bIdentity(1), ManualTicks: true})
			if err != nil {
				t.Fatalf("Kill 后 WAL 重开: %v", err)
			}
			defer r.Close(context.Background())
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err = m2bElectUntilReady(ctx, r, 1); err != nil {
				t.Fatalf("Kill 后重开未 ready: %v", err)
			}
			cred, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryCredential, KeyID: "0123456789abcdef0123456789abcdef"})
			if err != nil {
				t.Fatal(err)
			}
			reads := []LocalRead{cred}
			sec, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryRole, RoleID: "root"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, sec)
			action, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "security-bootstrap"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, action)
			registrationAction, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "crash-service-register"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, registrationAction)
			auditFound := false
			if action.Value.Action != nil {
				audit, auditErr := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.Value.Action.AuditSequence})
				if auditErr != nil {
					t.Fatal(auditErr)
				}
				reads = append(reads, audit)
				auditFound = audit.Value.Found
			}
			instance := meta.ServiceInstanceID{NodeUID: "crash-service-node", ServiceEpoch: 1, BootID: [16]byte{0x61}}
			seed := [32]byte{0x51}
			private := ed25519.NewKeyFromSeed(seed[:])
			var public [32]byte
			copy(public[:], private.Public().(ed25519.PublicKey))
			head, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: instance.NodeUID})
			if err != nil || head.Value.ServiceSession == nil {
				t.Fatal("恢复缺少真实启动身份", err)
			}
			reads = append(reads, head)
			h := head.Value.ServiceSession
			claim := meta.ServiceClaim{ClusterUID: r.identity.ClusterUID, MetaGroupUID: r.identity.MetaGroupUID, Instance: instance, PublicKey: public, ActionID: h.ClaimActionID, Position: h.ClaimPosition}
			auth, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAuthSnapshot, Authority: &metastore.AuthorityQuery{Claim: claim, Use: meta.AuthorityManagement, Instance: instance, PublicKey: public}})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, auth)
			baseEnforcement, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "security-bootstrap"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, baseEnforcement)
			roleChange, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: "root-role-v2"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, roleChange)
			var changedAudit *meta.AuditRecord
			if roleChange.Value.Action != nil {
				changed, e := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryAudit, AuditSequence: roleChange.Value.Action.AuditSequence})
				if e != nil {
					t.Fatal(e)
				}
				reads = append(reads, changed)
				if changed.Value.Audit != nil {
					changedAudit = changed.Value.Audit
				}
			}
			changedEnforcement, err := r.ReadLocal(ctx, metastore.Query{Kind: metastore.QueryEnforcement, ActionID: "root-role-v2"})
			if err != nil {
				t.Fatal(err)
			}
			reads = append(reads, changedEnforcement)
			baseAuditSequence := uint64(0)
			if registrationAction.Value.Action != nil {
				baseAuditSequence = registrationAction.Value.Action.AuditSequence
			}
			all := cred.Value.Found && sec.Value.Found && auditFound && action.Value.Found && registrationAction.Value.Found && registrationAction.Value.Action != nil && auth.Value.AuthSnapshot != nil && auth.Value.AuthSnapshot.Security.Epoch == 2 && auth.Value.AuthSnapshot.Roles[0].Revision == 2 && baseEnforcement.Value.Found && baseEnforcement.Value.Enforcement != nil && baseEnforcement.Value.Enforcement.SecurityEpoch == 1 && roleChange.Value.Found && roleChange.Value.Action != nil && roleChange.Value.Action.AuditSequence == baseAuditSequence+1 && changedAudit != nil && changedAudit.Sequence == roleChange.Value.Action.AuditSequence && auth.Value.Meta.AuditSequence == changedAudit.Sequence && changedAudit.AfterSecurity != nil && changedAudit.AfterSecurity.Epoch == 2 && changedAudit.AfterRole != nil && changedAudit.AfterRole.Revision == 2 && changedAudit.AfterEnforcement != nil && changedEnforcement.Value.Found && changedEnforcement.Value.Enforcement != nil && changedEnforcement.Value.Enforcement.Revision == changedAudit.AfterEnforcement.Revision && len(changedEnforcement.Value.Enforcement.Targets) == 1 && changedEnforcement.Value.Enforcement.Targets[0].Instance == instance && changedEnforcement.Value.Enforcement.Status() == meta.WorkflowPending
			none := cred.Value.Found && sec.Value.Found && auditFound && action.Value.Found && registrationAction.Value.Found && registrationAction.Value.Action != nil && auth.Value.AuthSnapshot != nil && auth.Value.AuthSnapshot.Security.Epoch == 1 && auth.Value.AuthSnapshot.Roles[0].Revision == 1 && baseEnforcement.Value.Found && baseEnforcement.Value.Enforcement != nil && baseEnforcement.Value.Enforcement.SecurityEpoch == 1 && auth.Value.Meta.AuditSequence == baseAuditSequence && !roleChange.Value.Found && changedAudit == nil && !changedEnforcement.Value.Found
			if !all && !none {
				var auditSequence, auditEnforcementRevision uint64
				if changedAudit != nil {
					auditSequence = changedAudit.Sequence
					if changedAudit.AfterEnforcement != nil {
						auditEnforcementRevision = changedAudit.AfterEnforcement.Revision
					}
				}
				var changedEnforcementRevision uint64
				if changedEnforcement.Value.Enforcement != nil {
					changedEnforcementRevision = changedEnforcement.Value.Enforcement.Revision
				}
				t.Fatalf("security WAL/DB Kill 恢复为部分状态: all=%v none=%v credential=%v role=%v bootstrapAudit=%v bootstrapAction=%v authEpoch=%d authRoleRevision=%d roleChangeAction=%+v auditSequence=%d auditEnforcementRevision=%d changedEnforcementRevision=%d", all, none, cred.Value.Found, sec.Value.Found, auditFound, action.Value.Found, auth.Value.AuthSnapshot.Security.Epoch, auth.Value.AuthSnapshot.Roles[0].Revision, roleChange.Value.Action, auditSequence, auditEnforcementRevision, changedEnforcementRevision)
			}
			state, err := r.store.Meta()
			if err != nil {
				t.Fatal(err)
			}
			for i, read := range reads {
				if read.AppliedIndex != state.AppliedIndex || read.AppliedTerm != state.AppliedTerm {
					t.Fatalf("恢复后本地读取与 StateStore header 不一致: read[%d]=%d/%d header=%d/%d", i, read.AppliedIndex, read.AppliedTerm, state.AppliedIndex, state.AppliedTerm)
				}
				if read.Value.Meta.AppliedPosition.Index != state.AppliedIndex || read.Value.Meta.AppliedPosition.Ordinal != 0 {
					t.Fatalf("逻辑 meta applied position 与物理 header 不一致: read[%d]=%+v header=%d/%d", i, read.Value.Meta.AppliedPosition, state.AppliedIndex, state.AppliedTerm)
				}
			}
			if auth.Value.Meta.AuditSequence < baseAuditSequence {
				t.Fatalf("恢复态 audit sequence 回退: all=%v auditSequence=%d base=%d", all, auth.Value.Meta.AuditSequence, baseAuditSequence)
			}
		})
	}
}

var _ = meta.CodeApplied
