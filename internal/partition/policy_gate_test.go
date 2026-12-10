package partition

import (
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func policyGateTestStatus() Status {
	return Status{Enabled: true, Ready: true, Leader: true, RunID: [16]byte{1}, Term: 2, LeaderSession: 3}
}

func policyGateTestProof(request PolicyRequest) PolicyProof {
	return PolicyProof{Scope: request.Scope(), DefinitionRevision: 1, Policy: queue.DefaultTaskPolicy(1), MetaIndex: 8, RunID: request.RunID(), Term: request.Term(), LeaderSession: request.LeaderSession()}
}

func TestPolicyGateTTLStartsAtBeginAndExpiresAtBoundary(t *testing.T) {
	now := time.Unix(100, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	request, err := gate.Begin(policyGateTestStatus())
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(maxPolicyTTL)
	if err := gate.Install(request, policyGateTestProof(request), policyGateTestStatus()); err == nil {
		t.Fatal("30秒边界应拒绝安装，TTL必须从Begin时刻开始")
	}
}

func TestPolicyGateRenewalPreservesInFlightCandidateAndStartsNewTTLAtBegin(t *testing.T) {
	now := time.Unix(150, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	status := policyGateTestStatus()
	installInitialPolicy(t, gate, status)
	_, oldGeneration, err := gate.candidate(status)
	if err != nil {
		t.Fatal(err)
	}

	// 在旧租约到期前续期，排队中的旧代候选必须仍可通过 append 门禁。
	now = now.Add(25 * time.Second)
	request, err := gate.Begin(status)
	if err != nil {
		t.Fatal(err)
	}
	proof := policyGateTestProof(request)
	proof.MetaIndex++
	// 模拟 Meta 读取耗时，区分租约从 Begin 起算还是从 Install 起算。
	now = now.Add(time.Second)
	if err := gate.Install(request, proof, status); err != nil {
		t.Fatalf("相同策略续期失败: %v", err)
	}

	appended := false
	if err := gate.admit(oldGeneration, status, func() error { appended = true; return nil }); err != nil {
		t.Fatalf("相同策略的有效续期拒绝在途旧候选: %v", err)
	}
	if !appended {
		t.Fatal("有效在途候选未执行 append callback")
	}

	// 旧租约原本在 t+30s 到期；新 Begin 在 t+25s，安装在 t+26s。
	// t+54s仍有效而t+55s已过期，证明TTL从Begin而非Install起算。
	now = time.Unix(150, 0).Add(54 * time.Second)
	if _, _, err := gate.candidate(status); err != nil {
		t.Fatalf("续期租约未从新 Begin 起算: %v", err)
	}
	now = time.Unix(150, 0).Add(55 * time.Second)
	if _, _, err := gate.candidate(status); err == nil {
		t.Fatal("新租约在其30秒边界仍可用")
	}
}

func TestPolicyGateExpiredSamePolicyRenewalChangesGeneration(t *testing.T) {
	now := time.Unix(175, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	status := policyGateTestStatus()
	installInitialPolicy(t, gate, status)
	_, oldGeneration, err := gate.candidate(status)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(maxPolicyTTL)
	request, err := gate.Begin(status)
	if err != nil {
		t.Fatal(err)
	}
	proof := policyGateTestProof(request)
	proof.MetaIndex++
	if err := gate.Install(request, proof, status); err != nil {
		t.Fatalf("过期后重装相同策略失败: %v", err)
	}
	_, newGeneration, err := gate.candidate(status)
	if err != nil {
		t.Fatal(err)
	}
	if newGeneration == oldGeneration {
		t.Fatal("旧租约过期后的重装错误地复用了generation")
	}
	if err := gate.admit(oldGeneration, status, func() error { t.Error("过期旧候选执行了callback"); return nil }); err == nil {
		t.Fatal("过期前产生的候选在新租约安装后仍被接受")
	}
	if err := gate.admit(newGeneration, status, func() error { return nil }); err != nil {
		t.Fatalf("新租约候选被拒绝: %v", err)
	}
}

func TestPolicyGateGenerationChangesForRevisionAndOwnerIdentity(t *testing.T) {
	tests := []struct {
		name         string
		changeStatus func(*Status)
		changeProof  func(*PolicyProof)
	}{
		{name: "定义版本变化", changeProof: func(proof *PolicyProof) { proof.DefinitionRevision++ }},
		{name: "RunID变化", changeStatus: func(status *Status) { status.RunID[0]++ }},
		{name: "Term变化", changeStatus: func(status *Status) { status.Term++ }},
		{name: "LeaderSession变化", changeStatus: func(status *Status) { status.LeaderSession++ }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(200, 0)
			gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			oldStatus := policyGateTestStatus()
			installInitialPolicy(t, gate, oldStatus)
			_, oldGeneration, err := gate.candidate(oldStatus)
			if err != nil {
				t.Fatal(err)
			}

			newStatus := oldStatus
			if tt.changeStatus != nil {
				tt.changeStatus(&newStatus)
			}
			request, err := gate.Begin(newStatus)
			if err != nil {
				t.Fatal(err)
			}
			proof := policyGateTestProof(request)
			proof.MetaIndex++
			if tt.changeProof != nil {
				tt.changeProof(&proof)
			}
			if err := gate.Install(request, proof, newStatus); err != nil {
				t.Fatalf("变更后安装有效证明失败: %v", err)
			}
			_, newGeneration, err := gate.candidate(newStatus)
			if err != nil {
				t.Fatal(err)
			}
			if newGeneration == oldGeneration {
				t.Fatal("定义版本或owner身份变化后复用了旧generation")
			}
			if err := gate.admit(oldGeneration, newStatus, func() error { t.Error("旧候选执行了callback"); return nil }); err == nil {
				t.Fatal("定义版本或owner身份变化后仍接受旧候选")
			}
			if err := gate.admit(newGeneration, newStatus, func() error { return nil }); err != nil {
				t.Fatalf("新候选被拒绝: %v", err)
			}
		})
	}
}

func TestPolicyGateRejectsPolicyChangeAtSameRevisionAndMetaIndexRollback(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*PolicyProof)
	}{
		{name: "同revision策略内容变化", change: func(proof *PolicyProof) { proof.Policy.MaxMessageBytes++ }},
		{name: "MetaIndex回退", change: func(proof *PolicyProof) { proof.MetaIndex-- }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(250, 0)
			gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			status := policyGateTestStatus()
			installInitialPolicy(t, gate, status)
			_, generation, err := gate.candidate(status)
			if err != nil {
				t.Fatal(err)
			}
			request, err := gate.Begin(status)
			if err != nil {
				t.Fatal(err)
			}
			proof := policyGateTestProof(request)
			tt.change(&proof)
			if err := proof.Policy.Validate(); err != nil {
				t.Fatalf("拒绝路径测试意外构造了无效策略: %v", err)
			}
			if err := gate.Install(request, proof, status); err == nil {
				t.Fatal("不一致/倒退的策略证明被安装")
			}
			if err := gate.admit(generation, status, func() error { return nil }); err != nil {
				t.Fatalf("拒绝无效新证明后原有效候选不可用: %v", err)
			}
		})
	}
}

func TestPolicyGateExpiredCandidateDoesNotCallAppendAtBoundary(t *testing.T) {
	now := time.Unix(275, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	status := policyGateTestStatus()
	installInitialPolicy(t, gate, status)
	_, generation, err := gate.candidate(status)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(maxPolicyTTL)
	called := false
	if err := gate.admit(generation, status, func() error { called = true; return nil }); err == nil {
		t.Fatal("TTL边界仍接受append")
	}
	if called {
		t.Fatal("TTL边界执行了append callback")
	}
}

func installInitialPolicy(t *testing.T, gate *PolicyGate, status Status) {
	t.Helper()
	request, err := gate.Begin(status)
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Install(request, policyGateTestProof(request), status); err != nil {
		t.Fatal(err)
	}
}

func TestPolicyGateOlderOutstandingRequestCannotReplaceNewerRequest(t *testing.T) {
	now := time.Unix(200, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	old, err := gate.Begin(policyGateTestStatus())
	if err != nil {
		t.Fatal(err)
	}
	newer, err := gate.Begin(policyGateTestStatus())
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Install(old, policyGateTestProof(old), policyGateTestStatus()); err == nil {
		t.Fatal("较旧请求覆盖了较新请求")
	}
	if err := gate.Install(newer, policyGateTestProof(newer), policyGateTestStatus()); err != nil {
		t.Fatalf("latest request rejected: %v", err)
	}
}

func TestPolicyGateLeaderSessionChangeRejectsCandidate(t *testing.T) {
	now := time.Unix(300, 0)
	gate, err := NewPolicyGate(logcodec.Scope{ClusterUID: "c", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	request, err := gate.Begin(policyGateTestStatus())
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Install(request, policyGateTestProof(request), policyGateTestStatus()); err != nil {
		t.Fatal(err)
	}
	status := policyGateTestStatus()
	status.LeaderSession++
	if _, _, err := gate.candidate(status); err == nil {
		t.Fatal("旧leader session的策略仍可用")
	}
}
