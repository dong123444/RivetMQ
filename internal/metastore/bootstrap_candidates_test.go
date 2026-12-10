package metastore

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func TestBootstrapCandidatesPublishOnlyCommittedNativeDirectory(t *testing.T) {
	id, genesis, _ := initialCatalogTestCommand(t)
	beforeFail, afterFail, forbidRead := false, false, false
	s, err := OpenFreshState(filepath.Join(t.TempDir(), "candidates.db"), id, func(p Point) error {
		if p == BeforeDBCommit && beforeFail {
			return errors.New("before commit")
		}
		if p == AfterDBCommit && afterFail {
			return errors.New("after commit")
		}
		if p == BeforeReadQuery && forbidRead {
			return errors.New("unexpected native query")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.ApplyCommand(1, 1, genesis); err != nil {
		t.Fatal(err)
	}
	enroll := enrollmentStoreCommand("candidate-enroll-d", "node-d")
	beforeFail = true
	if _, err := s.ApplyCommand(2, 1, enroll); err == nil {
		t.Fatal("提交前故障未生效")
	}
	if _, found, err := s.ReadBootstrapCandidate("node-d"); err != nil || found {
		t.Fatal("未提交候选被发布", found, err)
	}
	beforeFail = false
	if result, err := s.ApplyCommand(2, 1, enroll); err != nil || result.Code != meta.CodeApplied {
		t.Fatal(result, err)
	}
	forbidRead = true
	candidate, found, err := s.ReadBootstrapCandidate("node-d")
	if err != nil || !found || candidate.Node.UID != "node-d" || candidate.Meta.AppliedPosition.Index != 2 || candidate.Meta.BootstrapDigest != genesis.Genesis.BootstrapDigest || candidate.Attributes.Attributes.Roles != meta.NodeRoleData {
		t.Fatal("已提交候选没有纯内存来源", candidate, found, err)
	}
	candidate.Node.UID = "changed"
	candidate.Attributes.Attributes.NodeUID = "changed"
	again, found, err := s.ReadBootstrapCandidate("node-d")
	if err != nil || !found || again.Node.UID != "node-d" || again.Attributes.Attributes.NodeUID != "node-d" {
		t.Fatal("读者篡改共享候选", again, found, err)
	}
	if _, _, err := s.Query(Query{Kind: QueryNodeBootstrap, NodeUID: "node-d"}); err == nil {
		t.Fatal("原生查询故障未生效，不能证明候选无I/O")
	}
	forbidRead = false
	for _, uid := range []meta.NodeUID{id.NodeUID, "unknown"} {
		if _, found, err := s.ReadBootstrapCandidate(uid); err != nil || found {
			t.Fatal("固定Meta或未知节点被当作动态候选", uid, found, err)
		}
	}
	afterFail = true
	if _, err := s.ApplyCommand(3, 1, enrollmentStoreCommand("candidate-enroll-e", "node-e")); err == nil {
		t.Fatal("提交后故障未生效")
	}
	if candidate, found, err := s.ReadBootstrapCandidate("node-e"); err != nil || !found || candidate.Meta.AppliedPosition.Index != 3 {
		t.Fatal("真实提交事实因结果错误丢失", candidate, found, err)
	}
	afterFail = false
	if err := s.Advance(4, 1, nil); err != nil {
		t.Fatal(err)
	}
	if candidate, found, err := s.ReadBootstrapCandidate("node-d"); err != nil || !found || candidate.Meta.AppliedPosition.Index != 4 {
		t.Fatal("候选来源位置未随真实applied更新", candidate, found, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ReadBootstrapCandidate("node-d"); err == nil {
		t.Fatal("已关闭状态仍发布候选")
	}
}
