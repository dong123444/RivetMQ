package metastore

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func TestActiveServiceBudgetCountAndExactBytes(t *testing.T) {
	entry := func(epoch uint64, data bool) activeServiceEntry {
		return activeServiceEntry{ID: meta.ServiceInstanceID{NodeUID: "node-a", BootID: [16]byte{1}, ServiceEpoch: epoch}, Bytes: 1, HasData: data, Digest: [32]byte{1}}
	}
	entries := make([]activeServiceEntry, activeServiceLimit)
	for i := range entries {
		entries[i] = entry(uint64(i+1), i < ordinaryServiceLimit)
	}
	if err := activeServiceBudget(entries); err != nil {
		t.Fatal(err)
	}
	entries[ordinaryServiceLimit].HasData = true
	if err := activeServiceBudget(entries); !errors.Is(err, errActiveServiceBudget) {
		t.Fatal("普通实例进入控制余量", err)
	}
	entries[ordinaryServiceLimit].HasData = false
	if err := activeServiceBudget(append(entries, entry(4097, false))); !errors.Is(err, errActiveServiceBudget) {
		t.Fatal("活动总数超过硬上限", err)
	}
	full := []activeServiceEntry{entry(1, true), entry(2, false)}
	dataCost, err := activeServiceEntryCharge(full[0])
	if err != nil {
		t.Fatal(err)
	}
	controlCost, err := activeServiceEntryCharge(full[1])
	if err != nil {
		t.Fatal(err)
	}
	full[0].Reserved = uint32(ordinaryServiceByteLimit - dataCost)
	full[1].Bytes += uint32(activeServiceByteLimit - ordinaryServiceByteLimit - controlCost)
	if err := activeServiceBudget(full); err != nil {
		t.Fatal("精确上限应接纳", err)
	}
	full[0].Reserved--
	full[0].Bytes++
	if err := activeServiceBudget(full); err != nil {
		t.Fatal("占用既有收敛预留不应增加最终预算", err)
	}
	full[1].Bytes++
	if err := activeServiceBudget(full); !errors.Is(err, errActiveServiceBudget) {
		t.Fatal("总字节超过硬上限", err)
	}
	full[1].Bytes -= 2
	full[0].Bytes++
	if err := activeServiceBudget(full); !errors.Is(err, errActiveServiceBudget) {
		t.Fatal("普通字节进入控制余量", err)
	}
}

func TestActiveServiceClaimBeyond4096ClosedBoots(t *testing.T) {
	if testing.Short() {
		t.Skip("长历史测试提交4098个真实签名代次")
	}
	store, index, node := serviceSessionStoreFixture(t)
	var previousBoot [16]byte
	var first meta.ServiceInstanceID
	for epoch := uint64(1); epoch <= 4098; epoch++ {
		var boot [16]byte
		binary.BigEndian.PutUint64(boot[:8], epoch)
		action := meta.ActionID(fmt.Sprintf("active-claim-%d", epoch))
		input, admin, priv := serviceSessionStoreStart(node, action, epoch-1, 0, 81)
		input.ExpectedBootID, input.Start.Identity.BootID, input.Receipt.BootID = previousBoot, boot, boot
		input.Start.Nonce, input.Receipt.Nonce = boot, boot
		input.Start.Signature = ed25519.Sign(priv, meta.ServiceStartSigningBytes("cluster", "meta", *admin, input))
		command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: admin, BeginServiceTakeover: &input}
		index++
		result, err := store.ApplyCommand(index, 1, command)
		if err != nil || result.Code != meta.CodeApplied || result.Revision != epoch {
			t.Fatalf("第%d代真实接管失败 %+v %v %v", epoch, result, err, errors.Unwrap(err))
		}
		claim := meta.ServiceClaim{ClusterUID: "cluster", MetaGroupUID: "meta", Instance: meta.ServiceInstanceID{NodeUID: node.UID, ServiceEpoch: epoch, BootID: boot}, PublicKey: input.Start.PublicKey, ActionID: action, Position: result.AppliedPosition}
		if epoch == 1 {
			first = claim.Instance
		}
		register := meta.RegisterServiceInput{Claim: claim, Instance: claim.Instance, PublicKey: claim.PublicKey, ProofNonce: boot}
		register.ProofSignature = ed25519.Sign(priv, meta.ServiceRegistrationSigningBytes("cluster", register))
		registerAdmin := meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("active-register-%d", epoch)), Principal: "operator", Reason: "验证长历史后的服务登记"}
		index++
		result, err = store.ApplyCommand(index, 1, meta.Command{Kind: meta.CmdRegisterService, ClusterUID: "cluster", MetaGroupUID: "meta", Admin: &registerAdmin, RegisterService: &register})
		if err != nil || result.Code != meta.CodeApplied {
			t.Fatalf("第%d代真实登记失败 %+v %v %v", epoch, result, err, errors.Unwrap(err))
		}
		previousBoot = boot
	}
	if err := store.ValidateRecovery(); err != nil {
		t.Fatalf("全量恢复检查拒绝合法长历史 %v %v", err, errors.Unwrap(err))
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		index, err := readActiveServices(tx)
		if err != nil {
			return err
		}
		if len(index) != 1 || index[0].ID.ServiceEpoch != 4098 || index[0].HasData {
			return errors.New("活动索引未释放所有已完成空根")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, value, err := store.Query(Query{Kind: QueryServiceRetirement, Instance: first})
	if err != nil || !value.Found || value.ServiceRetirement == nil || value.ServiceRetirement.Progress.CompletedAt == (queue.Position{}) || value.ServiceRetirement.Stopped {
		t.Fatal("原接管与旧退役事实不可查", value, err)
	}
	page, err := store.ReadServiceHistory(context.Background(), nil, 256)
	if err != nil || len(page.Records) != 256 || page.Records[0].ID != first || page.Next == nil {
		t.Fatal("分页未返回原始历史", len(page.Records), err)
	}
}
