package metastore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

const (
	activeServiceLimit           = 4096
	activeServiceByteLimit       = 8 << 20
	ordinaryServiceLimit         = 3072
	ordinaryServiceByteLimit     = 6 << 20
	activeServiceIndexValueBytes = 4 + 4 + 1 + 32
)

var errActiveServiceBudget = errors.New("活动服务闭包预算超限")
var bucketServiceActive = []byte("service_active_v1")

// 索引只保存活动闭包摘要和字节账。原claim、grant、回执和退休证明各自保存在权威行。
type activeServiceEntry struct {
	ID       meta.ServiceInstanceID
	Bytes    uint32
	Reserved uint32
	HasData  bool
	Digest   [32]byte
}

type activeServiceClosure struct {
	Ledger     meta.ServiceDataLedger
	Service    *meta.ServiceInstanceRecord     `json:",omitempty"`
	Grant      *meta.ServiceDataGrant          `json:",omitempty"`
	Retirement *[32]byte                       `json:",omitempty"`
	Progress   *meta.ServiceRetirementProgress `json:",omitempty"`
	Proofs     []activeRetirementProofRef      `json:",omitempty"`
	Pending    []activeEnforcementRef          `json:",omitempty"`
}

type activeRetirementProofRef struct {
	Index    uint32
	Position queue.Position
	Digest   [32]byte
}

type activeEnforcementRef struct {
	ActionID       meta.ActionID
	CommitPosition queue.Position
	RequiredUse    uint8
	GrantSetDigest [32]byte
}

func maxActiveDigest() [32]byte {
	var digest [32]byte
	for i := range digest {
		digest[i] = 255
	}
	return digest
}

func activeServiceEntryCharge(e activeServiceEntry) (uint64, error) {
	if err := e.ID.Validate(); err != nil {
		return 0, err
	}
	return uint64(activeServiceIndexValueBytes+len(serviceKey(e.ID))) + uint64(e.Bytes) + uint64(e.Reserved), nil
}

func encodeActiveServiceEntry(e activeServiceEntry) [activeServiceIndexValueBytes]byte {
	var data [activeServiceIndexValueBytes]byte
	binary.BigEndian.PutUint32(data[:4], e.Bytes)
	binary.BigEndian.PutUint32(data[4:8], e.Reserved)
	if e.HasData {
		data[8] = 1
	}
	copy(data[9:], e.Digest[:])
	return data
}

func activeServiceBudget(entries []activeServiceEntry) error {
	var total, ordinary uint64
	ordinaryCount := 0
	for _, entry := range entries {
		n, err := activeServiceEntryCharge(entry)
		if err != nil {
			return err
		}
		total += n
		if entry.HasData {
			ordinary += n
			ordinaryCount++
		}
	}
	if len(entries) > activeServiceLimit || total > activeServiceByteLimit || ordinaryCount > ordinaryServiceLimit || ordinary > ordinaryServiceByteLimit {
		return errActiveServiceBudget
	}
	return nil
}

func readActiveServices(tx *bolt.Tx) ([]activeServiceEntry, error) {
	entries := make([]activeServiceEntry, 0)
	if err := tx.Bucket(bucketServiceActive).ForEach(func(k, raw []byte) error {
		id, err := serviceKeyFromBytes(k)
		if len(entries) == activeServiceLimit || len(raw) != activeServiceIndexValueBytes || err != nil || raw[8] > 1 {
			return errors.New("ActiveServiceIndex 键或记录无效")
		}
		e := activeServiceEntry{ID: id, Bytes: binary.BigEndian.Uint32(raw[:4]), Reserved: binary.BigEndian.Uint32(raw[4:8]), HasData: raw[8] == 1}
		copy(e.Digest[:], raw[9:])
		if e.Bytes == 0 || e.Digest == ([32]byte{}) {
			return errors.New("ActiveServiceIndex 缺少原始闭包或字节数")
		}
		entries = append(entries, e)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := activeServiceBudget(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func activeServiceRecords(tx *bolt.Tx) ([]meta.ServiceInstanceRecord, error) {
	entries, err := readActiveServices(tx)
	if err != nil {
		return nil, err
	}
	out := make([]meta.ServiceInstanceRecord, 0, len(entries))
	for _, entry := range entries {
		var record meta.ServiceInstanceRecord
		found, err := readStateValue(tx.Bucket(bucketServices), serviceKey(entry.ID), &record)
		if err != nil {
			return nil, err
		}
		if found {
			if record.ID != entry.ID || record.Validate() != nil {
				return nil, errors.New("活动服务登记与原记录不匹配")
			}
			if record.Stop == nil {
				out = append(out, record)
			}
		}
	}
	return out, nil
}

func activeEnforcementReferences(tx *bolt.Tx, updates []meta.EnforcementRecord) (map[meta.ServiceInstanceID][]activeEnforcementRef, error) {
	before, err := pendingEnforcements(tx)
	if err != nil {
		return nil, err
	}
	workflows := make(map[meta.ActionID]meta.EnforcementRecord, len(before)+len(updates))
	for _, r := range before {
		workflows[r.ActionID] = r
	}
	for _, r := range updates {
		workflows[r.ActionID] = r
	}
	byID := make(map[meta.ServiceInstanceID][]activeEnforcementRef)
	for _, r := range workflows {
		for _, target := range r.Targets {
			if target.InstallationComplete() {
				continue
			}
			ref := activeEnforcementRef{ActionID: r.ActionID, CommitPosition: r.CommitPosition, RequiredUse: target.RequiredUse, GrantSetDigest: target.GrantSetDigest}
			byID[target.Instance] = append(byID[target.Instance], ref)
		}
	}
	for _, refs := range byID {
		sort.Slice(refs, func(i, j int) bool { return refs[i].ActionID < refs[j].ActionID })
	}
	return byID, nil
}

func activeServiceAffected(batch meta.MutationBatch) map[meta.ServiceInstanceID]struct{} {
	ids := make(map[meta.ServiceInstanceID]struct{})
	for _, update := range batch.ServiceSessionWrites {
		ids[update.Instance] = struct{}{}
	}
	for _, update := range batch.ServiceWrites {
		ids[update.ID] = struct{}{}
	}
	if w := batch.ServiceLifecycle; w != nil {
		for _, l := range w.Ledgers {
			ids[l.Claim.Instance] = struct{}{}
		}
	}
	if w := batch.ServiceRetirement; w != nil {
		ids[w.Evidence.Control.Subject.Instance] = struct{}{}
	}
	for _, r := range batch.EnforcementWrites {
		for _, target := range r.Targets {
			ids[target.Instance] = struct{}{}
		}
	}
	return ids
}

// 相关写集先由 reducer 预检，再从相同事务原行独立构建提交索引。
func prepareActiveServiceMutation(view *boltReadView, batch meta.MutationBatch) ([]activeServiceEntry, error) {
	before, err := readActiveServices(view.tx)
	if err != nil {
		return nil, err
	}
	ids := activeServiceAffected(batch)
	byID := make(map[meta.ServiceInstanceID]activeServiceEntry, len(before)+len(ids))
	for _, e := range before {
		byID[e.ID] = e
	}
	refs, err := activeEnforcementReferences(view.tx, batch.EnforcementWrites)
	if err != nil {
		return nil, err
	}
	for id := range ids {
		entry, err := buildActiveServiceEntry(view, batch, id, refs[id])
		if err != nil {
			return nil, err
		}
		if entry == nil {
			delete(byID, id)
		} else {
			byID[id] = *entry
		}
	}
	entries := make([]activeServiceEntry, 0, len(byID))
	for _, e := range byID {
		entries = append(entries, e)
	}
	if err := activeServiceBudget(entries); err != nil {
		return nil, err
	}
	return entries, view.Error()
}

func activeServiceLedger(view *boltReadView, w *meta.ServiceLifecycleMutation, id meta.ServiceInstanceID) (meta.ServiceDataLedger, bool) {
	if w != nil {
		for _, l := range w.Ledgers {
			if l.Claim.Instance == id {
				return l, true
			}
		}
	}
	return view.ServiceGrantLedger(id)
}

func buildActiveServiceEntry(v *boltReadView, batch meta.MutationBatch, id meta.ServiceInstanceID, refs []activeEnforcementRef) (*activeServiceEntry, error) {
	head, _ := v.ServiceSession(id.NodeUID)
	for _, s := range batch.ServiceSessionWrites {
		if s.NodeUID == id.NodeUID {
			head = s
		}
	}
	service, registered := v.ServiceInstance(id)
	for _, s := range batch.ServiceWrites {
		if s.ID == id {
			service, registered = s, true
		}
	}
	record, frozen := v.ServiceRetirement(id)
	if w := batch.ServiceLifecycle; w != nil && w.Retirement != nil && w.Retirement.Subject.Instance == id {
		record, frozen = *w.Retirement, true
	}
	progress, _ := v.ServiceRetirementProgress(id)
	if frozen && len(record.Targets) == 0 {
		progress.CompletedAt = record.Successor.Position
	}
	proof := batch.ServiceRetirement
	if proof != nil && proof.Evidence.Control.Subject.Instance == id {
		progress = proof.Progress
	} else {
		proof = nil
	}
	stopped := registered && service.Stop != nil
	isServingHead := head.Instance == id && !stopped
	if !isServingHead && len(refs) == 0 && (stopped || progress.CompletedAt.Index != 0) {
		return nil, v.Error()
	}

	l, found := activeServiceLedger(v, batch.ServiceLifecycle, id)
	if !found || l.Claim.Instance != id || l.Validate() != nil || head.Instance == (meta.ServiceInstanceID{}) || l.Claim.Position.Index > head.ClaimPosition.Index ||
		head.Instance != id && !frozen || head.Instance == id && frozen || frozen && (record.Subject != l.Claim || record.Successor != l.FrozenBy) {
		return nil, errors.Join(v.Error(), errors.New("活动服务缺少原始声明、账本或准确冻结闭包"))
	}
	p := activeServiceClosure{Ledger: l, Pending: refs}
	if !registered && !frozen && len(l.Targets) == 0 && len(refs) == 0 {
		// 恢复区空根只需原始认证账本摘要和Meta定位。在可变长scope和Action时仍可界定尺寸。
		var material [44]byte
		copy(material[:32], l.Digest[:])
		binary.BigEndian.PutUint64(material[32:40], l.Claim.Position.Index)
		binary.BigEndian.PutUint32(material[40:], l.Claim.Position.Ordinal)
		return &activeServiceEntry{ID: id, Bytes: uint32(len(material)), Digest: sha256.Sum256(material[:])}, v.Error()
	}
	if registered {
		p.Service = &service
	}
	if l.Latest.ActionID != "" {
		g, exists := v.ServiceDataGrant(l.Latest.ActionID)
		if w := batch.ServiceLifecycle; w != nil && w.Grant != nil && w.Grant.ActionID == l.Latest.ActionID {
			g, exists = *w.Grant, true
		}
		if !exists || g.Validate() != nil || g.Claim != l.Claim || g.Digest != l.Latest.Digest || g.Position != l.Latest.Position {
			return nil, errors.Join(v.Error(), errors.New("活动账本缺最新授权原记录"))
		}
		p.Grant = &g
	}
	if frozen {
		p.Retirement = &record.Digest
		p.Progress = &progress
		for i := range record.Targets {
			if proof != nil && int(proof.TargetIndex) == i {
				raw, err := marshalState(*proof)
				if err != nil {
					return nil, err
				}
				p.Proofs = append(p.Proofs, activeRetirementProofRef{Index: uint32(i), Position: proof.Position, Digest: sha256.Sum256(raw)})
				continue
			}
			ref, err := persistedActiveProofRef(v, id, uint32(i))
			if err != nil {
				return nil, err
			}
			if ref != nil {
				p.Proofs = append(p.Proofs, *ref)
			}
		}
		if len(p.Proofs) != int(progress.Proven) {
			return nil, errors.New("活动闭包未包含准确的退休证据槽")
		}
	}
	raw, err := marshalState(p)
	if err != nil {
		return nil, err
	}
	reserve, err := activeServiceClosureReserve(p, len(raw))
	if err != nil {
		return nil, err
	}
	return &activeServiceEntry{ID: id, Bytes: uint32(len(raw)), Reserved: reserve, HasData: len(l.Targets) != 0, Digest: sha256.Sum256(raw)}, v.Error()
}

func persistedActiveProofRef(v *boltReadView, id meta.ServiceInstanceID, index uint32) (*activeRetirementProofRef, error) {
	raw := v.tx.Bucket(bucketServiceRetirementProofs).Get(retirementProofKey(id, index))
	if raw == nil {
		return nil, nil
	}
	var row meta.ServiceRetirementWrite
	if len(raw) > 32<<10 || decodeState(raw, &row) != nil || row.TargetIndex != index || row.Evidence.Control.Subject.Instance != id {
		return nil, errors.New("活动闭包缺少有效的退休证据行")
	}
	return &activeRetirementProofRef{Index: index, Position: row.Position, Digest: sha256.Sum256(raw)}, nil
}

// 用可编码的最大定位与摘要预留同一闭包的证明空间。证明原文独立归档，活动中只需准确定位、摘要及已证明计数。
// 预留在发出DATA授权时扣除，目标观察、冻结或记录部分回执都不能耗尽最后一个目标需要的空间。
func activeServiceClosureReserve(p activeServiceClosure, encoded int) (uint32, error) {
	n := len(p.Ledger.Targets)
	if n == 0 {
		return 0, nil
	}
	at := queue.Position{Index: ^uint64(0)}
	digest := maxActiveDigest()
	p.Ledger.FrozenBy = p.Ledger.Claim
	p.Ledger.FrozenBy.Position, p.Ledger.FrozenBy.Instance.ServiceEpoch = at, ^uint64(0)
	p.Ledger.FrozenBy.ActionID = meta.ActionID(strings.Repeat("&", 128))
	p.Ledger.FrozenBy.PublicKey = digest
	for i := range p.Ledger.FrozenBy.Instance.BootID {
		p.Ledger.FrozenBy.Instance.BootID[i] = 255
	}
	p.Ledger.Digest = digest
	p.Ledger.ObservedPositions = make([]queue.Position, n)
	p.Retirement = &digest
	p.Progress = &meta.ServiceRetirementProgress{Proven: uint32(n), CompletedAt: at}
	p.Proofs = make([]activeRetirementProofRef, n)
	for i := 0; i < n; i++ {
		p.Ledger.ObservedPositions[i] = at
		p.Proofs[i] = activeRetirementProofRef{Index: uint32(i), Position: at, Digest: digest}
	}
	worst, err := marshalState(p)
	return uint32(max(0, len(worst)-encoded)), err
}

func (v *boltReadView) CheckActiveServiceBudget(batch meta.MutationBatch) (bool, error) {
	if len(activeServiceAffected(batch)) == 0 {
		return true, nil
	}
	_, err := prepareActiveServiceMutation(v, batch)
	if errors.Is(err, errActiveServiceBudget) {
		return false, nil
	}
	return err == nil, err
}

func writeActiveServiceMutation(tx *bolt.Tx, entries []activeServiceEntry) error {
	b := tx.Bucket(bucketServiceActive)
	current := make(map[string]bool, len(entries))
	for _, e := range entries {
		key := serviceKey(e.ID)
		current[string(key)] = true
		raw := encodeActiveServiceEntry(e)
		if !bytes.Equal(b.Get(key), raw[:]) {
			if err := b.Put(key, raw[:]); err != nil {
				return err
			}
		}
	}
	var stale [][]byte
	if err := b.ForEach(func(k, _ []byte) error {
		if !current[string(k)] {
			stale = append(stale, bytes.Clone(k))
		}
		return nil
	}); err != nil {
		return err
	}
	for _, k := range stale {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (p validationProgress) validateServiceActiveIndex(tx *bolt.Tx, logical meta.StateMeta) error {
	rows, err := readActiveServices(tx)
	if err != nil {
		return err
	}
	expected := make(map[meta.ServiceInstanceID]activeServiceEntry, len(rows))
	for _, row := range rows {
		expected[row.ID] = row
	}
	refs, err := activeEnforcementReferences(tx, nil)
	if err != nil {
		return err
	}
	v := &boltReadView{tx: tx, meta: logical}
	// 恢复只逐行读取历史，内存跟随有界活动集而不是历史总量。
	if err := p.forEach(tx.Bucket(bucketServiceLedgers), func(k, _ []byte) error {
		id, err := serviceKeyFromBytes(k)
		if err != nil {
			return err
		}
		entry, err := buildActiveServiceEntry(v, meta.MutationBatch{}, id, refs[id])
		if err != nil {
			return err
		}
		row, exists := expected[id]
		if (entry != nil) != exists || entry != nil && *entry != row {
			return fmt.Errorf("活动索引与原生声明、闭包或未完成引用不一致: %s/%d", id.NodeUID, id.ServiceEpoch)
		}
		delete(expected, id)
		delete(refs, id)
		return nil
	}); err != nil {
		return err
	}
	if len(expected)+len(refs) != 0 {
		return errors.New("存在未绑定原始账本的活动索引或工作")
	}
	return v.Error()
}
