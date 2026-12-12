package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func securityBuckets() [][]byte {
	return [][]byte{bucketSecurity, bucketCredentials, bucketRoles, bucketEpochs, bucketServices, bucketEnforcements, bucketPolicyRollouts}
}
func epochKey(n uint64) []byte { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); return b[:] }
func canonicalSecurity(view *boltReadView) (meta.SecurityState, []meta.CredentialRecord, []meta.RoleRecord, error) {
	s, ok := view.Security()
	if view.Error() != nil {
		return s, nil, nil, view.Error()
	}
	if !ok {
		return s, nil, nil, nil
	}
	cs, err := view.Credentials()
	if err != nil {
		return s, nil, nil, err
	}
	rs, err := view.Roles()
	if err != nil {
		return s, nil, nil, err
	}
	digest, err := meta.SecurityContentDigest(cs, rs)
	if err != nil {
		return s, nil, nil, err
	}
	if digest != s.Digest {
		return s, nil, nil, errors.New("security 内容摘要不匹配")
	}
	if _, found := view.Epoch(s.Epoch); !found || view.Error() != nil {
		if view.Error() != nil {
			return s, nil, nil, view.Error()
		}
		return s, nil, nil, errors.New("当前 epoch 记录缺失")
	}
	return s, cs, rs, nil
}

func (v *boltReadView) Security() (meta.SecurityState, bool) {
	var x meta.SecurityState
	ok, e := readStateValue(v.tx.Bucket(bucketSecurity), stateHeaderKey, &x)
	if e != nil {
		v.setError(e)
	}
	if ok {
		if x.Validate() != nil {
			v.setError(errors.New("Security 对象无效"))
		}
		if x.Initialized {
			if err := validateSecurityDigestRead(v); err != nil {
				v.setError(err)
			}
		}
	}
	return x, ok
}
func validateSecurityDigestRead(v *boltReadView) error {
	cs, e := readCredentials(v.tx)
	if e != nil {
		return e
	}
	rs, e := readRoles(v.tx)
	if e != nil {
		return e
	}
	d, e := meta.SecurityContentDigest(cs, rs)
	if e != nil {
		return e
	}
	var s meta.SecurityState
	ok, e := readStateValue(v.tx.Bucket(bucketSecurity), stateHeaderKey, &s)
	if e != nil {
		return e
	}
	if !ok || d != s.Digest {
		return errors.New("Security digest 与完整对象不一致")
	}
	return nil
}
func (v *boltReadView) Credential(id meta.KeyID) (meta.CredentialRecord, bool) {
	var x meta.CredentialRecord
	ok, e := readStateValue(v.tx.Bucket(bucketCredentials), []byte(id), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.ID != id || x.Validate() != nil) {
		v.setError(errors.New("Credential key 或内容无效"))
		return meta.CredentialRecord{}, false
	}
	return x.Clone(), ok
}
func (v *boltReadView) Credentials() ([]meta.CredentialRecord, error) {
	x, e := readCredentials(v.tx)
	if e != nil {
		v.setError(e)
	}
	return x, e
}
func (v *boltReadView) Role(id meta.RoleID) (meta.RoleRecord, bool) {
	var x meta.RoleRecord
	ok, e := readStateValue(v.tx.Bucket(bucketRoles), []byte(id), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.ID != id || x.Validate() != nil) {
		v.setError(errors.New("Role key 或内容无效"))
		return meta.RoleRecord{}, false
	}
	return x.Clone(), ok
}
func (v *boltReadView) Roles() ([]meta.RoleRecord, error) {
	x, e := readRoles(v.tx)
	if e != nil {
		v.setError(e)
	}
	return x, e
}
func (v *boltReadView) Epoch(n uint64) (meta.EpochRecord, bool) {
	var x meta.EpochRecord
	ok, e := readStateValue(v.tx.Bucket(bucketEpochs), epochKey(n), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.Epoch != n || x.Validate() != nil) {
		v.setError(errors.New("Epoch key 或内容无效"))
		return meta.EpochRecord{}, false
	}
	return x, ok
}
func readCredentials(tx *bolt.Tx) ([]meta.CredentialRecord, error) {
	b := tx.Bucket(bucketCredentials)
	if b == nil {
		return nil, errors.New("credentials bucket 缺失")
	}
	out := make([]meta.CredentialRecord, 0)
	var budget uint64
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if len(out) >= 1024 || len(v) > 1<<20 || budget+uint64(len(v)) > 8<<20 {
			return nil, errors.New("Credential 数量或编码总量超限")
		}
		budget += uint64(len(v))
		var x meta.CredentialRecord
		if e := decodeState(v, &x); e != nil {
			return nil, e
		}
		if !bytes.Equal(k, []byte(x.ID)) || x.Validate() != nil {
			return nil, errors.New("Credential key 或对象无效")
		}
		out = append(out, x.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
func readRoles(tx *bolt.Tx) ([]meta.RoleRecord, error) {
	b := tx.Bucket(bucketRoles)
	if b == nil {
		return nil, errors.New("roles bucket 缺失")
	}
	out := make([]meta.RoleRecord, 0)
	var budget uint64
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if len(out) >= 128 || len(v) > 1<<20 || budget+uint64(len(v)) > 8<<20 {
			return nil, errors.New("Role 数量或编码总量超限")
		}
		budget += uint64(len(v))
		var x meta.RoleRecord
		if e := decodeState(v, &x); e != nil {
			return nil, e
		}
		if !bytes.Equal(k, []byte(x.ID)) || x.Validate() != nil {
			return nil, errors.New("Role key 或对象无效")
		}
		out = append(out, x.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func validateSecurityStorage(tx *bolt.Tx, logical meta.StateMeta) error {
	return validationProgress(nil).validateSecurityStorage(tx, logical)
}

func (p validationProgress) validateSecurityStorage(tx *bolt.Tx, logical meta.StateMeta) error {
	var sec meta.SecurityState
	found, err := readStateValue(tx.Bucket(bucketSecurity), stateHeaderKey, &sec)
	if err != nil {
		return err
	}
	if found {
		if err := sec.Validate(); err != nil {
			return err
		}
	}
	cs, err := readCredentials(tx)
	if err != nil {
		return err
	}
	rs, err := readRoles(tx)
	if err != nil {
		return err
	}
	roles := make(map[meta.RoleID]bool, len(rs))
	for _, r := range rs {
		roles[r.ID] = true
	}
	for _, c := range cs {
		for _, rid := range c.Roles {
			if !roles[rid] {
				return fmt.Errorf("Credential %s 引用了缺失 Role", c.ID)
			}
		}
	}
	epochs := tx.Bucket(bucketEpochs)
	if epochs == nil {
		return errors.New("epochs bucket 缺失")
	}
	count := uint64(0)
	var last meta.EpochRecord
	epochsByNumber := make(map[uint64]meta.EpochRecord)
	cur := epochs.Cursor()
	for k, v := cur.First(); k != nil; k, v = cur.Next() {
		if len(k) != 8 {
			return errors.New("epoch key 长度无效")
		}
		n := binary.BigEndian.Uint64(k)
		var e meta.EpochRecord
		if err := decodeState(v, &e); err != nil {
			return err
		}
		if n != count+1 || e.Epoch != n || e.Validate() != nil || e.Position.Index > logical.AppliedPosition.Index || count > 0 && e.Position.Index <= last.Position.Index {
			return errors.New("epoch history 缺口、回退或位置非法")
		}
		count = n
		last = e
		epochsByNumber[n] = e
		p.completed()
	}
	if sec.Initialized {
		if count != sec.Epoch || last.Digest != sec.Digest {
			return errors.New("security 当前摘要与完整 epoch history 不一致")
		}
		d, e := meta.SecurityContentDigest(cs, rs)
		if e != nil {
			return e
		}
		if d != sec.Digest {
			return errors.New("security digest 与完整 credential/role 不匹配")
		}
		for _, c := range cs {
			if c.SecurityEpoch > sec.Epoch {
				return errors.New("Credential epoch 超过当前 Security epoch")
			}
		}
	} else if found || count != 0 || len(cs) != 0 || len(rs) != 0 {
		return errors.New("未初始化 Security 存在派生记录")
	}
	services := tx.Bucket(bucketServices)
	if err := p.forEach(services, func(key, raw []byte) error {
		var s meta.ServiceInstanceRecord
		if len(raw) > 1<<20 || decodeState(raw, &s) != nil || s.Validate() != nil || !bytes.Equal(key, serviceKey(s.ID)) || s.ClusterUID != logical.ClusterUID || s.RegisteredPosition.Index > logical.AppliedPosition.Index {
			return errors.New("Service cluster 或注册位置无效")
		}
		for _, install := range []*meta.ServiceInstallReceipt{s.ManagementInstall, s.DataInstall} {
			if install == nil {
				continue
			}
			if install.ReadIndex > logical.AppliedPosition.Index || install.AppliedIndex > logical.AppliedPosition.Index || install.CommitIndex > logical.AppliedPosition.Index {
				return errors.New("Service latest Install 超过当前 applied index")
			}
			epoch, ok := epochsByNumber[install.SecurityEpoch]
			if !ok || epoch.Digest != install.SecurityDigest || epoch.Position.Index > install.ReadIndex {
				return errors.New("Service latest Install 与持久 epoch history 不匹配")
			}
		}
		if s.Stop != nil && (s.Stop.ReadIndex > logical.AppliedPosition.Index || s.Stop.ReadIndex < s.RegisteredPosition.Index) {
			return errors.New("Service Stop receipt 位置不在登记与当前 applied 范围内")
		}
		return nil
	}); err != nil {
		return err
	}
	allE := tx.Bucket(bucketEnforcements)
	if allE == nil {
		return errors.New("enforcements bucket 缺失")
	}
	ec := allE.Cursor()
	retirements := &boltReadView{tx: tx, meta: logical}
	for k, v := ec.First(); k != nil; k, v = ec.Next() {
		var r meta.EnforcementRecord
		if err := decodeState(v, &r); err != nil {
			return err
		}
		if string(k) != string(r.ActionID) || r.Validate() != nil || r.CommitPosition.Index > logical.AppliedPosition.Index {
			return errors.New("Enforcement key/记录/位置无效")
		}
		origin, e := enforcementOriginAudit(tx, logical, r)
		if e != nil {
			return e
		}
		if origin.Position != r.CommitPosition || origin.AfterSecurity == nil || origin.AfterSecurity.Epoch != r.SecurityEpoch || origin.AfterSecurity.Digest != r.SecurityDigest {
			return errors.New("Enforcement 与原始提交 Audit/Security 不一致")
		}
		initial := origin.AfterEnforcement
		if initial == nil {
			for i := range origin.AfterEnforcements {
				if origin.AfterEnforcements[i].ActionID == r.ActionID {
					initial = &origin.AfterEnforcements[i]
					break
				}
			}
		}
		if initial == nil || initial.ActionID != r.ActionID || initial.Revision != 1 || initial.SecurityEpoch != r.SecurityEpoch || initial.SecurityDigest != r.SecurityDigest || initial.CommitPosition != r.CommitPosition || len(initial.Targets) != len(r.Targets) {
			return errors.New("Enforcement 原始 typed audit 缺失或 header 不一致")
		}
		for i := range r.Targets {
			if initial.Targets[i].Instance != r.Targets[i].Instance || initial.Targets[i].RequiredUse != r.Targets[i].RequiredUse || initial.Targets[i].GrantSetDigest != r.Targets[i].GrantSetDigest {
				return errors.New("Enforcement 历史 target 身份与原始审计不一致")
			}
		}
		for _, target := range r.Targets {
			var s meta.ServiceInstanceRecord
			found, err := readStateValue(services, serviceKey(target.Instance), &s)
			if err != nil || !found || s.RegisteredPosition.Index > r.CommitPosition.Index {
				return errors.New("Enforcement target 不存在于冻结时的实例注册集")
			}
			ledger, err := serviceLedgerBefore(tx, logical, target.Instance, r.CommitPosition)
			if err != nil {
				return err
			}
			required := uint8(meta.AuthorityManagement)
			if len(ledger.Targets) > 0 {
				required |= uint8(meta.AuthorityData)
			}
			if target.RequiredUse != required || target.GrantSetDigest != ledger.Digest {
				return errors.New("Enforcement用途或授权集合摘要未绑定原始冻结时刻")
			}
			if target.Stopped != nil {
				if s.Stop == nil || !reflect.DeepEqual(target.Stopped, s.Stop) || target.Stopped.ClusterUID != logical.ClusterUID || target.Stopped.Instance != s.ID || target.Stopped.PublicKey != s.PublicKey || target.Stopped.ReadIndex < s.RegisteredPosition.Index || target.Stopped.ReadIndex > logical.AppliedPosition.Index {
					return errors.New("Enforcement Stop receipt 与唯一 Service.Stop 不一致")
				}
			}
			if f := target.Fenced; f != nil {
				original, found := retirements.ServiceRetirement(target.Instance)
				progress, complete := retirements.ServiceRetirementProgress(target.Instance)
				if !found || !complete || original.Digest != f.Digest || progress.CompletedAt != f.Position || f.Position.Compare(r.CommitPosition) <= 0 || retirements.Error() != nil {
					return errors.Join(retirements.Error(), errors.New("Enforcement 退休引用缺少完整原始证明"))
				}
			}
			for _, receipt := range target.InstalledByUse {
				historical := receipt
				latest := s.Installation(receipt.Use)
				epoch, ok := epochsByNumber[historical.SecurityEpoch]
				if latest == nil || !ok || epoch.Digest != historical.SecurityDigest || epoch.Position.Index > historical.ReadIndex || historical.ClusterUID != logical.ClusterUID || historical.Instance != s.ID || historical.PublicKey != s.PublicKey || historical.ReadIndex < s.RegisteredPosition.Index || historical.ReadIndex > logical.AppliedPosition.Index || historical.AppliedIndex > logical.AppliedPosition.Index || historical.CommitIndex > logical.AppliedPosition.Index || historical.ReadIndex > latest.ReadIndex {
					return errors.New("Enforcement Install receipt 缺少匹配且有效的 Service latest Install")
				}
			}
		}
	}
	allP := tx.Bucket(bucketPolicyRollouts)
	if allP == nil {
		return errors.New("policy_rollouts bucket 缺失")
	}
	pc := allP.Cursor()
	for k, v := pc.First(); k != nil; k, v = pc.Next() {
		var r meta.PolicyRolloutRecord
		if err := decodeState(v, &r); err != nil {
			return err
		}
		if string(k) != string(r.ActionID) || r.Validate() != nil || r.CommitPosition.Index > logical.AppliedPosition.Index {
			return errors.New("PolicyRollout key/记录/位置无效")
		}
		origin, e := policyOriginAudit(tx, logical, r)
		if e != nil {
			return e
		}
		if origin.Position != r.CommitPosition || origin.AfterPolicyRollout == nil || origin.AfterPolicyRollout.ActionID != r.ActionID || origin.AfterQueue == nil || origin.AfterQueue.UID != r.QueueUID || origin.AfterQueue.Revision != r.DefinitionRevision || storedPolicyDigest(origin.AfterQueue.Policy) != r.PolicyDigest {
			return errors.New("PolicyRollout 与原始提交 Audit/Queue policy 不一致")
		}
		var q meta.QueueDefinition
		ok, e := readStateValue(tx.Bucket(bucketQueues), []byte(r.QueueUID), &q)
		if e != nil {
			return e
		}
		if !ok || len(q.Partitions) != len(r.Targets) {
			return errors.New("PolicyRollout 固定目标拓扑缺失")
		}
		for i, pid := range q.Partitions {
			var p meta.PartitionDefinition
			ok, e := readStateValue(tx.Bucket(bucketPartitions), []byte(pid), &p)
			if e != nil {
				return e
			}
			if !ok || r.Targets[i].PartitionUID != pid || r.Targets[i].OwnerGroupUID != p.OwnerGroupUID {
				return errors.New("PolicyRollout 目标拓扑不匹配")
			}
		}
	}
	if _, err := pendingEnforcements(tx); err != nil {
		return err
	}
	if _, err := pendingPolicyRollouts(tx); err != nil {
		return err
	}
	return nil
}

func enforcementOriginAudit(tx *bolt.Tx, logical meta.StateMeta, r meta.EnforcementRecord) (meta.AuditRecord, error) {
	var receipt meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(r.ActionID), &receipt)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	if !found || receipt.ActionID != r.ActionID {
		return meta.AuditRecord{}, errors.New("Enforcement 原始 ActionReceipt 缺失")
	}
	if err = validateStoredAction(tx, logical, r.ActionID, receipt); err != nil {
		return meta.AuditRecord{}, err
	}
	key, err := encodeAuditSequence(receipt.AuditSequence)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	var audit meta.AuditRecord
	found, err = readStateValue(tx.Bucket(bucketAudits), key, &audit)
	if err != nil {
		return meta.AuditRecord{}, err
	}
	if !found || audit.Context.ActionID != r.ActionID || audit.AfterSecurity == nil {
		return meta.AuditRecord{}, errors.New("Enforcement 原始 Audit 无效")
	}
	return audit, nil
}
func (v *boltReadView) ServiceInstance(id meta.ServiceInstanceID) (meta.ServiceInstanceRecord, bool) {
	return v.readService(id)
}
func (v *boltReadView) ServiceInstances() ([]meta.ServiceInstanceRecord, error) {
	return activeServiceRecords(v.tx)
}
func (v *boltReadView) Enforcement(id meta.ActionID) (meta.EnforcementRecord, bool) {
	return v.readEnforcement(id)
}
func (v *boltReadView) PolicyRollout(id meta.ActionID) (meta.PolicyRolloutRecord, bool) {
	return v.readPolicyRollout(id)
}

// ensure imported domain package is tied to topology validation at compile time.
var _ = queue.QueueUID("")
