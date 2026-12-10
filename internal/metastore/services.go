package metastore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

func serviceKey(id meta.ServiceInstanceID) []byte {
	// 新派生状态由WAL重建；键完整绑定正代次，不把同Boot的新实例覆盖旧实例。
	if id.Validate() != nil {
		return nil
	}
	node := []byte(id.NodeUID)
	k := make([]byte, 3+len(node)+8+16)
	k[0] = 1
	binary.BigEndian.PutUint16(k[1:3], uint16(len(node)))
	copy(k[3:], node)
	binary.BigEndian.PutUint64(k[3+len(node):], id.ServiceEpoch)
	copy(k[3+len(node)+8:], id.BootID[:])
	return k
}
func serviceLess(a, b meta.ServiceInstanceID) bool {
	if a.NodeUID != b.NodeUID {
		return a.NodeUID < b.NodeUID
	}
	if a.ServiceEpoch != b.ServiceEpoch {
		return a.ServiceEpoch < b.ServiceEpoch
	}
	return bytes.Compare(a.BootID[:], b.BootID[:]) < 0
}
func (v *boltReadView) readService(id meta.ServiceInstanceID) (meta.ServiceInstanceRecord, bool) {
	var x meta.ServiceInstanceRecord
	ok, e := readStateValue(v.tx.Bucket(bucketServices), serviceKey(id), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.ID != id || x.Validate() != nil) {
		v.setError(errors.New("Service key 或内容无效"))
		return meta.ServiceInstanceRecord{}, false
	}
	return x.Clone(), ok
}
func readServices(tx *bolt.Tx) ([]meta.ServiceInstanceRecord, error) {
	b := tx.Bucket(bucketServices)
	if b == nil {
		return nil, errors.New("services bucket 缺失")
	}
	out := make([]meta.ServiceInstanceRecord, 0)
	var budget uint64
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if len(out) >= 4096 || len(v) > 1<<20 || budget+uint64(len(v)) > 8<<20 {
			return nil, errors.New("Service 数量或编码总量超限")
		}
		budget += uint64(len(v))
		var x meta.ServiceInstanceRecord
		if e := decodeState(v, &x); e != nil {
			return nil, e
		}
		if !bytes.Equal(k, serviceKey(x.ID)) || x.Validate() != nil {
			return nil, errors.New("Service key 或对象无效")
		}
		out = append(out, x.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return serviceLess(out[i].ID, out[j].ID) })
	return out, nil
}
func serviceKeyFromBytes(raw []byte) (meta.ServiceInstanceID, error) {
	var id meta.ServiceInstanceID
	if len(raw) < 28 || raw[0] != 1 {
		return id, errors.New("Service key 长度无效")
	}
	n := int(binary.BigEndian.Uint16(raw[1:3]))
	if n < 1 || n > 128 || len(raw) != 3+n+8+16 {
		return id, errors.New("Service key 结构无效")
	}
	id.NodeUID = meta.NodeUID(raw[3 : 3+n])
	id.ServiceEpoch = binary.BigEndian.Uint64(raw[3+n : 3+n+8])
	copy(id.BootID[:], raw[3+n+8:])
	if id.Validate() != nil {
		return meta.ServiceInstanceID{}, errors.New("Service key 身份无效")
	}
	return id, nil
}

// ServiceSession 返回当前会话，并将持久化异常反馈给事务读取视图。
func (v *boltReadView) ServiceSession(uid meta.NodeUID) (meta.ServiceSessionRecord, bool) {
	var record meta.ServiceSessionRecord
	found, err := readStateValue(v.tx.Bucket(bucketServiceSessions), []byte(uid), &record)
	if err == nil && found && (record.NodeUID != uid || record.ClusterUID != v.meta.ClusterUID || record.Validate() != nil) {
		err = errors.New("服务会话键或内容不一致")
	}
	if err == nil && found {
		err = validateStoredServiceSessionOrigin(v.tx, v.meta, record)
	}
	if err != nil {
		v.setError(err)
		return meta.ServiceSessionRecord{}, false
	}
	return record, found
}

func serviceSessionCommand(logical meta.StateMeta, audit meta.AuditRecord) (meta.Command, error) {
	if audit.Kind != meta.CmdBeginServiceTakeover || audit.ServiceSessionRequest == nil {
		return meta.Command{}, errors.New("会话审计缺少原请求")
	}
	command := meta.Command{Kind: audit.Kind, ClusterUID: logical.ClusterUID, MetaGroupUID: logical.MetaGroupUID, Admin: &audit.Context, BeginServiceTakeover: audit.ServiceSessionRequest}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || fingerprint != audit.Fingerprint {
		return meta.Command{}, errors.Join(errors.New("会话审计原命令摘要不符"), err)
	}
	return command, nil
}

func validateStoredServiceSessionOrigin(tx *bolt.Tx, logical meta.StateMeta, record meta.ServiceSessionRecord) error {
	var action meta.ActionReceipt
	found, err := readStateValue(tx.Bucket(bucketActions), []byte(record.ClaimActionID), &action)
	if err != nil || !found {
		return errors.Join(errors.New("会话原Action缺失"), err)
	}
	audit, err := readStoredActionAudit(tx, record.ClaimActionID, action)
	if err != nil {
		return err
	}
	if err := validateFirstActionAudit(audit, logical); err != nil {
		return err
	}
	return validateServiceSessionOrigin(logical, record, audit)
}

// validateServiceSessionOrigin 只核对历史原始事实。
func validateServiceSessionOrigin(logical meta.StateMeta, record meta.ServiceSessionRecord, audit meta.AuditRecord) error {
	command, err := serviceSessionCommand(logical, audit)
	if err != nil {
		return err
	}
	input := command.BeginServiceTakeover
	identity := meta.ServiceInstanceID{NodeUID: input.Start.Identity.NodeUID, ServiceEpoch: audit.Result.Revision, BootID: input.Start.Identity.BootID}
	if record.Validate() != nil || record.ClusterUID != logical.ClusterUID || audit.AfterServiceSession == nil || !reflect.DeepEqual(*audit.AfterServiceSession, record) || audit.Result.Code != meta.CodeApplied || audit.Result.NodeUID != record.NodeUID || audit.Result.Revision != record.Epoch || audit.Position != record.ClaimPosition || audit.Result.AppliedPosition != record.ClaimPosition || record.ClaimPosition.Index > logical.AppliedPosition.Index || audit.Context.ActionID != record.ClaimActionID || record.Instance != identity || record.PublicKey != input.Start.PublicKey {
		return errors.New("会话与原声明审计不一致")
	}
	if audit.BeforeServiceSession == nil {
		if record.Epoch != 1 || input.ExpectedEpoch != 0 || input.ExpectedBootID != ([16]byte{}) {
			return errors.New("首次会话存在退休或预期代次")
		}
	} else {
		prior := *audit.BeforeServiceSession
		if prior.Validate() != nil || prior.ClusterUID != record.ClusterUID || prior.NodeUID != record.NodeUID || prior.Epoch == ^uint64(0) || record.Epoch != prior.Epoch+1 || input.ExpectedEpoch != prior.Epoch || input.ExpectedBootID != prior.Instance.BootID || record.RetiredInstance != prior.Instance || record.RetiredEpoch != prior.Epoch || prior.ClaimPosition.Index >= record.ClaimPosition.Index {
			return errors.New("会话退休链不连续")
		}
	}
	return nil
}

func loadServiceSessionHeads(tx *bolt.Tx, logical meta.StateMeta) (map[meta.NodeUID]meta.ServiceSessionRecord, error) {
	bucket := tx.Bucket(bucketServiceSessions)
	if bucket == nil {
		return nil, errors.New("service_sessions bucket缺失")
	}
	current := make(map[meta.NodeUID]meta.ServiceSessionRecord)
	var budget uint64
	if err := bucket.ForEach(func(k, v []byte) error {
		if v == nil || len(v) > 1<<20 || budget+uint64(len(v)) > 8<<20 || len(current) >= 4096 {
			return errors.New("服务会话当前表超过预算或含嵌套库存")
		}
		budget += uint64(len(v))
		var r meta.ServiceSessionRecord
		if err := decodeState(v, &r); err != nil {
			return err
		}
		if r.Validate() != nil || r.ClusterUID != logical.ClusterUID || string(k) != string(r.NodeUID) {
			return errors.New("服务会话当前记录无效")
		}
		current[r.NodeUID] = r
		return nil
	}); err != nil {
		return nil, err
	}
	return current, nil
}

// advanceServiceSessionHeads 依据已校验的审计记录重建当前会话。
func advanceServiceSessionHeads(logical meta.StateMeta, heads map[meta.NodeUID]meta.ServiceSessionRecord, audit meta.AuditRecord) error {
	next := *audit.AfterServiceSession
	if err := validateServiceSessionOrigin(logical, next, audit); err != nil {
		return err
	}
	prior, exists := heads[next.NodeUID]
	if exists && (audit.BeforeServiceSession == nil || !reflect.DeepEqual(prior, *audit.BeforeServiceSession)) || !exists && audit.BeforeServiceSession != nil {
		return errors.New("服务会话历史审计出现断链或回退")
	}
	heads[next.NodeUID] = next
	if len(heads) > 4096 {
		return errors.New("服务会话节点数超限")
	}
	return nil
}

// validateServiceSessionMutation 独立从当前事务和原签名输入重建预期写集，拒绝伪造raw batch。
func validateServiceSessionMutation(tx *bolt.Tx, view *boltReadView, batch meta.MutationBatch, index uint64) error {
	target := len(batch.ServiceSessionWrites) > 0
	for _, audit := range batch.AuditWrites {
		if audit.Kind == meta.CmdBeginServiceTakeover {
			target = true
		}
	}
	if !target {
		return nil
	}
	if len(batch.AuditWrites) != 1 {
		return errors.New("会话写必须有唯一审计")
	}
	audit := batch.AuditWrites[0]
	command, err := serviceSessionCommand(view.meta, audit)
	if err != nil {
		return err
	}
	expected, _, err := meta.Reduce(view, command, meta.ApplyContext{ClusterUID: view.meta.ClusterUID, MetaGroupUID: view.meta.MetaGroupUID, Position: queue.Position{Index: index}})
	if err != nil {
		return err
	}
	if view.Error() != nil {
		return view.Error()
	}
	if !reflect.DeepEqual(expected, batch) {
		return errors.New("服务会话raw写集与当前CAS及原命令不符")
	}
	if len(batch.ServiceSessionWrites) == 0 {
		return nil
	}
	input := command.BeginServiceTakeover
	node, found := view.Node(input.NodeUID)
	if !found || node.State != meta.NodeActive || input.Receipt.Revision != node.Revision || input.Receipt.Endpoints != node.Endpoints || input.Receipt.Binding != node.Binding {
		return errors.New("会话提交节点与初始化事实不符")
	}
	attr, found := view.CatalogAttributes(node.UID)
	if !found || attr.NodeRevision != node.Revision || attr.Roles == 0 || attr.Roles & ^(meta.NodeRoleController|meta.NodeRoleData) != 0 {
		return errors.New("会话提交节点角色无效")
	}
	return nil
}
