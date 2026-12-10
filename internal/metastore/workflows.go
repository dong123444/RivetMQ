package metastore

import (
	"bytes"
	"errors"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

var (
	ErrStaleWorkflowCursor  = errors.New("STALE_CURSOR: workflow revision 或 Meta applied index 已变化")
	ErrWorkflowCursorOffset = errors.New("WORKFLOW_CURSOR_OFFSET: offset 超过完整 missing 集合")
)

func enforcementPage(record meta.EnforcementRecord, appliedIndex uint64, limit uint32, cursor *WorkflowCursor) (*EnforcementPage, error) {
	if err := record.Validate(); err != nil || appliedIndex == 0 || limit == 0 || limit > 128 {
		return nil, errors.New("Enforcement 分页输入无效")
	}
	missing := record.MissingInstances()
	offset := uint32(0)
	if cursor != nil {
		if cursor.Kind != QueryEnforcement || cursor.ActionID != record.ActionID || cursor.Revision != record.Revision || cursor.AppliedIndex != appliedIndex {
			return nil, ErrStaleWorkflowCursor
		}
		if uint64(cursor.Offset) > uint64(len(missing)) {
			return nil, ErrWorkflowCursorOffset
		}
		offset = cursor.Offset
	}
	end := min(uint64(offset)+uint64(limit), uint64(len(missing)))
	page := &EnforcementPage{ActionID: record.ActionID, Revision: record.Revision, AppliedIndex: appliedIndex, CommitPosition: record.CommitPosition, SecurityEpoch: record.SecurityEpoch, SecurityDigest: record.SecurityDigest, Status: record.Status(), TargetCount: uint32(len(record.Targets)), MissingCount: uint32(len(missing)), Missing: append([]meta.ServiceInstanceID(nil), missing[int(offset):int(end)]...)}
	if end < uint64(len(missing)) {
		page.Next = &WorkflowCursor{Kind: QueryEnforcement, ActionID: record.ActionID, Revision: record.Revision, AppliedIndex: appliedIndex, Offset: uint32(end)}
	}
	return page, nil
}

func policyRolloutPage(record meta.PolicyRolloutRecord, appliedIndex uint64, limit uint32, cursor *WorkflowCursor) (*PolicyRolloutPage, error) {
	if err := record.Validate(); err != nil || appliedIndex == 0 || limit == 0 || limit > 128 {
		return nil, errors.New("PolicyRollout 分页输入无效")
	}
	missing := record.MissingPartitions()
	offset := uint32(0)
	if cursor != nil {
		if cursor.Kind != QueryPolicyRollout || cursor.ActionID != record.ActionID || cursor.Revision != record.Revision || cursor.AppliedIndex != appliedIndex {
			return nil, ErrStaleWorkflowCursor
		}
		if uint64(cursor.Offset) > uint64(len(missing)) {
			return nil, ErrWorkflowCursorOffset
		}
		offset = cursor.Offset
	}
	end := min(uint64(offset)+uint64(limit), uint64(len(missing)))
	page := &PolicyRolloutPage{ActionID: record.ActionID, Revision: record.Revision, AppliedIndex: appliedIndex, CommitPosition: record.CommitPosition, QueueUID: record.QueueUID, DefinitionRevision: record.DefinitionRevision, PolicyDigest: record.PolicyDigest, Status: record.Status(), TargetCount: uint32(len(record.Targets)), MissingCount: uint32(len(missing)), Missing: append([]queue.PartitionUID(nil), missing[int(offset):int(end)]...)}
	if end < uint64(len(missing)) {
		page.Next = &WorkflowCursor{Kind: QueryPolicyRollout, ActionID: record.ActionID, Revision: record.Revision, AppliedIndex: appliedIndex, Offset: uint32(end)}
	}
	return page, nil
}

func (v *boltReadView) readEnforcement(id meta.ActionID) (meta.EnforcementRecord, bool) {
	var x meta.EnforcementRecord
	ok, e := readStateValue(v.tx.Bucket(bucketEnforcements), []byte(id), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.ActionID != id || x.Validate() != nil) {
		v.setError(errors.New("Enforcement key 或对象无效"))
		return meta.EnforcementRecord{}, false
	}
	return x.Clone(), ok
}
func (v *boltReadView) readPolicyRollout(id meta.ActionID) (meta.PolicyRolloutRecord, bool) {
	var x meta.PolicyRolloutRecord
	ok, e := readStateValue(v.tx.Bucket(bucketPolicyRollouts), []byte(id), &x)
	if e != nil {
		v.setError(e)
	}
	if ok && (x.ActionID != id || x.Validate() != nil) {
		v.setError(errors.New("PolicyRollout key 或对象无效"))
		return meta.PolicyRolloutRecord{}, false
	}
	return x.Clone(), ok
}
func readEnforcement(tx *bolt.Tx, id meta.ActionID) (meta.EnforcementRecord, bool, error) {
	var x meta.EnforcementRecord
	ok, e := readStateValue(tx.Bucket(bucketEnforcements), []byte(id), &x)
	if e == nil && ok && (x.ActionID != id || x.Validate() != nil) {
		e = errors.New("Enforcement key 或对象无效")
	}
	return x.Clone(), ok, e
}
func readPolicyRollout(tx *bolt.Tx, id meta.ActionID) (meta.PolicyRolloutRecord, bool, error) {
	var x meta.PolicyRolloutRecord
	ok, e := readStateValue(tx.Bucket(bucketPolicyRollouts), []byte(id), &x)
	if e == nil && ok && (x.ActionID != id || x.Validate() != nil) {
		e = errors.New("PolicyRollout key 或对象无效")
	}
	return x.Clone(), ok, e
}
func pendingEnforcements(tx *bolt.Tx) ([]meta.EnforcementRecord, error) {
	b := tx.Bucket(bucketEnforcements)
	if b == nil {
		return nil, errors.New("enforcements bucket 缺失")
	}
	out := []meta.EnforcementRecord{}
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if len(v) > 8<<20 {
			return nil, errors.New("Enforcement 编码超过上限")
		}
		var x meta.EnforcementRecord
		if e := decodeState(v, &x); e != nil {
			return nil, e
		}
		if !bytes.Equal(k, []byte(x.ActionID)) || x.Validate() != nil {
			return nil, errors.New("Enforcement key 或对象无效")
		}
		if x.Status() == meta.WorkflowPending {
			if len(out) == 64 {
				return nil, errors.New("pending enforcement 超过64条")
			}
			out = append(out, x.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ActionID < out[j].ActionID })
	return out, nil
}
func pendingPolicyRollouts(tx *bolt.Tx) ([]meta.PolicyRolloutRecord, error) {
	b := tx.Bucket(bucketPolicyRollouts)
	if b == nil {
		return nil, errors.New("policy_rollouts bucket 缺失")
	}
	out := []meta.PolicyRolloutRecord{}
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if len(v) > 8<<20 {
			return nil, errors.New("PolicyRollout 编码超过上限")
		}
		var x meta.PolicyRolloutRecord
		if e := decodeState(v, &x); e != nil {
			return nil, e
		}
		if !bytes.Equal(k, []byte(x.ActionID)) || x.Validate() != nil {
			return nil, errors.New("PolicyRollout key 或对象无效")
		}
		if x.Status() == meta.WorkflowPending {
			if len(out) == 64 {
				return nil, errors.New("pending policy rollout 超过64条")
			}
			out = append(out, x.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ActionID < out[j].ActionID })
	return out, nil
}
func (v *boltReadView) PendingEnforcements() ([]meta.EnforcementRecord, error) {
	x, e := pendingEnforcements(v.tx)
	if e != nil {
		v.setError(e)
	}
	return x, e
}
func (v *boltReadView) PendingPolicyRollouts() ([]meta.PolicyRolloutRecord, error) {
	x, e := pendingPolicyRollouts(v.tx)
	if e != nil {
		v.setError(e)
	}
	return x, e
}
