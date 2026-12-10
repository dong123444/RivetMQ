package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/bbolt"
)

var errNodeStatePoisoned = errors.New("node state is poisoned")

type nodeStateRejectedError struct{ message string }

func (e nodeStateRejectedError) Error() string { return e.message }

func rejectNodeState(message string) error { return nodeStateRejectedError{message: message} }

const (
	nodeStateFormat          = uint32(2)
	nodeStateIdentityBucket  = "node"
	nodeStateLifecycleBucket = "service-lifecycle"
	nodeStateIdentityKey     = "identity"
	nodeStateIntentKey       = "start-intent"
	nodeStateOwnedKey        = "owned-claim"
	nodeStateMaxLineBytes    = 16 << 10
	nodeStateOpenTimeout     = 2 * time.Second
)

type nodeStateIdentity struct {
	Format       uint32            `json:"format"`
	Role         string            `json:"role"`
	ClusterUID   meta.ClusterUID   `json:"cluster_uid"`
	MetaGroupUID meta.MetaGroupUID `json:"meta_group_uid"`
	NodeUID      meta.NodeUID      `json:"node_uid"`
	Bootstrap    [32]byte          `json:"bootstrap_digest"`
}

// serviceStartIntent 是磁盘冻结的完整、原样签名接管请求。
type serviceStartIntent struct {
	Boot        meta.ServiceBootIdentity       `json:"boot"`
	Command     meta.BeginServiceTakeoverInput `json:"command"`
	Admin       meta.AdminContext              `json:"admin"`
	Fingerprint [32]byte                       `json:"fingerprint"`
}

// ownedServiceClaim 是经过权威 Meta 结果验证后可持久化的服务所有权。
type ownedServiceClaim struct {
	Claim             meta.ServiceClaim `json:"claim"`
	ActionFingerprint [32]byte          `json:"action_fingerprint"`
	AuditSequence     uint64            `json:"audit_sequence"`
}

// nodeState 独占统一node-state.db句柄；data journal由同一bbolt数据库承载。
type nodeState struct {
	db      *bbolt.DB
	mu      sync.Mutex
	poison  error
	closed  bool
	options Options
}

func openNodeState(options Options) (*nodeState, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}
	root := options.DataDir
	for path := root; ; path = filepath.Dir(path) {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) && filepath.Dir(path) != path {
			continue
		}
		if err != nil {
			return nil, err
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !sameCleanPath(path, resolved) {
			return nil, errors.Join(errors.New("节点状态根及祖先必须是普通目录且不能经过reparse point"), err)
		}
		break
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	if err := validateRuntimeInventoryForRole(root, true); err != nil {
		return nil, err
	}
	path := filepath.Join(root, dataNodeStateName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	created := err == nil
	if created {
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("关闭新节点状态库预留文件失败: %w", err)
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	deadline := time.Now().Add(nodeStateOpenTimeout)
	open := func(readOnly bool) (*bbolt.DB, error) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, bbolt.ErrTimeout
		}
		return bbolt.Open(path, 0600, &bbolt.Options{ReadOnly: readOnly, Timeout: remaining})
	}
	if !created {
		ro, err := open(true)
		if err != nil {
			return nil, fmt.Errorf("只读预检节点状态库失败: %w", err)
		}
		validateErr := validateNodeState(ro, options)
		closeErr := ro.Close()
		if err := errors.Join(validateErr, closeErr); err != nil {
			return nil, err
		}
	}
	db, err := open(false)
	if err != nil {
		return nil, fmt.Errorf("取得统一节点状态库独占失败: %w", err)
	}
	reject := func(err error) (*nodeState, error) { return nil, errors.Join(err, db.Close()) }
	if err := validateRuntimeInventoryForRole(root, true); err != nil {
		return reject(err)
	}
	if created {
		if err := initializeNodeState(db, options); err != nil {
			return reject(err)
		}
	}
	if err := validateNodeState(db, options); err != nil {
		return reject(err)
	}
	return &nodeState{db: db, options: options}, nil
}

func initializeNodeState(db *bbolt.DB, options Options) error {
	identity, err := nodeStateIdentityBytes(options)
	if err != nil {
		return err
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket([]byte(nodeStateIdentityBucket)) != nil || tx.Bucket([]byte(nodeStateLifecycleBucket)) != nil {
			return errors.New("新节点状态库出现预存bucket")
		}
		node, err := tx.CreateBucket([]byte(nodeStateIdentityBucket))
		if err != nil {
			return err
		}
		if err := node.Put([]byte(nodeStateIdentityKey), identity); err != nil {
			return err
		}
		if _, err := tx.CreateBucket([]byte(nodeStateLifecycleBucket)); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return fmt.Errorf("初始化统一节点状态库失败: %w", err)
	}
	return nil
}

func nodeStateIdentityBytes(options Options) ([]byte, error) {
	return json.Marshal(nodeStateIdentity{Format: nodeStateFormat, Role: "unified", ClusterUID: options.ClusterUID,
		MetaGroupUID: options.MetaGroupUID, NodeUID: options.NodeUID, Bootstrap: options.metaBootstrapDigest()})
}

func validateNodeState(db *bbolt.DB, options Options) error {
	identity, err := nodeStateIdentityBytes(options)
	if err != nil {
		return err
	}
	return db.View(func(tx *bbolt.Tx) error {

		var checkErr error
		for err := range tx.Check() {
			checkErr = errors.Join(checkErr, err)
		}
		if checkErr != nil {
			return fmt.Errorf("统一节点状态库结构损坏:%w", checkErr)
		}
		count := 0
		if err := tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
			count++
			switch string(name) {
			case nodeStateIdentityBucket, nodeStateLifecycleBucket, dataServiceJournalBucket, replicaRetirementBucket:
				return nil
			}
			return errors.New("统一节点状态库含未知库存")
		}); err != nil {
			return err
		}
		if count < 2 || count > 4 || tx.Bucket([]byte(nodeStateIdentityBucket)) == nil || tx.Bucket([]byte(nodeStateLifecycleBucket)) == nil {
			return errors.New("统一节点状态库缺少固定bucket")
		}
		node := tx.Bucket([]byte(nodeStateIdentityBucket))
		if node == nil {
			return errors.New("统一节点identity bucket缺失")
		}
		nodeCursor := node.Cursor()
		identityKey, identityValue := nodeCursor.First()
		if !bytes.Equal(identityKey, []byte(nodeStateIdentityKey)) {
			return errors.New("统一节点状态缺少当前格式的身份记录")
		}
		if !bytes.Equal(identityValue, identity) {
			return fmt.Errorf("%w: 持久节点状态与当前启动清单或节点身份不匹配", metaraft.ErrBootstrapMismatch)
		}
		if next, _ := nodeCursor.Next(); next != nil {
			return errors.New("统一节点identity bucket含未知记录")
		}
		if err := validateNodeStateLifecycle(tx.Bucket([]byte(nodeStateLifecycleBucket)), options); err != nil {
			return err
		}
		if _, err := readDataServiceJournal(tx.Bucket([]byte(dataServiceJournalBucket)), options); err != nil {
			return err
		}
		return readReplicaRetirementBucket(tx.Bucket([]byte(replicaRetirementBucket)), options, func(string, replicaRetirement) error { return nil })
	})
}

func validateNodeStateLifecycle(bucket *bbolt.Bucket, options Options) error {
	if bucket == nil {
		return errors.New("service-lifecycle bucket缺失")
	}
	var intent serviceStartIntent
	var owned ownedServiceClaim
	var hasIntent, hasOwned bool
	count := 0
	if err := bucket.ForEach(func(key, value []byte) error {
		if value == nil || len(value) == 0 || len(value) > nodeStateMaxLineBytes || count >= 2 {
			return errors.New("service-lifecycle记录为空、嵌套或超出行数/长度上限")
		}
		count++
		switch string(key) {
		case nodeStateIntentKey:
			hasIntent = true
			return decodeNodeStateCanonical(value, &intent)
		case nodeStateOwnedKey:
			hasOwned = true
			return decodeNodeStateCanonical(value, &owned)
		default:
			return errors.New("service-lifecycle含未知记录")
		}
	}); err != nil {
		return err
	}
	if hasIntent {
		if err := validateServiceStartIntent(options, intent); err != nil {
			return fmt.Errorf("持久启动意图无效: %w", err)
		}
	}
	if hasOwned {
		if err := validateOwnedServiceClaim(options, owned); err != nil {
			return fmt.Errorf("持久OwnedClaim无效: %w", err)
		}
	}
	if hasIntent && hasOwned && (intent.Command.ExpectedEpoch != owned.Claim.Instance.ServiceEpoch || intent.Command.ExpectedBootID != owned.Claim.Instance.BootID || intent.Boot.BootID == owned.Claim.Instance.BootID) {
		return errors.New("冻结启动意图CAS与上一OwnedClaim不匹配")
	}
	if hasIntent && !hasOwned && (intent.Command.ExpectedEpoch != 0 || intent.Command.ExpectedBootID != ([16]byte{})) {
		return errors.New("首次持久启动意图必须使用空前代CAS")
	}
	return nil
}

func decodeNodeStateCanonical(data []byte, destination any) error {
	if len(data) == 0 || len(data) > nodeStateMaxLineBytes {
		return errors.New("node-state记录超过16KiB")
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	if err := json.Unmarshal(data, destination); err != nil {
		return err
	}
	canonical, err := json.Marshal(destination)
	if err != nil || !bytes.Equal(canonical, data) {
		return errors.New("node-state记录不是canonical JSON")
	}
	return nil
}

func validateServiceStartIntent(options Options, intent serviceStartIntent) error {
	command := meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &intent.Admin, BeginServiceTakeover: &intent.Command}
	if intent.Boot.Validate() != nil || intent.Boot.NodeUID != options.NodeUID || intent.Command.NodeUID != options.NodeUID || intent.Command.Start.Identity != intent.Boot || intent.Admin.Validate() != nil || command.Validate() != nil || meta.VerifyServiceStartProof(options.ClusterUID, options.MetaGroupUID, intent.Admin, intent.Command) != nil {
		return errors.New("启动意图scope、boot或签名无效")
	}
	fingerprint, err := meta.AdminFingerprint(command)
	if err != nil || fingerprint != intent.Fingerprint {
		return errors.New("启动意图fingerprint不匹配")
	}
	return nil
}

func validateOwnedServiceClaim(options Options, owned ownedServiceClaim) error {
	if owned.Claim.Validate() != nil || owned.Claim.ClusterUID != options.ClusterUID || owned.Claim.MetaGroupUID != options.MetaGroupUID || owned.Claim.Instance.NodeUID != options.NodeUID || owned.ActionFingerprint == ([32]byte{}) || owned.AuditSequence == 0 {
		return errors.New("OwnedClaim scope、身份、位置或审计序号无效")
	}
	return nil
}

func (s *nodeState) withRead(fn func(*bbolt.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("node-state已关闭")
	}
	if s.poison != nil {
		return errors.Join(errNodeStatePoisoned, s.poison)
	}
	err := s.db.View(fn)
	if err != nil {
		s.poison = err
	}
	return err
}

func (s *nodeState) SaveStartIntent(intent serviceStartIntent) error {
	if err := validateServiceStartIntent(s.options, intent); err != nil {
		return err
	}
	raw, err := json.Marshal(intent)
	if err != nil || len(raw) > nodeStateMaxLineBytes {
		return errors.New("启动意图超过16KiB或无法编码")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("node-state已关闭")
	}
	if s.poison != nil {
		return errors.Join(errNodeStatePoisoned, s.poison)
	}
	err = s.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		if bucket == nil {
			return errors.New("service-lifecycle bucket缺失")
		}
		var currentOwned ownedServiceClaim
		if data := bucket.Get([]byte(nodeStateOwnedKey)); data != nil {
			if err := decodeNodeStateCanonical(data, &currentOwned); err != nil {
				return err
			}
			if intent.Command.ExpectedEpoch != currentOwned.Claim.Instance.ServiceEpoch || intent.Command.ExpectedBootID != currentOwned.Claim.Instance.BootID || intent.Boot.BootID == currentOwned.Claim.Instance.BootID {
				return rejectNodeState("新启动意图CAS不匹配当前OwnedClaim")
			}
		} else if intent.Command.ExpectedEpoch != 0 || intent.Command.ExpectedBootID != ([16]byte{}) {
			return rejectNodeState("首次启动意图必须使用空前代CAS")
		}
		if existing := bucket.Get([]byte(nodeStateIntentKey)); existing != nil {
			if bytes.Equal(existing, raw) {
				return nil
			}
			return rejectNodeState("未完成启动意图已冻结，拒绝覆盖或rebase")
		}
		return bucket.Put([]byte(nodeStateIntentKey), raw)
	})
	var rejected nodeStateRejectedError
	if err != nil && !errors.As(err, &rejected) {
		s.poison = err
	}
	return err
}

func (s *nodeState) SaveOwnedClaim(owned ownedServiceClaim) error {
	if err := validateOwnedServiceClaim(s.options, owned); err != nil {
		return err
	}
	raw, err := json.Marshal(owned)
	if err != nil || len(raw) > nodeStateMaxLineBytes {
		return errors.New("OwnedClaim超过16KiB或无法编码")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("node-state已关闭")
	}
	if s.poison != nil {
		return errors.Join(errNodeStatePoisoned, s.poison)
	}
	err = s.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		if bucket == nil {
			return errors.New("service-lifecycle bucket缺失")
		}
		data := bucket.Get([]byte(nodeStateIntentKey))
		if data == nil {
			return rejectNodeState("OwnedClaim没有对应冻结启动意图")
		}
		var intent serviceStartIntent
		if err := decodeNodeStateCanonical(data, &intent); err != nil {
			return err
		}
		return saveOwnedClaimTx(bucket, s.options, intent, owned, raw)
	})
	var rejected nodeStateRejectedError
	if err != nil && !errors.As(err, &rejected) {
		s.poison = err
	}
	return err
}

func saveOwnedClaimTx(bucket *bbolt.Bucket, options Options, intent serviceStartIntent, owned ownedServiceClaim, raw []byte) error {
	if err := validateServiceStartIntent(options, intent); err != nil {
		return err
	}
	wantEpoch := intent.Command.ExpectedEpoch + 1
	if owned.Claim.Instance.NodeUID != intent.Boot.NodeUID || owned.Claim.Instance.BootID != intent.Boot.BootID || owned.Claim.Instance.ServiceEpoch != wantEpoch || owned.Claim.PublicKey != intent.Command.Start.PublicKey || owned.Claim.ActionID != intent.Admin.ActionID || owned.Claim.Position.Index == 0 || owned.ActionFingerprint != intent.Fingerprint || owned.AuditSequence == 0 {
		return rejectNodeState("OwnedClaim与冻结意图boot/key/action/fingerprint或epoch不匹配")
	}
	if previousData := bucket.Get([]byte(nodeStateOwnedKey)); previousData != nil {
		var previous ownedServiceClaim
		if err := decodeNodeStateCanonical(previousData, &previous); err != nil {
			return err
		}
		if err := validateOwnedServiceClaim(options, previous); err != nil {
			return err
		}
		if intent.Command.ExpectedEpoch != previous.Claim.Instance.ServiceEpoch || intent.Command.ExpectedBootID != previous.Claim.Instance.BootID || owned.Claim.Instance.ServiceEpoch != previous.Claim.Instance.ServiceEpoch+1 || owned.Claim.Position.Compare(previous.Claim.Position) <= 0 || owned.AuditSequence <= previous.AuditSequence {
			return rejectNodeState("OwnedClaim不得回退epoch、位置或audit sequence")
		}
	} else if intent.Command.ExpectedEpoch != 0 || intent.Command.ExpectedBootID != ([16]byte{}) {
		return rejectNodeState("首次OwnedClaim必须使用空前代CAS")
	}
	if err := bucket.Put([]byte(nodeStateOwnedKey), raw); err != nil {
		return err
	}
	return bucket.Delete([]byte(nodeStateIntentKey))
}

func (s *nodeState) ResolvePreviousStart(request raftplane.ServiceLifecycleRequest, response raftplane.ServiceLifecycleResponse, currentBoot meta.ServiceBootIdentity) error {
	if request.Kind != raftplane.ServiceLifecycleOwnClaimResult || request.ValidateResponse(response) != nil {
		return rejectNodeState("旧启动意图缺少有效OWN_CLAIM_RESULT权威证明")
	}
	b := request.Bootstrap
	if currentBoot.Validate() != nil || currentBoot.NodeUID != s.options.NodeUID || b.ClusterUID != string(s.options.ClusterUID) || b.MetaGroupUID != string(s.options.MetaGroupUID) || b.MetaBootstrapDigest != s.options.metaBootstrapDigest() || b.FromNodeUID != string(s.options.NodeUID) || b.FromBootID != currentBoot.BootID {
		return rejectNodeState("旧启动意图查询scope、节点或当前Boot信封不匹配")
	}
	controllerFound := false
	for _, peer := range s.options.MetaPeers {
		if string(peer.NodeUID) == b.ToNodeUID && peer.ReplicaID == b.ControllerReplicaID {
			controllerFound = true
			break
		}
	}
	if !controllerFound {
		return rejectNodeState("旧启动意图查询目标不在固定Meta控制器清单")
	}
	if request.ExpectedFingerprint == ([32]byte{}) {
		return rejectNodeState("旧启动意图查询缺少精确预期fingerprint")
	}
	var owned ownedServiceClaim
	var resolvedIntent serviceStartIntent
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("node-state已关闭")
	}
	if s.poison != nil {
		return errors.Join(errNodeStatePoisoned, s.poison)
	}
	err := s.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		if bucket == nil {
			return errors.New("service-lifecycle bucket缺失")
		}
		data := bucket.Get([]byte(nodeStateIntentKey))
		if data == nil {
			return rejectNodeState("没有待处理的旧启动意图")
		}
		if err := decodeNodeStateCanonical(data, &resolvedIntent); err != nil {
			return err
		}
		if err := validateServiceStartIntent(s.options, resolvedIntent); err != nil {
			return err
		}
		if err := validateNodeStateLifecycle(bucket, s.options); err != nil {
			return err
		}
		if !reflect.DeepEqual(request.Admin, resolvedIntent.Admin) || !reflect.DeepEqual(request.Takeover, resolvedIntent.Command) || request.ExpectedFingerprint != resolvedIntent.Fingerprint || request.Takeover.Start.Identity.BootID == currentBoot.BootID {
			return rejectNodeState("权威查询请求不等于冻结旧启动意图或查询了当前Boot")
		}
		if data := bucket.Get([]byte(nodeStateOwnedKey)); data != nil {
			if err := decodeNodeStateCanonical(data, &owned); err != nil {
				return err
			}
			if err := validateOwnedServiceClaim(s.options, owned); err != nil {
				return err
			}
		}
		proof := response.ActionProof.Value
		if owned.Claim.Position.Index != 0 && (proof.Meta.AppliedPosition.Compare(owned.Claim.Position) < 0 || proof.Meta.AuditSequence < owned.AuditSequence) {
			return rejectNodeState("旧意图的查询证明早于可信LastOwned")
		}
		if !proof.Found || proof.Action.FirstResult.Code != meta.CodeApplied {
			return bucket.Delete([]byte(nodeStateIntentKey))
		}
		audit := response.ClaimProof.Value.Audit
		if audit == nil || audit.AfterServiceSession == nil {
			return rejectNodeState("已应用的旧启动动作缺少原claim审计")
		}
		session := audit.AfterServiceSession
		claim := meta.ServiceClaim{ClusterUID: session.ClusterUID, MetaGroupUID: meta.MetaGroupUID(b.MetaGroupUID), Instance: session.Instance, PublicKey: session.PublicKey, ActionID: session.ClaimActionID, Position: session.ClaimPosition}
		resolvedOwned := ownedServiceClaim{Claim: claim, ActionFingerprint: resolvedIntent.Fingerprint, AuditSequence: audit.Sequence}
		if err := validateOwnedServiceClaim(s.options, resolvedOwned); err != nil {
			return rejectNodeState("原claim审计不能生成本节点OwnedClaim")
		}
		raw, err := json.Marshal(resolvedOwned)
		if err != nil || len(raw) > nodeStateMaxLineBytes {
			return errors.New("权威OwnedClaim超过16KiB或无法编码")
		}
		return saveOwnedClaimTx(bucket, s.options, resolvedIntent, resolvedOwned, raw)
	})
	var rejected nodeStateRejectedError
	if err != nil && !errors.As(err, &rejected) {
		s.poison = err
	}
	return err
}

// ReadCurrent 返回已通过磁盘合同校验的意图与OwnedClaim快照。
func (s *nodeState) ReadCurrent() (serviceStartIntent, bool, ownedServiceClaim, bool, error) {
	var intent serviceStartIntent
	var owned ownedServiceClaim
	var hasIntent, hasOwned bool
	err := s.withRead(func(tx *bbolt.Tx) error {
		if err := validateNodeStateLifecycle(tx.Bucket([]byte(nodeStateLifecycleBucket)), s.options); err != nil {
			return err
		}
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		if data := bucket.Get([]byte(nodeStateIntentKey)); data != nil {
			hasIntent = true
			if err := decodeNodeStateCanonical(data, &intent); err != nil {
				return err
			}
		}
		if data := bucket.Get([]byte(nodeStateOwnedKey)); data != nil {
			hasOwned = true
			if err := decodeNodeStateCanonical(data, &owned); err != nil {
				return err
			}
		}
		return nil
	})
	return intent, hasIntent, owned, hasOwned, err
}

func (s *nodeState) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}
