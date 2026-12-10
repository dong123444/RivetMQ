package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const (
	snapshotFormatVersion uint16 = 1
	snapshotHeaderBytes          = 46
	snapshotMaxPayload           = 8 * 1024 * 1024
	snapshotMaxBodies            = 16384
	snapshotMaxConfIDs           = 1024
)

var (
	ErrSnapshotFormat   = errors.New("快照元数据无效")
	ErrSnapshotLimit    = errors.New("快照元数据超过实现容量")
	ErrSnapshotConflict = errors.New("快照元数据冲突")
	ErrSnapshotMissing  = errors.New("最新快照 manifest 缺失")
)

type SnapshotFile struct {
	Name     string   `json:"name"`
	Size     uint64   `json:"size"`
	Checksum [32]byte `json:"checksum"`
}
type SnapshotBody struct {
	SegmentID [16]byte `json:"segment_id"`
	Size      uint64   `json:"size"`
	Checksum  [32]byte `json:"checksum"`
}
type SnapshotManifest struct {
	FormatVersion uint16           `json:"format_version"`
	Scope         logcodec.Scope   `json:"scope"`
	Generation    [16]byte         `json:"generation"`
	Index         uint64           `json:"index"`
	Term          uint64           `json:"term"`
	ConfState     raftpb.ConfState `json:"conf_state"`
	State         SnapshotFile     `json:"state"`
	Bodies        []SnapshotBody   `json:"bodies"`
}

func SnapshotStateName(generation [16]byte) string {
	return "g-" + hex.EncodeToString(generation[:]) + ".state"
}

func validateSnapshotScope(scope logcodec.Scope) error {
	for _, value := range []string{scope.ClusterUID, string(scope.QueueUID), string(scope.OwnerGroupUID), string(scope.PartitionUID)} {
		if len(value) > 128 {
			return fmt.Errorf("%w: scope 字节长度", ErrSnapshotLimit)
		}
		if value == "" || !utf8.ValidString(value) {
			return fmt.Errorf("%w: scope", ErrSnapshotFormat)
		}
	}
	return nil
}

// ValidateRaftConfState复用快照的有界成员及角色恢复校验，不修改输入或创建运行时进度。
func ValidateRaftConfState(input raftpb.ConfState) error {
	_, err := canonicalSnapshotConf(input)
	return err
}

func canonicalSnapshotConf(input raftpb.ConfState) (raftpb.ConfState, error) {
	lists := [][]uint64{input.Voters, input.Learners, input.VotersOutgoing, input.LearnersNext}
	count := 0
	for _, list := range lists {
		if len(list) > snapshotMaxConfIDs-count {
			return raftpb.ConfState{}, fmt.Errorf("%w: 配置成员数量", ErrSnapshotLimit)
		}
		count += len(list)
	}
	if len(input.Voters) == 0 {
		return raftpb.ConfState{}, fmt.Errorf("%w: 非零快照无 incoming voters", ErrSnapshotFormat)
	}
	clone := input
	for _, target := range []*[]uint64{&clone.Voters, &clone.Learners, &clone.VotersOutgoing, &clone.LearnersNext} {
		*target = append([]uint64(nil), (*target)...)
		slices.Sort(*target)
		for i, id := range *target {
			if id == 0 || (i > 0 && id == (*target)[i-1]) {
				return raftpb.ConfState{}, fmt.Errorf("%w: 配置零/重复成员", ErrSnapshotFormat)
			}
		}
	}
	// 只验证成员关系，不用快照位置建立可运行的复制进度。
	progress := tracker.MakeProgressTracker(1, 0)
	config, members, err := confchange.Restore(confchange.Changer{Tracker: progress, LastIndex: 0}, clone)
	if err != nil {
		return raftpb.ConfState{}, fmt.Errorf("%w: 无法恢复配置: %v", ErrSnapshotFormat, err)
	}
	progress.Config, progress.Progress = config, members
	if err := clone.Equivalent(progress.ConfState()); err != nil {
		return raftpb.ConfState{}, fmt.Errorf("%w: 配置恢复改变成员角色", ErrSnapshotFormat)
	}
	return clone, nil
}

func SnapshotLookupKey(scope logcodec.Scope, index, term uint64, cs raftpb.ConfState) (string, error) {
	if err := validateSnapshotScope(scope); err != nil {
		return "", err
	}
	if index == 0 || term == 0 {
		return "", fmt.Errorf("%w: 非零锚点位置", ErrSnapshotFormat)
	}
	canonical, err := canonicalSnapshotConf(cs)
	if err != nil {
		return "", err
	}
	keyData := struct {
		FormatVersion uint16           `json:"format_version"`
		Scope         logcodec.Scope   `json:"scope"`
		Index         uint64           `json:"index"`
		Term          uint64           `json:"term"`
		ConfState     raftpb.ConfState `json:"conf_state"`
	}{snapshotFormatVersion, scope, index, term, canonical}
	data, err := json.Marshal(keyData)
	if err != nil {
		return "", fmt.Errorf("%w: 键编码: %v", ErrSnapshotFormat, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func canonicalSnapshotManifest(input SnapshotManifest) (SnapshotManifest, error) {
	if len(input.Bodies) > snapshotMaxBodies {
		return SnapshotManifest{}, fmt.Errorf("%w: 正文描述符数量", ErrSnapshotLimit)
	}
	if err := validateSnapshotScope(input.Scope); err != nil {
		return SnapshotManifest{}, err
	}
	if input.FormatVersion != snapshotFormatVersion || input.Index == 0 || input.Term == 0 || input.Generation == ([16]byte{}) {
		return SnapshotManifest{}, fmt.Errorf("%w: 版本或 generation/位置", ErrSnapshotFormat)
	}
	if input.State.Name != SnapshotStateName(input.Generation) || input.State.Size == 0 || input.State.Size > math.MaxInt64 {
		return SnapshotManifest{}, fmt.Errorf("%w: state 描述符", ErrSnapshotFormat)
	}
	cs, err := canonicalSnapshotConf(input.ConfState)
	if err != nil {
		return SnapshotManifest{}, err
	}
	result := input
	result.ConfState = cs
	result.Bodies = append([]SnapshotBody(nil), input.Bodies...)
	slices.SortFunc(result.Bodies, func(a, b SnapshotBody) int { return bytes.Compare(a.SegmentID[:], b.SegmentID[:]) })
	for i, body := range result.Bodies {
		if body.SegmentID == ([16]byte{}) || body.Size < bodyHeaderSize || body.Size > math.MaxInt64 {
			return SnapshotManifest{}, fmt.Errorf("%w: 正文描述符", ErrSnapshotFormat)
		}
		if i > 0 && body.SegmentID == result.Bodies[i-1].SegmentID {
			return SnapshotManifest{}, fmt.Errorf("%w: 重复正文 segment", ErrSnapshotFormat)
		}
	}
	return result, nil
}

func EncodeSnapshotManifest(manifest SnapshotManifest) ([]byte, error) {
	canonical, err := canonicalSnapshotManifest(manifest)
	if err != nil {
		return nil, err
	}
	// 数量及每项字段均已限长，Marshal 的中间分配也受固定容量约束。
	payload, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("%w: manifest 编码: %v", ErrSnapshotFormat, err)
	}
	if len(payload) > snapshotMaxPayload {
		return nil, fmt.Errorf("%w: manifest payload", ErrSnapshotLimit)
	}
	data := make([]byte, snapshotHeaderBytes+len(payload))
	copy(data, "RVMQSNP1")
	binary.BigEndian.PutUint16(data[8:10], snapshotFormatVersion)
	binary.BigEndian.PutUint32(data[10:14], uint32(len(payload)))
	sum := sha256.Sum256(payload)
	copy(data[14:snapshotHeaderBytes], sum[:])
	copy(data[snapshotHeaderBytes:], payload)
	return data, nil
}

// 解码时逐项限制切片，避免短小的 JSON 元素使完整 Unmarshal 先放大分配。
type snapshotJSONIDs []uint64
type snapshotJSONBodies []SnapshotBody

func (ids *snapshotJSONIDs) UnmarshalJSON(data []byte) error {
	values, err := decodeSnapshotArray[uint64](data, snapshotMaxConfIDs)
	if err == nil {
		*ids = values
	}
	return err
}
func (bodies *snapshotJSONBodies) UnmarshalJSON(data []byte) error {
	values, err := decodeSnapshotArray[SnapshotBody](data, snapshotMaxBodies)
	if err == nil {
		*bodies = values
	}
	return err
}
func decodeSnapshotArray[T any](data []byte, limit int) ([]T, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	first, err := decoder.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: 数组帧: %v", ErrSnapshotFormat, err)
	}
	if first == nil {
		if _, err := decoder.Token(); err != io.EOF {
			return nil, fmt.Errorf("%w: null 数组尾部", ErrSnapshotFormat)
		}
		return nil, nil
	}
	if first != json.Delim('[') {
		return nil, fmt.Errorf("%w: 字段必须是数组", ErrSnapshotFormat)
	}
	var values []T
	for decoder.More() {
		if len(values) == limit {
			return nil, fmt.Errorf("%w: 数组元素数量", ErrSnapshotLimit)
		}
		var value T
		if err := decoder.Decode(&value); err != nil {
			return nil, fmt.Errorf("%w: 数组元素: %v", ErrSnapshotFormat, err)
		}
		values = append(values, value)
	}
	if last, err := decoder.Token(); err != nil || last != json.Delim(']') {
		return nil, fmt.Errorf("%w: 数组结束", ErrSnapshotFormat)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: 数组尾部", ErrSnapshotFormat)
	}
	return values, nil
}

func DecodeSnapshotManifest(data []byte) (SnapshotManifest, error) {
	if len(data) > snapshotHeaderBytes+snapshotMaxPayload {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest 输入", ErrSnapshotLimit)
	}
	if len(data) < snapshotHeaderBytes || string(data[:8]) != "RVMQSNP1" || binary.BigEndian.Uint16(data[8:10]) != snapshotFormatVersion {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest 帧头", ErrSnapshotFormat)
	}
	length := binary.BigEndian.Uint32(data[10:14])
	if length > snapshotMaxPayload {
		return SnapshotManifest{}, fmt.Errorf("%w: 声明 payload 长度", ErrSnapshotLimit)
	}
	if uint64(length) != uint64(len(data)-snapshotHeaderBytes) {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest 帧长度", ErrSnapshotFormat)
	}
	payload := data[snapshotHeaderBytes:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], data[14:snapshotHeaderBytes]) {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest checksum", ErrSnapshotFormat)
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var wire struct {
		FormatVersion uint16         `json:"format_version"`
		Scope         logcodec.Scope `json:"scope"`
		Generation    [16]byte       `json:"generation"`
		Index         uint64         `json:"index"`
		Term          uint64         `json:"term"`
		ConfState     struct {
			Voters         snapshotJSONIDs `json:"voters"`
			Learners       snapshotJSONIDs `json:"learners"`
			VotersOutgoing snapshotJSONIDs `json:"voters_outgoing"`
			LearnersNext   snapshotJSONIDs `json:"learners_next"`
			AutoLeave      bool            `json:"auto_leave"`
		} `json:"conf_state"`
		State  SnapshotFile       `json:"state"`
		Bodies snapshotJSONBodies `json:"bodies"`
	}
	if err := decoder.Decode(&wire); err != nil {
		if errors.Is(err, ErrSnapshotLimit) {
			return SnapshotManifest{}, err
		}
		return SnapshotManifest{}, fmt.Errorf("%w: manifest JSON: %v", ErrSnapshotFormat, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest 尾部", ErrSnapshotFormat)
	}
	decoded := SnapshotManifest{
		FormatVersion: wire.FormatVersion, Scope: wire.Scope, Generation: wire.Generation,
		Index: wire.Index, Term: wire.Term, State: wire.State, Bodies: wire.Bodies,
		ConfState: raftpb.ConfState{Voters: wire.ConfState.Voters, Learners: wire.ConfState.Learners,
			VotersOutgoing: wire.ConfState.VotersOutgoing, LearnersNext: wire.ConfState.LearnersNext, AutoLeave: wire.ConfState.AutoLeave},
	}
	canonical, err := canonicalSnapshotManifest(decoded)
	if err != nil {
		return SnapshotManifest{}, err
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return SnapshotManifest{}, fmt.Errorf("%w: manifest 规范编码: %v", ErrSnapshotFormat, err)
	}
	if !bytes.Equal(encoded, payload) {
		return SnapshotManifest{}, fmt.Errorf("%w: 非规范 manifest", ErrSnapshotFormat)
	}
	return canonical, nil
}
