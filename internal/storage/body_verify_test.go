package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"reflect"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func bodyVerifyScope() logcodec.Scope {
	return logcodec.Scope{ClusterUID: "c", QueueUID: "q", OwnerGroupUID: "o", PartitionUID: "p"}
}
func bodyVerifyRecord(index uint64, ordinal uint32, payload []byte) []byte {
	data := make([]byte, bodyRecordOverhead+len(payload))
	binary.BigEndian.PutUint64(data[:8], uint64(len(payload)))
	binary.BigEndian.PutUint64(data[8:16], index)
	binary.BigEndian.PutUint32(data[16:20], ordinal)
	sum := sha256.Sum256(payload)
	copy(data[20:52], sum[:])
	copy(data[52:], payload)
	binary.BigEndian.PutUint32(data[len(data)-4:], crc32.Checksum(data[:len(data)-4], bodyCRCTable))
	return data
}
func bodyVerifyFixture(payloads ...[]byte) ([]byte, SnapshotBody, []BodyRef) {
	id := [16]byte{1}
	data := makeBodyHeader("p", id)
	var refs []BodyRef
	for i, payload := range payloads {
		index, ordinal := uint64(i+1), uint32(i)
		refs = append(refs, BodyRef{SegmentID: id, Offset: uint64(len(data)), Length: uint64(len(payload)),
			Checksum: sha256.Sum256(payload), EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: index, Ordinal: ordinal}}})
		data = append(data, bodyVerifyRecord(index, ordinal, payload)...)
	}
	return data, SnapshotBody{SegmentID: id, Size: uint64(len(data)), Checksum: sha256.Sum256(data)}, refs
}
func bodyVerifyCall(data []byte, expected SnapshotBody, refs []BodyRef, limits BodyVerifyLimits) (BodySegmentCheck, error) {
	scope := bodyVerifyScope()
	return VerifyBodySegment(BodySegmentSource{Reader: bytes.NewReader(data), Scope: scope, Size: uint64(len(data))}, scope, expected, refs, limits)
}
func bodyVerifyRequireError(t *testing.T, data []byte, expected SnapshotBody, refs []BodyRef, sentinel error) {
	t.Helper()
	check, err := bodyVerifyCall(data, expected, refs, DefaultBodyVerifyLimits())
	if !errors.Is(err, sentinel) || check != (BodySegmentCheck{}) {
		t.Fatalf("check=%+v err=%v", check, err)
	}
}

func TestBodyVerifyCompleteSegments(t *testing.T) {
	for _, payloads := range [][][]byte{nil, {nil}, {[]byte("first"), nil, []byte("orphan")}} {
		data, descriptor, refs := bodyVerifyFixture(payloads...)
		if len(refs) > 1 {
			refs = refs[:1]
		}
		check, err := bodyVerifyCall(data, descriptor, refs, DefaultBodyVerifyLimits())
		if err != nil || check.Scope != bodyVerifyScope() || check.Descriptor != descriptor ||
			check.Records != len(payloads) || check.References != len(refs) {
			t.Fatal(check, err)
		}
	}
	// 相同EntryID的完整物理记录及未引用记录允许存在，不引入状态唯一性规则。
	data, descriptor, refs := bodyVerifyFixture([]byte("a"))
	secondOffset := uint64(len(data))
	data = append(data, bodyVerifyRecord(1, 0, []byte("b"))...)
	descriptor.Size = uint64(len(data))
	descriptor.Checksum = sha256.Sum256(data)
	check, err := bodyVerifyCall(data, descriptor, refs, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 2 || check.References != 1 {
		t.Fatal(check, err)
	}
	second := refs[0]
	second.Offset = secondOffset
	second.Checksum = sha256.Sum256([]byte("b"))
	check, err = bodyVerifyCall(data, descriptor, []BodyRef{refs[0], second}, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 2 || check.References != 2 {
		t.Fatal("内容层擅自限制跨物理位置的EntryID", check, err)
	}
}

func TestBodyVerifyRecordCorruption(t *testing.T) {
	data, descriptor, _ := bodyVerifyFixture([]byte("payload"))
	for _, offset := range []int{0, 8, 12, 44, 60, 92 + 52, len(data) - 1} {
		t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
			bad := append([]byte(nil), data...)
			bad[offset] ^= 1
			desc := descriptor
			desc.Checksum = sha256.Sum256(bad)
			bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
		})
	}
	// CRC正确仍不得掩盖正文SHA错误。
	bad := append([]byte(nil), data...)
	bad[92+52] ^= 1
	binary.BigEndian.PutUint32(bad[len(bad)-4:], crc32.Checksum(bad[92:len(bad)-4], bodyCRCTable))
	desc := descriptor
	desc.Checksum = sha256.Sum256(bad)
	bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
	for _, length := range []uint64{maxBodyBytes + 1, ^uint64(0)} {
		bad := append([]byte(nil), data...)
		binary.BigEndian.PutUint64(bad[92:100], length)
		desc := descriptor
		desc.Checksum = sha256.Sum256(bad)
		bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
	}
	bad = append([]byte(nil), data...)
	binary.BigEndian.PutUint64(bad[100:108], 0)
	binary.BigEndian.PutUint32(bad[len(bad)-4:], crc32.Checksum(bad[92:len(bad)-4], bodyCRCTable))
	desc = descriptor
	desc.Checksum = sha256.Sum256(bad)
	bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
	for tail := 1; tail <= 55; tail++ {
		bad := append(append([]byte(nil), data...), make([]byte, tail)...)
		desc := descriptor
		desc.Size = uint64(len(bad))
		desc.Checksum = sha256.Sum256(bad)
		bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
	}
	for cut := 1; cut <= len(data)-92; cut++ {
		bad := append([]byte(nil), data[:len(data)-cut]...)
		if len(bad) == 92 {
			continue
		}
		desc := descriptor
		desc.Size = uint64(len(bad))
		desc.Checksum = sha256.Sum256(bad)
		bodyVerifyRequireError(t, bad, desc, nil, ErrBodyVerifyFormat)
	}
	oversized, oversizedDescriptor, _ := bodyVerifyFixture(bytes.Repeat([]byte{2}, maxBodyBytes+1))
	bodyVerifyRequireError(t, oversized, oversizedDescriptor, nil, ErrBodyVerifyFormat)
	wrong := descriptor
	wrong.Checksum[0] ^= 1
	bodyVerifyRequireError(t, data, wrong, nil, ErrBodyVerifyFormat)
	wrong = descriptor
	wrong.Size++
	bodyVerifyRequireError(t, data, wrong, nil, ErrBodyVerifyFormat)
}

func TestBodyVerifyReferenceBoundaries(t *testing.T) {
	innerPayload := []byte("embedded")
	inner := bodyVerifyRecord(7, 3, innerPayload)
	data, descriptor, refs := bodyVerifyFixture(inner)
	forged := BodyRef{SegmentID: descriptor.SegmentID, Offset: refs[0].Offset + 52, Length: uint64(len(innerPayload)),
		Checksum: sha256.Sum256(innerPayload), EntryID: queue.EntryID{PartitionUID: "p", Position: queue.Position{Index: 7, Ordinal: 3}}}
	bodyVerifyRequireError(t, data, descriptor, []BodyRef{forged}, ErrBodyVerifyFormat)
	valid := refs[0]
	for _, mutate := range []func(*BodyRef){
		func(r *BodyRef) { r.SegmentID[0]++ }, func(r *BodyRef) { r.Offset++ },
		func(r *BodyRef) { r.Offset = ^uint64(0) }, func(r *BodyRef) { r.Length++ },
		func(r *BodyRef) { r.Length = ^uint64(0) }, func(r *BodyRef) { r.Checksum[0]++ },
		func(r *BodyRef) { r.EntryID.Position.Index++ }, func(r *BodyRef) { r.EntryID.Position.Ordinal++ },
		func(r *BodyRef) { r.EntryID.PartitionUID = "other" },
	} {
		bad := valid
		mutate(&bad)
		bodyVerifyRequireError(t, data, descriptor, []BodyRef{bad}, ErrBodyVerifyFormat)
	}
	check, err := bodyVerifyCall(data, descriptor, refs, DefaultBodyVerifyLimits())
	if err != nil || check.References != 1 {
		t.Fatal(check, err)
	}
}

func TestBodyVerifyScopesAndDuplicates(t *testing.T) {
	data, descriptor, refs := bodyVerifyFixture([]byte("body"))
	scope := bodyVerifyScope()
	for _, change := range []func(*logcodec.Scope){
		func(s *logcodec.Scope) { s.ClusterUID = "other" }, func(s *logcodec.Scope) { s.QueueUID = "other" },
		func(s *logcodec.Scope) { s.OwnerGroupUID = "other" }, func(s *logcodec.Scope) { s.PartitionUID = "other" },
	} {
		other := scope
		change(&other)
		check, err := VerifyBodySegment(BodySegmentSource{bytes.NewReader(data), scope, uint64(len(data))}, other, descriptor, refs, DefaultBodyVerifyLimits())
		if !errors.Is(err, ErrBodyVerifyFormat) || check != (BodySegmentCheck{}) {
			t.Fatal(check, err)
		}
	}
	check, err := bodyVerifyCall(data, descriptor, []BodyRef{refs[0], refs[0]}, DefaultBodyVerifyLimits())
	if err != nil || check.References != 1 {
		t.Fatal(check, err)
	}
	conflict := refs[0]
	conflict.EntryID.Position.Ordinal++
	bodyVerifyRequireError(t, data, descriptor, []BodyRef{refs[0], conflict}, ErrBodyVerifyFormat)
	// 两份Scope标签同样被错误伪造无法由v1文件发现，可信来源是外部前提。
	other := scope
	other.ClusterUID = "other"
	check, err = VerifyBodySegment(BodySegmentSource{bytes.NewReader(data), other, uint64(len(data))}, other, descriptor, refs, DefaultBodyVerifyLimits())
	if err != nil || check.Scope != other {
		t.Fatal("不得声称段头认证完整Scope", check, err)
	}
}

type bodyVerifyReaderFunc func([]byte, int64) (int, error)

func (f bodyVerifyReaderFunc) ReadAt(p []byte, offset int64) (int, error) { return f(p, offset) }

func TestBodyVerifyLimitsAndInputOwnership(t *testing.T) {
	data, descriptor, refs := bodyVerifyFixture([]byte("a"), []byte("b"))
	input := []BodyRef{refs[1], refs[0], refs[0]}
	before := append([]BodyRef(nil), input...)
	check, err := bodyVerifyCall(data, descriptor, input, DefaultBodyVerifyLimits())
	if err != nil || check.References != 2 || !reflect.DeepEqual(input, before) {
		t.Fatal(check, err)
	}
	scope := bodyVerifyScope()
	calls := 0
	reader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) { calls++; return bytes.NewReader(data).ReadAt(p, offset) })
	for _, limits := range []BodyVerifyLimits{
		{MaxSegmentBytes: 92, MaxRecords: 10, MaxReferences: 10},
		{MaxSegmentBytes: bodySegmentTarget, MaxRecords: 10, MaxReferences: 2},
	} {
		check, err := VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, input, limits)
		if !errors.Is(err, ErrBodyVerifyLimit) || check != (BodySegmentCheck{}) || calls != 0 {
			t.Fatal(check, err, calls)
		}
	}
	limits := DefaultBodyVerifyLimits()
	limits.MaxRecords = 1
	check, err = bodyVerifyCall(data, descriptor, nil, limits)
	if !errors.Is(err, ErrBodyVerifyLimit) || check != (BodySegmentCheck{}) {
		t.Fatal(check, err)
	}
	for _, bad := range []BodyVerifyLimits{{}, {1<<30 + 1, 1, 1}, {92, 1<<25 + 1, 1}, {92, 1, 1<<20 + 1}} {
		check, err := bodyVerifyCall(data, descriptor, nil, bad)
		if !errors.Is(err, ErrBodyVerifyArgument) || check != (BodySegmentCheck{}) {
			t.Fatal(check, err)
		}
	}
	var nilReader *bytes.Reader
	check, err = VerifyBodySegment(BodySegmentSource{nilReader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyArgument) || check != (BodySegmentCheck{}) {
		t.Fatal(check, err)
	}
}

func TestBodyVerifyReaderFailures(t *testing.T) {
	data, descriptor, _ := bodyVerifyFixture([]byte("body"))
	scope := bodyVerifyScope()
	fault := errors.New("读故障")
	for _, test := range []struct {
		name            string
		reader          io.ReaderAt
		sentinel, cause error
	}{
		{"io", bodyVerifyReaderFunc(func([]byte, int64) (int, error) { return 0, fault }), ErrBodyVerifyIO, fault},
		{"payloadio", bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
			if offset >= 92+52 {
				return 0, fault
			}
			return bytes.NewReader(data).ReadAt(p, offset)
		}), ErrBodyVerifyIO, fault},
		{"eof", bodyVerifyReaderFunc(func([]byte, int64) (int, error) { return 0, io.EOF }), ErrBodyVerifyFormat, io.EOF},
		{"shortnil", bodyVerifyReaderFunc(func([]byte, int64) (int, error) { return 0, nil }), ErrBodyVerifyIO, io.ErrNoProgress},
	} {
		t.Run(test.name, func(t *testing.T) {
			check, err := VerifyBodySegment(BodySegmentSource{test.reader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
			if !errors.Is(err, test.sentinel) || !errors.Is(err, test.cause) || check != (BodySegmentCheck{}) {
				t.Fatal(check, err)
			}
		})
	}
	// 完整读取并包装的纯EOF合法；EOF和真实I/O故障合并时必须保留I/O分类。
	wrappedEOFReader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
		n, err := bytes.NewReader(data).ReadAt(p, offset)
		if offset == 0 && n == len(p) {
			return n, fmt.Errorf("包装的EOF: %w", io.EOF)
		}
		return n, err
	})
	check, err := VerifyBodySegment(BodySegmentSource{wrappedEOFReader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 1 {
		t.Fatal("完整读伴随包装EOF应成功", check, err)
	}
	joined := errors.Join(io.EOF, fault)
	// 即使返回长度违反合同，或尾部同时读到额外字节，真实I/O cause也不能丢失。
	for _, test := range []struct {
		name string
		tail bool
		n    int
		err  error
	}{
		{"header_negative_count", false, -1, fault},
		{"header_oversized_count", false, bodyHeaderSize + 1, fault},
		{"tail_negative_count", true, -1, fault},
		{"tail_oversized_count", true, 2, fault},
		{"tail_byte_io", true, 1, fault},
		{"tail_byte_joined_io", true, 1, joined},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
				if (!test.tail && offset == 0) || (test.tail && offset == int64(len(data))) {
					if test.n > 0 {
						p[0] = 1
					}
					return test.n, test.err
				}
				return bytes.NewReader(data).ReadAt(p, offset)
			})
			check, err := VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
			if !errors.Is(err, ErrBodyVerifyIO) || errors.Is(err, ErrBodyVerifyFormat) ||
				!errors.Is(err, fault) || check != (BodySegmentCheck{}) {
				t.Fatal("真实I/O cause和分类必须保留", check, err)
			}
		})
	}
	// 仅有额外字节和纯EOF时仍属于内容错误，不应误报为I/O失败。
	for _, probeErr := range []error{nil, io.EOF, fmt.Errorf("包装的EOF: %w", io.EOF)} {
		reader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
			if offset == int64(len(data)) {
				p[0] = 1
				return 1, probeErr
			}
			return bytes.NewReader(data).ReadAt(p, offset)
		})
		check, err := VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
		if !errors.Is(err, ErrBodyVerifyFormat) || errors.Is(err, ErrBodyVerifyIO) || check != (BodySegmentCheck{}) {
			t.Fatal("单独的额外字节属于内容错误", check, err)
		}
	}
	for _, reader := range []bodyVerifyReaderFunc{
		func(p []byte, offset int64) (int, error) {
			n, _ := bytes.NewReader(data).ReadAt(p, offset)
			if offset == 0 {
				return n, joined
			}
			return n, nil
		},
		func(p []byte, offset int64) (int, error) {
			if offset == 0 {
				return 1, joined
			}
			return bytes.NewReader(data).ReadAt(p, offset)
		},
	} {
		check, err = VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
		if !errors.Is(err, ErrBodyVerifyIO) || !errors.Is(err, fault) || check != (BodySegmentCheck{}) {
			t.Fatal("EOF与真实I/O cause不得降级为内容截断", check, err)
		}
	}
	// 已声明的完整范围仍须探测EOF；伪造Size不能隐藏额外尾部。
	extra := append(append([]byte(nil), data...), 1)
	check, err = VerifyBodySegment(BodySegmentSource{bytes.NewReader(extra), scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyFormat) || check != (BodySegmentCheck{}) {
		t.Fatal(check, err)
	}
	reader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
		if offset == int64(len(data)) {
			return 0, fault
		}
		return bytes.NewReader(data).ReadAt(p, offset)
	})
	check, err = VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyIO) || !errors.Is(err, fault) || check != (BodySegmentCheck{}) {
		t.Fatal(check, err)
	}
	joinedReader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
		if offset == int64(len(data)) {
			return 0, errors.Join(io.EOF, fault)
		}
		return bytes.NewReader(data).ReadAt(p, offset)
	})
	check, err = VerifyBodySegment(BodySegmentSource{joinedReader, scope, uint64(len(data))}, scope, descriptor, nil, DefaultBodyVerifyLimits())
	if !errors.Is(err, ErrBodyVerifyIO) || !errors.Is(err, fault) || check != (BodySegmentCheck{}) {
		t.Fatal("尾部探测不得吞掉EOF之外的I/O cause", check, err)
	}
}

func TestBodyVerifyStreamingBuffers(t *testing.T) {
	data, descriptor, refs := bodyVerifyFixture(bytes.Repeat([]byte{7}, maxBodyBytes))
	scope := bodyVerifyScope()
	maxRead := 0
	base := bytes.NewReader(data)
	reader := bodyVerifyReaderFunc(func(p []byte, offset int64) (int, error) {
		if len(p) > maxRead {
			maxRead = len(p)
		}
		return base.ReadAt(p, offset)
	})
	check, err := VerifyBodySegment(BodySegmentSource{reader, scope, uint64(len(data))}, scope, descriptor, refs, DefaultBodyVerifyLimits())
	if err != nil || check.Records != 1 || check.References != 1 || maxRead > 64*1024 {
		t.Fatal(check, err, maxRead)
	}
}

func FuzzBodyVerifySegment(f *testing.F) {
	empty, _, _ := bodyVerifyFixture()
	full, _, _ := bodyVerifyFixture([]byte("seed"))
	f.Add(empty)
	f.Add(full)
	f.Add(full[:len(full)-1])
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 65536 {
			t.Skip()
		}
		expected := SnapshotBody{SegmentID: [16]byte{1}, Size: uint64(len(data)), Checksum: sha256.Sum256(data)}
		check, err := bodyVerifyCall(data, expected, nil, BodyVerifyLimits{65536, 2048, 64})
		if err != nil {
			if check != (BodySegmentCheck{}) {
				t.Fatal("失败返回部分证据", check)
			}
			if !errors.Is(err, ErrBodyVerifyArgument) && !errors.Is(err, ErrBodyVerifyLimit) && !errors.Is(err, ErrBodyVerifyFormat) && !errors.Is(err, ErrBodyVerifyIO) {
				t.Fatal(err)
			}
		} else if check.Scope != bodyVerifyScope() || check.Descriptor != expected || check.References != 0 || check.Records > 2048 {
			t.Fatal(check)
		}
	})
}
