package apicontract

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

func TestEnvelopeRejectsDuplicateHeaders(t *testing.T) {
	wire := &apiv1.MessageEnvelope{
		MessageId: "m",
		Headers:   []*apiv1.Header{{Key: "a", Value: "1"}, {Key: "a", Value: "2"}},
	}
	if _, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("重复 header 必须明确拒绝: %v", err)
	}
}

func TestEnvelopeRejectsOversizedBodyBeforeCopyingIt(t *testing.T) {
	body := make([]byte, 8<<20)
	wire := &apiv1.MessageEnvelope{MessageId: "m", Body: body}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("超限信封必须返回预算错误: %v", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 1<<20 {
		t.Fatalf("拒绝超限信封前不应复制大 body，调用增量分配 %d 字节", allocated)
	}
}

func TestEnvelopeCanonicalizesHeadersAndClonesSource(t *testing.T) {
	wire := &apiv1.MessageEnvelope{
		MessageId:  "消息",
		Headers:    []*apiv1.Header{{Key: "z", Value: "末"}, {Key: "a", Value: "首"}},
		Body:       []byte("body"),
		ProducedAt: "2026-10-15T10:00:00+09:00",
	}
	got, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
	if err != nil {
		t.Fatalf("规范信封失败: %v", err)
	}
	wire.Headers[0].Value = "changed"
	wire.Body[0] = 'X'
	internal := got.Envelope()
	if internal.Metadata.Headers[0].Key != "a" || internal.Metadata.Headers[1].Key != "z" {
		t.Fatalf("header 未按 key 排序: %#v", internal.Metadata.Headers)
	}
	if internal.Metadata.Headers[1].Value != "末" || string(internal.Body) != "body" {
		t.Fatalf("规范值与输入发生别名: %#v", internal)
	}
	if internal.Metadata.ProducedAt != "2026-10-15T01:00:00Z" {
		t.Fatalf("时间未规范为 UTC: %q", internal.Metadata.ProducedAt)
	}
}

func TestEnvelopeRejectsTraceStateWithoutTraceParent(t *testing.T) {
	wire := &apiv1.MessageEnvelope{MessageId: "m", TraceState: "vendor=value"}
	if _, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("缺少 traceparent 时 tracestate 必须拒绝: %v", err)
	}
}

func TestTraceStateW3CGrammarReview(t *testing.T) {
	const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tests := []struct {
		name       string
		traceState string
		wantError  bool
	}{
		{name: "数字租户键合法", traceState: "1@vendor=value"},
		{name: "值首空格合法且保留", traceState: "vendor= value"},
		{name: "键前空格非法", traceState: "vendor =value", wantError: true},
		{name: "值前TAB非法", traceState: "vendor=\tvalue", wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wire := &apiv1.MessageEnvelope{MessageId: "m", TraceParent: traceParent, TraceState: test.traceState}
			_, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
			if test.wantError && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("非法 tracestate 必须拒绝: %v", err)
			}
			if !test.wantError && err != nil {
				t.Fatalf("合法 tracestate 被拒绝: %v", err)
			}
		})
	}
}

func TestEnvelopeTextFieldByteBoundaries(t *testing.T) {
	tests := []struct {
		name    string
		wire    *apiv1.MessageEnvelope
		max     uint32
		wantErr bool
	}{
		{name: "message id 空", wire: &apiv1.MessageEnvelope{}, wantErr: true},
		{name: "message id 1字节", wire: &apiv1.MessageEnvelope{MessageId: "m"}},
		{name: "message id 128字节unicode", wire: &apiv1.MessageEnvelope{MessageId: strings.Repeat("é", 64)}},
		{name: "message id 129字节", wire: &apiv1.MessageEnvelope{MessageId: strings.Repeat("é", 64) + "a"}, wantErr: true},
		{name: "routing key 256字节", wire: &apiv1.MessageEnvelope{MessageId: "m", RoutingKey: strings.Repeat("r", 256)}},
		{name: "routing key 257字节", wire: &apiv1.MessageEnvelope{MessageId: "m", RoutingKey: strings.Repeat("r", 257)}, wantErr: true},
		{name: "content type 128字节", wire: &apiv1.MessageEnvelope{MessageId: "m", ContentType: strings.Repeat("c", 128)}},
		{name: "content type 129字节", wire: &apiv1.MessageEnvelope{MessageId: "m", ContentType: strings.Repeat("c", 129)}, wantErr: true},
		{name: "correlation id 128字节", wire: &apiv1.MessageEnvelope{MessageId: "m", CorrelationId: strings.Repeat("i", 128)}},
		{name: "correlation id 129字节", wire: &apiv1.MessageEnvelope{MessageId: "m", CorrelationId: strings.Repeat("i", 129)}, wantErr: true},
		{name: "零预算", wire: &apiv1.MessageEnvelope{MessageId: "m"}, max: 0, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			max := test.max
			if max == 0 && test.name != "零预算" {
				max = DefaultMaxMessageBytes
			}
			_, err := NormalizeEnvelope(test.wire, max)
			if test.wantErr && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("输入应以参数错误拒绝: %v", err)
			}
			if !test.wantErr && err != nil {
				t.Fatalf("边界输入应接受: %v", err)
			}
		})
	}
}

func TestEnvelopeHeaderByteBoundaries(t *testing.T) {
	tests := []struct {
		name    string
		headers []*apiv1.Header
		wantErr bool
	}{
		{name: "64项", headers: testHeaders(64)},
		{name: "65项", headers: testHeaders(65), wantErr: true},
		{name: "key 64字节", headers: []*apiv1.Header{{Key: strings.Repeat("a", 63) + "1"}}},
		{name: "key 65字节", headers: []*apiv1.Header{{Key: strings.Repeat("a", 65)}}, wantErr: true},
		{name: "value 4096字节", headers: []*apiv1.Header{{Key: "k", Value: strings.Repeat("v", 4096)}}},
		{name: "value 4097字节", headers: []*apiv1.Header{{Key: "k", Value: strings.Repeat("v", 4097)}}, wantErr: true},
		{name: "累计16384字节", headers: headersWithTotal(4032)},
		{name: "累计16385字节", headers: headersWithTotal(4033), wantErr: true},
		{name: "保留前缀", headers: []*apiv1.Header{{Key: "rivetmq.internal"}}, wantErr: true},
		{name: "大写键", headers: []*apiv1.Header{{Key: "Bad"}}, wantErr: true},
		{name: "非法UTF8值", headers: []*apiv1.Header{{Key: "k", Value: string([]byte{0xff})}}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wire := &apiv1.MessageEnvelope{MessageId: "m", Headers: test.headers}
			_, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
			if test.wantErr && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("header 输入应以参数错误拒绝: %v", err)
			}
			if !test.wantErr && err != nil {
				t.Fatalf("header 边界应接受: %v", err)
			}
		})
	}
}

func testHeaders(count int) []*apiv1.Header {
	headers := make([]*apiv1.Header, count)
	for i := range headers {
		headers[i] = &apiv1.Header{Key: fmt.Sprintf("h%d", i)}
	}
	return headers
}

func headersWithTotal(lastValueBytes int) []*apiv1.Header {
	headers := make([]*apiv1.Header, 4)
	for i := range headers {
		valueLength := 4032
		if i == len(headers)-1 {
			valueLength = lastValueBytes
		}
		headers[i] = &apiv1.Header{Key: fmt.Sprintf("%063d-", i), Value: strings.Repeat("v", valueLength)}
	}
	return headers
}

func TestEnvelopeTraceContextBoundaries(t *testing.T) {
	const validParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	zeroTraceID := "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
	zeroSpanID := "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"
	tests := []struct {
		name        string
		traceParent string
		traceState  string
		wantErr     bool
	}{
		{name: "v00有效", traceParent: validParent},
		{name: "版本非法", traceParent: "01" + validParent[2:], wantErr: true},
		{name: "trace id全零", traceParent: zeroTraceID, wantErr: true},
		{name: "span id全零", traceParent: zeroSpanID, wantErr: true},
		{name: "tracestate 32项", traceParent: validParent, traceState: traceStateEntries(32)},
		{name: "tracestate 33项", traceParent: validParent, traceState: traceStateEntries(33), wantErr: true},
		{name: "tracestate 512字节", traceParent: validParent, traceState: "a=x" + strings.Repeat(" ", 509)},
		{name: "tracestate 513字节", traceParent: validParent, traceState: "a=x" + strings.Repeat(" ", 510), wantErr: true},
		{name: "重复key", traceParent: validParent, traceState: "vendor=a,vendor=b", wantErr: true},
		{name: "多租户键最大合法", traceParent: validParent, traceState: strings.Repeat("1", 241) + "@" + "v" + strings.Repeat("x", 13) + "=ok"},
		{name: "多租户tenant超限", traceParent: validParent, traceState: strings.Repeat("1", 242) + "@v=ok", wantErr: true},
		{name: "多租户system超限", traceParent: validParent, traceState: "tenant@" + "v" + strings.Repeat("x", 14) + "=ok", wantErr: true},
		{name: "system含TAB", traceParent: validParent, traceState: "tenant@ven\tdor=ok", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wire := &apiv1.MessageEnvelope{MessageId: "m", TraceParent: test.traceParent, TraceState: test.traceState}
			_, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
			if test.wantErr && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("trace context 应以参数错误拒绝: %v", err)
			}
			if !test.wantErr && err != nil {
				t.Fatalf("trace context 边界应接受: %v", err)
			}
		})
	}
}

func traceStateEntries(count int) string {
	entries := make([]string, count)
	for i := range entries {
		entries[i] = fmt.Sprintf("v%d=x", i)
	}
	return strings.Join(entries, ",")
}

func TestEnvelopeRejectsInvalidProducedAt(t *testing.T) {
	wire := &apiv1.MessageEnvelope{MessageId: "m", ProducedAt: "2026-02-30T00:00:00Z"}
	if _, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("无效 produced_at 必须拒绝: %v", err)
	}
}

func TestEnvelopeReturnedAccessorsDoNotAlias(t *testing.T) {
	wire := &apiv1.MessageEnvelope{
		MessageId: "m", Headers: []*apiv1.Header{{Key: "x", Value: "value"}}, Body: []byte("body"),
	}
	got, err := NormalizeEnvelope(wire, DefaultMaxMessageBytes)
	if err != nil {
		t.Fatalf("规范信封失败: %v", err)
	}
	internal := got.Envelope()
	internal.Metadata.Headers[0].Value = "mutated"
	internal.Body[0] = 'X'
	protoValue := got.Proto()
	protoValue.Headers[0].Value = "changed"
	protoValue.Body[0] = 'Y'
	again := got.Envelope()
	if again.Metadata.Headers[0].Value != "value" || string(again.Body) != "body" {
		t.Fatalf("accessor 返回值修改了规范信封: %#v", again)
	}
}
