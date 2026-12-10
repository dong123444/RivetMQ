package logcodec

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

// 独立字段夹具在新增类型之前也能运行，证明v4当前确实未被接受。
func serviceFenceFixturePayload(t *testing.T) []byte {
	t.Helper()
	type token struct {
		ClusterUID, MetaGroupUID, NodeUID string
		Epoch                             uint64
		BootID                            [16]byte
		PublicKey                         [32]byte
	}
	input := struct {
		Token         token
		ClaimActionID string
		ClaimPosition queue.Position
	}{token{"cluster", "meta", "node", 1, [16]byte{1}, [32]byte{2}}, "claim", queue.Position{Index: 8}}
	dto := struct {
		Kind         string
		Scope        Scope
		Origin       Origin
		ServiceFence any
	}{"SERVICE_FENCE", validScope(), Origin{ReplicaID: 1, RunID: [16]byte{1}, Sequence: 2}, input}
	payload, err := json.Marshal(dto)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestServiceFenceCodecAcceptsV4Marker(t *testing.T) {
	frame, err := Decode(makeFrame(4, serviceFenceFixturePayload(t)))
	if err != nil || string(frame.Kind) != "SERVICE_FENCE" {
		t.Fatalf("合法v4围栏帧应可解码: %+v %v", frame, err)
	}
}

func validServiceFenceFrame(t *testing.T) Frame {
	t.Helper()
	f, err := Decode(makeFrame(4, serviceFenceFixturePayload(t)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestServiceFenceCodecRoundTripAndClone(t *testing.T) {
	f := validServiceFenceFrame(t)
	encoded, err := Encode(f)
	if err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint16(encoded[8:10]) != 4 {
		t.Fatal("marker版本不是4")
	}
	got, err := Decode(encoded)
	if err != nil || !reflect.DeepEqual(f, got) {
		t.Fatalf("围栏往返不符: %+v %v", got, err)
	}
	cloned := cloneFrame(f)
	cloned.ServiceFence.Token.Epoch++
	if f.ServiceFence.Token.Epoch != 1 {
		t.Fatal("clone共享围栏指针")
	}
	got.ServiceFence.Token.PublicKey[0]++
	if f.ServiceFence.Token.PublicKey[0] != 2 {
		t.Fatal("decode共享围栏指针")
	}
}

func TestServiceFenceCodecRejectsMalformedAndWrongVersions(t *testing.T) {
	payload := serviceFenceFixturePayload(t)
	nullPayload := append(append([]byte(nil), payload[:bytes.Index(payload, []byte(`"ServiceFence":`))]...), []byte(`"ServiceFence":null}`)...)
	bad := map[string][]byte{
		"未知":       append([]byte(`{"extra":1,`), payload[1:]...),
		"重复":       bytes.Replace(payload, []byte(`"Epoch":1`), []byte(`"Epoch":1,"Epoch":1`), 1),
		"尾随":       append(append([]byte(nil), payload...), []byte(`{}`)...),
		"非规范":      append(append([]byte(nil), payload...), ' '),
		"混载":       append([]byte(`{"Command":null,`), payload[1:]...),
		"非marker":  bytes.Replace(payload, []byte(`"SERVICE_FENCE"`), []byte(`"COMMAND"`), 1),
		"空payload": nullPayload,
		"scope空白":  bytes.Replace(payload, []byte(`"QueueUID":"queue"`), []byte(`"QueueUID":" queue"`), 1),
		"跨cluster": bytes.Replace(payload, []byte(`"ClusterUID":"cluster"`), []byte(`"ClusterUID":"other"`), 1),
		"超过预算":     []byte(strings.Repeat(" ", MaxServiceFencePayloadBytes+1)),
	}
	for name, p := range bad {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(p, payload) {
				t.Fatal("篡改夹具未生效")
			}
			if _, err := Decode(makeFrame(4, p)); err == nil {
				t.Fatal("非法marker被接受")
			} else if name == "超过预算" && !strings.Contains(err.Error(), "16KiB") {
				t.Fatalf("应在JSON分配前按16KiB预算拒绝: %v", err)
			}
		})
	}
	for _, v := range []uint16{1, 2, 3, 5} {
		if _, err := Decode(makeFrame(v, payload)); err == nil {
			t.Fatalf("错误版本%d接受marker", v)
		}
	}
	for name, p := range map[string][]byte{"截断": makeFrame(4, payload)[:frameHeaderBytes+2], "校验和": makeFrame(4, payload)} {
		if name == "校验和" {
			p[len(p)-1] ^= 1
		}
		if _, err := Decode(p); err == nil {
			t.Fatalf("%s未拒绝", name)
		}
	}
}

func TestServiceFenceCodecMaxTextBudgetAndVersionIsolation(t *testing.T) {
	f := validServiceFenceFrame(t)
	text := strings.Repeat("<", 128)
	f.Scope = Scope{ClusterUID: text, QueueUID: queue.QueueUID(text), OwnerGroupUID: queue.OwnerGroupUID(text), PartitionUID: queue.PartitionUID(text)}
	f.ServiceFence.Token.ClusterUID, f.ServiceFence.Token.MetaGroupUID, f.ServiceFence.Token.NodeUID = text, text, text
	f.ServiceFence.ClaimActionID = text
	encoded, err := Encode(f)
	if err != nil || len(encoded)-frameHeaderBytes > MaxServiceFencePayloadBytes {
		t.Fatalf("最大规范文本编码失败或越界: %v", err)
	}
	if got, err := Decode(encoded); err != nil || !reflect.DeepEqual(f, got) {
		t.Fatalf("最大规范文本不能往返: %v", err)
	}
	for _, old := range []Frame{validGenesisFrame(), validPublishFrame(), validBatchPublishFrame(1, 1)} {
		encoded, err := Encode(old)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Decode(makeFrame(4, encoded[frameHeaderBytes:])); err == nil {
			t.Fatalf("旧族%s不能借v4通路解码", old.Kind)
		}
	}
}

func TestServiceFenceCodecRejectsInvalidFrameBeforeEncoding(t *testing.T) {
	for name, change := range map[string]func(*Frame){
		"空marker": func(f *Frame) { f.ServiceFence = nil }, "零Origin": func(f *Frame) { f.Origin = Origin{} }, "跨cluster": func(f *Frame) { f.ServiceFence.Token.ClusterUID = "other" }, "长scope": func(f *Frame) { f.Scope.QueueUID = queue.QueueUID(strings.Repeat("q", 129)) }, "空白scope": func(f *Frame) { f.Scope.OwnerGroupUID = " owner" }, "无效key": func(f *Frame) { f.ServiceFence.Token.PublicKey = [32]byte{} },
		"混Genesis": func(f *Frame) { f.Genesis = validGenesisFrame().Genesis }, "混Command": func(f *Frame) { f.Command = validPublishFrame().Command }, "混Batch": func(f *Frame) { f.Batch = validBatchPublishFrame(1, 1).Batch }, "混Claim": func(f *Frame) { f.Claim = &queue.ClaimBatchCommand{} },
	} {
		t.Run(name, func(t *testing.T) {
			f := validServiceFenceFrame(t)
			change(&f)
			if _, err := Encode(f); err == nil {
				t.Fatal("非法frame被编码")
			}
		})
	}
}
