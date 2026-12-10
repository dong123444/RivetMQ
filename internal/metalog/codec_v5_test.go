package metalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

func catalogV5Frame() Frame {
	command := meta.Command{
		Kind: meta.CmdEnableControlCatalog, ClusterUID: "cluster-catalog", MetaGroupUID: "meta-catalog",
		Admin: &meta.AdminContext{ActionID: "enable-catalog", Principal: "operator", Reason: "enable control catalog", RequestID: "request-catalog", Source: "test", ObservedWallTime: "2026-10-29T00:00:00Z"},
		EnableControlCatalog: &meta.EnableControlCatalogInput{
			ExpectedFeatureRevision: 0,
			Attributes: []meta.NodeAttributes{
				{NodeUID: "node-a", NodeRevision: 3, Roles: meta.NodeRoleController | meta.NodeRoleData, FaultDomain: "zone-a"},
				{NodeUID: "node-b", NodeRevision: 5, Roles: meta.NodeRoleData, FaultDomain: "zone-b"},
			},
		},
	}
	return Frame{
		Scope:   Scope{ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID},
		Origin:  Origin{ReplicaID: 7, RunID: [16]byte{1, 2, 3}, Sequence: 9},
		Command: command,
	}
}

func rewriteV5Payload(encoded, payload []byte) []byte {
	frame := make([]byte, frameHeaderSize+len(payload))
	copy(frame[:frameHeaderSize], encoded[:frameHeaderSize])
	binary.BigEndian.PutUint32(frame[10:14], uint32(len(payload)))
	digest := sha256.Sum256(payload)
	copy(frame[14:46], digest[:])
	copy(frame[frameHeaderSize:], payload)
	return frame
}

func TestCatalogV5Codec(t *testing.T) {
	frame := catalogV5Frame()
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码目录启用命令: %v", err)
	}
	if version := binary.BigEndian.Uint16(encoded[8:10]); version != 5 {
		t.Fatalf("版本=%d，期望v5", version)
	}
	var wire struct {
		Command map[string]json.RawMessage `json:"Command"`
	}
	if err := json.Unmarshal(encoded[frameHeaderSize:], &wire); err != nil {
		t.Fatal(err)
	}
	wantFields := []string{"Kind", "ClusterUID", "MetaGroupUID", "Admin", "EnableControlCatalog"}
	if len(wire.Command) != len(wantFields) {
		t.Fatalf("v5命令字段数=%d，期望=%d: %v", len(wire.Command), len(wantFields), wire.Command)
	}
	for _, field := range wantFields {
		if _, ok := wire.Command[field]; !ok {
			t.Errorf("v5命令缺少冻结字段 %s", field)
		}
	}

	frame.Command.EnableControlCatalog.Attributes[0].FaultDomain = "mutated-after-encode"
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("解码目录启用命令: %v", err)
	}
	if decoded.Command.Kind != meta.CmdEnableControlCatalog || decoded.Command.EnableControlCatalog == nil {
		t.Fatalf("解码命令类型错误: %+v", decoded.Command)
	}
	if got := decoded.Command.EnableControlCatalog.Attributes[0].FaultDomain; got != "zone-a" {
		t.Fatalf("编码结果受调用方切片别名影响: FaultDomain=%q", got)
	}
	reencoded, err := Encode(decoded)
	if err != nil || !bytes.Equal(reencoded, encoded) {
		t.Fatalf("v5往返编码不稳定: err=%v", err)
	}
	decoded.Command.EnableControlCatalog.Attributes[0].FaultDomain = "mutated-after-decode"
	again, err := Decode(encoded)
	if err != nil || again.Command.EnableControlCatalog.Attributes[0].FaultDomain != "zone-a" {
		t.Fatalf("解码结果与帧存在别名: err=%v", err)
	}

	for _, version := range []uint16{frameVersionV1, frameVersionV2, frameVersionV3, frameVersionV4} {
		wrongVersion := bytes.Clone(encoded)
		binary.BigEndian.PutUint16(wrongVersion[8:10], version)
		if _, err := Decode(wrongVersion); err == nil {
			t.Errorf("旧v%d版本接受了目录启用命令", version)
		}
	}
	old, err := Encode(v4ReplacementFrame())
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint16(old[8:10], 5)
	if _, err := Decode(old); err == nil {
		t.Fatal("v5版本接受了旧命令")
	}
}

func TestCatalogV5FrozenBaseline(t *testing.T) {
	const wantFrameHex = "52564d514d54413100050000029e62e91da728fe677d44041611179e5b3c1aa6be5e05f2cbec9a4f0014bd29c2a07b2253636f7065223a7b22436c7573746572554944223a22636c75737465722d636174616c6f67222c224d65746147726f7570554944223a226d6574612d636174616c6f67227d2c224f726967696e223a7b225265706c6963614944223a372c2252756e4944223a5b312c322c332c302c302c302c302c302c302c302c302c302c302c302c302c305d2c2253657175656e6365223a397d2c22496e697469616c5065657273223a6e756c6c2c22436f6d6d616e64223a7b224b696e64223a22454e41424c455f434f4e54524f4c5f434154414c4f47222c22436c7573746572554944223a22636c75737465722d636174616c6f67222c224d65746147726f7570554944223a226d6574612d636174616c6f67222c2241646d696e223a7b22416374696f6e4944223a22656e61626c652d636174616c6f67222c225072696e636970616c223a226f70657261746f72222c22526561736f6e223a22656e61626c6520636f6e74726f6c20636174616c6f67222c22526571756573744944223a22726571756573742d636174616c6f67222c22536f75726365223a2274657374222c224f6273657276656457616c6c54696d65223a22323032362d31302d32395430303a30303a30305a227d2c22456e61626c65436f6e74726f6c436174616c6f67223a7b224578706563746564466561747572655265766973696f6e223a302c2241747472696275746573223a5b7b224e6f6465554944223a226e6f64652d61222c224e6f64655265766973696f6e223a332c22526f6c6573223a332c224661756c74446f6d61696e223a227a6f6e652d61227d2c7b224e6f6465554944223a226e6f64652d62222c224e6f64655265766973696f6e223a352c22526f6c6573223a322c224661756c74446f6d61696e223a227a6f6e652d62227d5d7d7d7d"
	const wantAdminFingerprint = "0e93de1f2ea81f544d4cd34a9e8cbc043b538ed0bb376925f1b859ada1c41d94"
	frame := catalogV5Frame()
	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("编码目录启用命令: %v", err)
	}
	fingerprint, err := meta.AdminFingerprint(frame.Command)
	if err != nil {
		t.Fatalf("计算目录启用命令指纹: %v", err)
	}
	if got := hex.EncodeToString(encoded); got != wantFrameHex {
		t.Fatalf("v5冻结帧发生变化: got=%s", got)
	}
	if got := hex.EncodeToString(fingerprint[:]); got != wantAdminFingerprint {
		t.Fatalf("目录启用AdminFingerprint发生变化: got=%s", got)
	}
}

func TestCatalogV5RejectsInvalidFrames(t *testing.T) {
	encoded, err := Encode(catalogV5Frame())
	if err != nil {
		t.Fatalf("编码目录启用命令: %v", err)
	}
	payload := bytes.Clone(encoded[frameHeaderSize:])
	unknown := bytes.Replace(payload, []byte(`"Command":{`), []byte(`"Command":{"Unknown":1,`), 1)
	duplicate := bytes.Replace(payload, []byte(`"Scope":`), []byte(`"Scope":{"ClusterUID":"cluster-catalog","MetaGroupUID":"meta-catalog"},"Scope":`), 1)
	wrongScope := bytes.Replace(payload, []byte(`"ClusterUID":"cluster-catalog"`), []byte(`"ClusterUID":"other-cluster"`), 1)
	wrongOrigin := bytes.Replace(payload, []byte(`"ReplicaID":7`), []byte(`"ReplicaID":0`), 1)
	wrongKind := bytes.Replace(payload, []byte(`"ENABLE_CONTROL_CATALOG"`), []byte(`"UPDATE_NODE_ENDPOINTS"`), 1)
	trailing := append(bytes.Clone(payload), []byte(` {}`)...)
	noncanonical := append(bytes.Clone(payload), ' ')
	for name, mutated := range map[string][]byte{
		"未知字段":     unknown,
		"重复字段":     duplicate,
		"作用域错配":    wrongScope,
		"来源无效":     wrongOrigin,
		"命令kind错配": wrongKind,
		"额外JSON值":  trailing,
		"非规范JSON":  noncanonical,
	} {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(mutated, payload) {
				t.Fatal("测试变体没有实际改变载荷")
			}
			if _, err := Decode(rewriteV5Payload(encoded, mutated)); err == nil {
				t.Fatalf("解码器接受了%s", name)
			}
		})
	}
	badDigest := bytes.Clone(encoded)
	badDigest[14] ^= 0x80
	if _, err := Decode(badDigest); err == nil {
		t.Fatal("解码器接受错误摘要")
	}

	tooMany := catalogV5Frame()
	tooMany.Command.EnableControlCatalog.Attributes = make([]meta.NodeAttributes, 1025)
	if _, err := Encode(tooMany); err == nil {
		t.Fatal("编码器接受超过1024项的目录属性")
	}
	tooManyPayload, err := json.Marshal(wireFrameV5{
		Scope: tooMany.Scope, Origin: tooMany.Origin,
		Command: freezeV5(tooMany.Command),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, variant := range []struct {
		name         string
		replacements [][2]string
	}{
		{
			name:         "ASCII大小写折叠",
			replacements: [][2]string{{`"Command":`, `"command":`}, {`"EnableControlCatalog":`, `"enablecontrolcatalog":`}, {`"Attributes":`, `"attributes":`}},
		},
		{
			name:         "混合大小写折叠",
			replacements: [][2]string{{`"Command":`, `"cOmMaNd":`}, {`"EnableControlCatalog":`, `"eNaBlEcOnTrOlCaTaLoG":`}, {`"Attributes":`, `"aTtRiBuTeS":`}},
		},
		{
			name:         "Unicode简单折叠",
			replacements: [][2]string{{`"Attributes":`, `"Attributeſ":`}},
		},
	} {
		t.Run(variant.name, func(t *testing.T) {
			mutated := string(tooManyPayload)
			if !strings.Contains(mutated, `"NodeRevision":0`) {
				t.Fatal("测试载荷缺少NodeRevision字段")
			}
			mutated = strings.Replace(mutated, `"NodeRevision":0`, `"NodeRevision":"invalid"`, 1)
			for _, replacement := range variant.replacements {
				if !strings.Contains(mutated, replacement[0]) {
					t.Fatalf("测试载荷缺少字段名 %s", replacement[0])
				}
				mutated = strings.Replace(mutated, replacement[0], replacement[1], 1)
			}
			_, err := Decode(rewriteV5Payload(encoded, []byte(mutated)))
			if err == nil || !strings.Contains(err.Error(), "目录属性数超过上限") {
				t.Fatalf("预扫描未在JSON结构体解码前报告属性数量超限: err=%v", err)
			}
		})
	}
	tooManyFrame := make([]byte, frameHeaderSize+len(tooManyPayload))
	copy(tooManyFrame[:8], frameMagic[:])
	binary.BigEndian.PutUint16(tooManyFrame[8:10], frameVersionV5)
	binary.BigEndian.PutUint32(tooManyFrame[10:14], uint32(len(tooManyPayload)))
	tooManyDigest := sha256.Sum256(tooManyPayload)
	copy(tooManyFrame[14:46], tooManyDigest[:])
	copy(tooManyFrame[frameHeaderSize:], tooManyPayload)
	if _, err := Decode(tooManyFrame); err == nil {
		t.Fatal("解码器在属性列表预扫描中接受超过1024项的目录属性")
	}
	tooLarge := catalogV5Frame()
	tooLarge.Command.EnableControlCatalog.Attributes[0].FaultDomain = strings.Repeat("x", MaxPayloadBytes)
	if _, err := Encode(tooLarge); err == nil {
		t.Fatal("编码器接受超过帧上限的故障域文本")
	}
}
