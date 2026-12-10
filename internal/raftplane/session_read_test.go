package raftplane

import (
	"bytes"
	"crypto/ed25519"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestSessionReadProofBindsEntireRequest(t *testing.T) {
	for name, mutate := range map[string]func(*SessionRequest){
		"nonce":      func(r *SessionRequest) { r.Bootstrap.Nonce[0]++; r.Control.Nonce = r.Bootstrap.Nonce },
		"controller": func(r *SessionRequest) { r.Bootstrap.ToNodeUID = "c"; r.Bootstrap.ControllerReplicaID = 3 },
		"bootstrap":  func(r *SessionRequest) { r.Bootstrap.MetaBootstrapDigest[0]++ },
		"resource":   func(r *SessionRequest) { r.Control.Authority.QueueUIDs = []queue.QueueUID{"foreign"} },
		"use":        func(r *SessionRequest) { r.Control.Authority.Use = meta.AuthorityData },
		"other private key": func(r *SessionRequest) {
			digest, _ := SessionReadDigest(*r)
			r.ReadProofSignature = ed25519.Sign(ed25519.NewKeyFromSeed(bytes.Repeat([]byte{8}, 32)), meta.ServiceSessionReadSigningBytes(digest))
		},
		"signature": func(r *SessionRequest) { r.ReadProofSignature[0]++ },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := sessionFixture(ControlAuthority)
			if err := r.Validate(); err != nil {
				t.Fatal("合法读证明基线失败", err)
			}
			mutate(&r)
			if err := r.validatePayload(); err != nil {
				t.Fatal("反例破坏了非签名输入形状", err)
			}
			if r.Validate() == nil {
				t.Fatal("读证明未绑定完整请求或当前私钥")
			}
		})
	}
	r, _ := sessionFixture(ControlRegisterService)
	r.ReadProofSignature = make([]byte, 64)
	if r.Validate() == nil {
		t.Fatal("写会话接受混合读证明")
	}
}
