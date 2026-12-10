package auth

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestAPIKeyCanonicalEncoding(t *testing.T) {
	k, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	raw := k.Reveal()
	id, hash, err := ParseAPIKey(raw)
	if err != nil || id != k.ID() || hash != k.Hash() {
		t.Fatalf("规范 key 无法往返解析: id=%q err=%v", id, err)
	}
	for _, malformed := range []string{raw + "=", strings.ToUpper(raw), strings.Replace(raw, ".", "..", 1)} {
		if _, _, err := ParseAPIKey(malformed); err == nil {
			t.Errorf("接受了非规范 key %q", malformed)
		}
	}
}

func TestAPIKeyRejectsOversizedInputBeforeSplitting(t *testing.T) {
	malformed := strings.Repeat(".", 1<<18)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, _, err := ParseAPIKey(malformed); err == nil {
		t.Fatal("超长 key 必须拒绝")
	}
	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<10 {
		t.Fatalf("长度预检前分割任意超长输入，额外分配 %d bytes", allocated)
	}
}

func TestGeneratedKeyRevealOnceAndRedacted(t *testing.T) {
	k, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	raw := k.Reveal()
	if k.secret.value != "" {
		t.Fatal("Reveal 成功返回后应释放对象持有的 base64url secret")
	}
	secret := strings.Split(raw, ".")[1]
	for name, rendered := range map[string]string{
		"String": k.String(), "%#v": fmt.Sprintf("%#v", k), "%+v": fmt.Sprintf("%+v", k),
	} {
		if strings.Contains(rendered, secret) || strings.Contains(rendered, raw) {
			t.Errorf("%s 泄露 secret: %s", name, rendered)
		}
	}
	if raw == "" || k.Reveal() != "" {
		t.Fatal("Reveal 必须只成功一次")
	}
	encoded, err := json.Marshal(k)
	if err != nil || strings.Contains(string(encoded), raw) || strings.Contains(string(encoded), secret) {
		t.Fatalf("JSON 泄露密钥: %s, err=%v", encoded, err)
	}
	if got, want := k.Hash(), func() [32]byte { _, h, _ := ParseAPIKey(raw); return h }(); got != want {
		t.Fatal("Hash 在 Reveal 后应保持稳定")
	}
}

func TestGeneratedKeyZeroCopyAndDiscard(t *testing.T) {
	var zero GeneratedKey
	if got := zero.Reveal(); got != "" {
		t.Fatalf("零值 GeneratedKey 不得揭示空 secret: %q", got)
	}
	k, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	copy := k
	if k.Reveal() == "" || copy.Reveal() != "" {
		t.Fatal("复制 GeneratedKey 不得绕过一次性 Reveal")
	}
	k2, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	h := k2.Hash()
	k2.Discard()
	if k2.Reveal() != "" || k2.Hash() != h {
		t.Fatal("Discard 必须封存 secret 且保留稳定 hash")
	}
}

func TestGeneratedKeyConcurrentCopiesRevealOnce(t *testing.T) {
	k, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	const callers = 16
	var wg sync.WaitGroup
	results := make(chan string, callers)
	for i := 0; i < callers; i++ {
		copy := k
		wg.Add(1)
		go func() { defer wg.Done(); results <- copy.Reveal() }()
	}
	wg.Wait()
	close(results)
	successes := 0
	for value := range results {
		if value != "" {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("并发副本 Reveal 成功次数 = %d, want 1", successes)
	}
}

func TestGenerateKeyForIDCanonicalRoundTrip(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	key, err := GenerateKeyForID(id)
	if err != nil {
		t.Fatal(err)
	}
	if key.ID() != id {
		t.Fatalf("固定 KeyID 被改变: got %q", key.ID())
	}
	raw := key.Reveal()
	parsedID, hash, err := ParseAPIKey(raw)
	if err != nil || parsedID != id || hash != key.Hash() {
		t.Fatalf("固定 ID key 无法规范往返解析: id=%q err=%v", parsedID, err)
	}
	copy := key
	if raw == "" || copy.Reveal() != "" {
		t.Fatal("固定 ID key 的 secret 必须通过副本共享一次性 Reveal 状态")
	}
}

func TestGenerateKeyForIDRejectsNonCanonicalID(t *testing.T) {
	for _, id := range []string{"", "0123456789abcdef0123456789abcde", "0123456789abcdef0123456789abcdeF", "Ｇ123456789abcdef0123456789abcdef"} {
		if _, err := GenerateKeyForID(id); err == nil {
			t.Errorf("接受非规范 KeyID %q", id)
		}
	}
}
