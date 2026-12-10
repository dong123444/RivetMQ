package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
)

const keyPrefix = "rvk_"

// GeneratedKey 只在凭据创建成功时携带一次性原始密钥。
type GeneratedKey struct {
	id     string
	hash   [32]byte
	secret *oneTimeSecret
}

type oneTimeSecret struct {
	mu    sync.Mutex
	value string
	used  bool
}

// String 默认隐藏密钥材料。
func (k GeneratedKey) String() string {
	return fmt.Sprintf("GeneratedKey{ID:%q, Secret:[REDACTED]}", k.id)
}

// ID 返回不含 secret 的 key 标识。
func (k GeneratedKey) ID() string { return k.id }

// Hash 返回可持久化的 secret 摘要。
func (k GeneratedKey) Hash() [32]byte { return k.hash }

// Reveal 提供一次原始 API key；后续调用返回空值。
func (k *GeneratedKey) Reveal() string {
	if k == nil || k.secret == nil {
		return ""
	}
	k.secret.mu.Lock()
	defer k.secret.mu.Unlock()
	if k.secret.used || k.secret.value == "" {
		return ""
	}
	k.secret.used = true
	raw := keyPrefix + k.id + "." + k.secret.value
	k.secret.value = ""
	return raw
}

// Discard 永久擦除对象持有的未揭示 secret。复制的 GeneratedKey 共用同一份状态。
func (k *GeneratedKey) Discard() {
	if k == nil || k.secret == nil {
		return
	}
	k.secret.mu.Lock()
	k.secret.value = ""
	k.secret.used = true
	k.secret.mu.Unlock()
}

// GoString 保证 fmt %#v 同样使用脱敏表示。
func (k GeneratedKey) GoString() string { return k.String() }

// GenerateKey 生成规范 rvk_<32位hex>.<43位base64url> 凭据。
func GenerateKey() (GeneratedKey, error) {
	var idBytes [16]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return GeneratedKey{}, err
	}
	return GenerateKeyForID(fmt.Sprintf("%x", idBytes[:]))
}

// GenerateKeyForID 为固定的规范 KeyID 生成一次性随机 secret。
// action fence 重放必须继续绑定相同 ID，但绝不能改变未知结果的 secret。
func GenerateKeyForID(id string) (GeneratedKey, error) {
	if !canonicalKeyID(id) {
		return GeneratedKey{}, errInvalidAPIKey
	}
	var secretBytes [32]byte
	if _, err := rand.Read(secretBytes[:]); err != nil {
		return GeneratedKey{}, err
	}
	encoded := base64.RawURLEncoding.EncodeToString(secretBytes[:])
	return GeneratedKey{id: id, hash: sha256.Sum256(secretBytes[:]), secret: &oneTimeSecret{value: encoded}}, nil
}

func canonicalKeyID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

var errInvalidAPIKey = errors.New("API key 格式无效")

// ParseAPIKey 校验 key 的规范编码，并返回 keyID 与 secret 摘要。
func ParseAPIKey(raw string) (string, [32]byte, error) {
	var zero [32]byte
	if len(raw) != len(keyPrefix)+32+1+43 {
		return "", zero, errInvalidAPIKey
	}
	if !strings.HasPrefix(raw, keyPrefix) {
		return "", zero, errInvalidAPIKey
	}
	parts := strings.Split(strings.TrimPrefix(raw, keyPrefix), ".")
	if len(parts) != 2 || len(parts[0]) != 32 || len(parts[1]) != 43 {
		return "", zero, errInvalidAPIKey
	}
	for _, c := range parts[0] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return "", zero, errInvalidAPIKey
		}
	}
	secret, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(secret) != 32 || base64.RawURLEncoding.EncodeToString(secret) != parts[1] {
		return "", zero, errInvalidAPIKey
	}
	return parts[0], sha256.Sum256(secret), nil
}

// VerifySecret 用固定长度常量时间比较验证摘要；未知 ID 也可用相同路径比较 dummy。
func VerifySecret(expected, actual [32]byte) bool {
	return subtle.ConstantTimeCompare(expected[:], actual[:]) == 1
}
