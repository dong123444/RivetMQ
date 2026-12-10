package auth

import (
	"context"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/meta"
)

// ManagementBootBinding在获得claim前固定进程域，不提供资源访问权限。
type ManagementBootBinding struct {
	ClusterUID   meta.ClusterUID
	MetaGroupUID meta.MetaGroupUID
	Boot         meta.ServiceBootIdentity
	PublicKey    [32]byte
}

// ManagementAuthority保持稳定地址，只绑定一次最终管理Gate。
// mu只保护状态和在途引用，Gate与owner回调均在此锁外调用。
type ManagementAuthority struct {
	mu      sync.Mutex
	binding ManagementBootBinding
	gate    *Gate
	sealed  bool
	active  uint64
	done    chan struct{}
	drained bool
}

func (*ManagementAuthority) String() string   { return "ManagementAuthority{[REDACTED]}" }
func (*ManagementAuthority) GoString() string { return "ManagementAuthority{[REDACTED]}" }

func NewManagementAuthority(binding ManagementBootBinding) (*ManagementAuthority, error) {
	for _, text := range []string{string(binding.ClusterUID), string(binding.MetaGroupUID)} {
		if len(text) == 0 || len(text) > 128 || !utf8.ValidString(text) || strings.TrimSpace(text) != text {
			return nil, ErrAuthorityUnavailable
		}
		for _, r := range text {
			if unicode.IsControl(r) {
				return nil, ErrAuthorityUnavailable
			}
		}
	}
	if binding.Boot.Validate() != nil || binding.PublicKey == ([32]byte{}) {
		return nil, ErrAuthorityUnavailable
	}
	return &ManagementAuthority{binding: binding, done: make(chan struct{})}, nil
}

func (a *ManagementAuthority) Bind(g *Gate) error {
	if a == nil {
		return ErrAuthorityUnavailable
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sealed {
		return ErrServiceSealed
	}
	if g == nil {
		return ErrAuthorityUnavailable
	}
	i, b := g.identity, a.binding
	if g.sealed.Load() || i.Use != meta.AuthorityManagement || i.Claim.Validate() != nil ||
		i.ClusterUID != b.ClusterUID || i.MetaGroupUID != b.MetaGroupUID || i.Instance.NodeUID != b.Boot.NodeUID ||
		i.Instance.BootID != b.Boot.BootID || i.PublicKey != b.PublicKey || !identityClaimMatches(i) {
		return ErrAuthorityUnavailable
	}
	if a.gate != nil && a.gate != g {
		return ErrAuthorityUnavailable
	}
	a.gate = g
	return nil
}

func (a *ManagementAuthority) acquire() (*Gate, error) {
	if a == nil {
		return nil, ErrAuthorityUnavailable
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sealed {
		return nil, ErrServiceSealed
	}
	if a.gate == nil {
		return nil, ErrAuthorityUnavailable
	}
	if a.active == ^uint64(0) {
		return nil, ErrResourceLimit
	}
	a.active++
	return a.gate, nil
}

func (a *ManagementAuthority) release() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.active--
	a.finishLocked()
}

func (a *ManagementAuthority) finishLocked() {
	if a.sealed && a.active == 0 && !a.drained {
		close(a.done)
		a.drained = true
	}
}

func (a *ManagementAuthority) CheckSession(s Session) error {
	g, err := a.acquire()
	if err != nil {
		return err
	}
	defer a.release()
	return g.CheckSession(s)
}

// Ready只报告当前管理对象与有效证明状态，不授予任何用户权限或DATA资格。
func (a *ManagementAuthority) Ready() bool {
	g, err := a.acquire()
	if err != nil {
		return false
	}
	defer a.release()
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.sealed.Load() && g.identity.Use == meta.AuthorityManagement && g.validInstalledLocked() != nil
}

func (a *ManagementAuthority) Authenticate(raw string) (Session, error) {
	g, err := a.acquire()
	if err != nil {
		return Session{}, err
	}
	defer a.release()
	return g.Authenticate(raw)
}

func (a *ManagementAuthority) Admit(s Session, in Admission, fn func() error) error {
	g, err := a.acquire()
	if err != nil {
		return err
	}
	defer a.release()
	if in.Scope != ScopeMeta && in.Scope != ScopeCluster {
		return ErrPermissionDenied
	}
	return g.Admit(s, in, fn)
}

func (a *ManagementAuthority) ExecutionClaim(s Session) (meta.ServiceClaim, error) {
	g, err := a.acquire()
	if err != nil {
		return meta.ServiceClaim{}, err
	}
	defer a.release()
	return g.ExecutionClaim(s)
}

// Release只接收管理读取作用域；权限在当前Gate证明上重新校验。
func (a *ManagementAuthority) Release(s Session, request ResourceRequest, fn func() error) error {
	g, err := a.acquire()
	if err != nil {
		return err
	}
	defer a.release()
	if request.Scope != ScopeMeta && request.Scope != ScopeCluster {
		return ErrPermissionDenied
	}
	return g.Release(s, request, fn)
}

// Close无后台等待协程；所有调用共享done，超时不宣称排空，也不开放重绑。
func (a *ManagementAuthority) Close(ctx context.Context) error {
	if a == nil {
		return ErrAuthorityUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	if a.done == nil {
		a.mu.Unlock()
		return ErrAuthorityUnavailable
	}
	a.sealed = true
	g, done := a.gate, a.done
	a.finishLocked()
	a.mu.Unlock()
	if g != nil {
		if err := g.CloseAdmission(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
