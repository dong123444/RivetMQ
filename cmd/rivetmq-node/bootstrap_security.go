package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/node"
)

const maxBootstrapSecurityBytes = 64 << 10

type bootstrapSecurityDescription struct {
	Credential meta.CredentialRecord `json:"credential"`
	Role       meta.RoleRecord       `json:"role"`
}

// loadBootstrapSecurity 只读取凭据摘要和角色，避免将原始 API Key 交给节点进程。
func loadBootstrapSecurity(path string) (bootstrapSecurityDescription, error) {
	var input bootstrapSecurityDescription
	if strings.TrimSpace(path) != path {
		return input, errors.New("安全初始化描述路径包含首尾空白")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return input, fmt.Errorf("解析安全初始化描述路径失败: %w", err)
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if err != nil || !samePath(absolute, resolved) {
		return input, errors.New("安全初始化描述必须位于可读且不含符号链接的路径")
	}
	info, err := os.Lstat(absolute)
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > maxBootstrapSecurityBytes {
		return input, errors.New("安全初始化描述必须是 1 到 64 KiB 的普通文件")
	}
	if runtime.GOOS == "linux" && info.Mode().Perm()&0o077 != 0 {
		return input, errors.New("安全初始化描述只允许文件所有者访问")
	}
	file, err := os.Open(absolute)
	if err != nil {
		return input, errors.New("无法打开安全初始化描述")
	}
	defer file.Close()
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) || info.Size() != current.Size() || info.Mode() != current.Mode() {
		return input, errors.New("安全初始化描述在打开时发生变化")
	}
	decoder := json.NewDecoder(io.LimitReader(file, current.Size()+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		return bootstrapSecurityDescription{}, errors.New("安全初始化描述 JSON 无效")
	}
	if err := input.Credential.Validate(); err != nil {
		return bootstrapSecurityDescription{}, fmt.Errorf("安全初始化描述的凭据无效: %w", err)
	}
	if err := input.Role.Validate(); err != nil {
		return bootstrapSecurityDescription{}, fmt.Errorf("安全初始化描述的角色无效: %w", err)
	}
	return input, nil
}

// initializeBootstrapSecurity 由实际当选的 Meta 主节点提交稳定的首次初始化动作。
func initializeBootstrapSecurity(ctx context.Context, r *node.Runtime, input bootstrapSecurityDescription) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		status := r.MetaStatus()
		if status.Leader && status.Ready {
			proposeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			proposal, err := r.BootstrapSecurity(proposeCtx, meta.BootstrapSecurityInput{Credential: input.Credential, Role: input.Role})
			if err == nil {
				defer cancel()
				select {
				case result, ok := <-proposal.Done:
					if !ok {
						return metaraft.ErrUnknown
					}
					if result.Err != nil {
						return result.Err
					}
					if result.Result.Code == meta.CodeApplied || result.Result.Code == meta.CodeAlreadyApplied {
						return nil
					}
					return fmt.Errorf("初始化回执 %s", result.Result.Code)
				case <-proposeCtx.Done():
					return metaraft.ErrUnknown
				}
			}
			cancel()
			if !errors.Is(err, metaraft.ErrNotLeader) && !errors.Is(err, metaraft.ErrNotAdmitted) {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return ctx.Err()
}
