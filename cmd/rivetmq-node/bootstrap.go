package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/dong123444/RivetMQ/internal/node"
)

const maxBootstrapFileBytes = 1 << 20

// loadBootstrap只读加载有界启动描述，PEM路径由node.DecodeBootstrap相对描述目录解析。
func loadBootstrap(path string) (node.Options, error) {
	if path == "" || strings.TrimSpace(path) != path {
		return node.Options{}, errors.New("bootstrap路径为空或包含首尾空白")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return node.Options{}, fmt.Errorf("解析bootstrap路径失败: %w", err)
	}
	absolute = filepath.Clean(absolute)
	resolved, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return node.Options{}, fmt.Errorf("解析bootstrap文件失败: %w", err)
	}
	if !samePath(absolute, resolved) {
		return node.Options{}, errors.New("bootstrap文件不能经过符号链接或reparse point")
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return node.Options{}, fmt.Errorf("读取bootstrap文件信息失败: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 1 || info.Size() > maxBootstrapFileBytes {
		return node.Options{}, errors.New("bootstrap必须是1..1MiB的普通文件")
	}
	file, err := os.Open(absolute)
	if err != nil {
		return node.Options{}, fmt.Errorf("打开bootstrap文件失败: %w", err)
	}
	contents, readErr := io.ReadAll(io.LimitReader(file, maxBootstrapFileBytes+1))
	after, statErr := file.Stat()
	closeErr := file.Close()
	if readErr != nil || statErr != nil || !os.SameFile(info, after) || len(contents) < 1 || len(contents) > maxBootstrapFileBytes {
		return node.Options{}, errors.Join(errors.New("bootstrap读取超过上限、文件发生替换或读取失败"), readErr, statErr, closeErr)
	}
	if closeErr != nil {
		return node.Options{}, fmt.Errorf("关闭bootstrap文件失败: %w", closeErr)
	}
	options, err := node.DecodeBootstrap(bytes.NewReader(contents), filepath.Dir(absolute))
	if err != nil {
		return node.Options{}, fmt.Errorf("bootstrap内容无效: %w", err)
	}
	return options, nil
}

func samePath(left, right string) bool {
	left, right = filepath.Clean(left), filepath.Clean(right)
	if filepath.Separator == '\\' {
		return strings.EqualFold(left, right)
	}
	return left == right
}
