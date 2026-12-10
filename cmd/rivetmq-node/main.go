package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dong123444/RivetMQ/internal/node"
)

const shutdownTimeout = 30 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "rivetmq-node: %v\n", err)
		os.Exit(1)
	}
}

// run 允许通过只读本机描述初始化节点和首个管理员。
func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if ctx == nil {
		return errors.New("运行上下文不能为空")
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	flags := flag.NewFlagSet("rivetmq-node", flag.ContinueOnError)
	flags.SetOutput(stderr)
	bootstrapPath := flags.String("bootstrap", "", "只读启动描述JSON路径")
	securityPath := flags.String("bootstrap-security", "", "只读首个管理员初始化JSON路径")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "用法: rivetmq-node -bootstrap <只读启动描述.json> [-bootstrap-security <只读安全初始化描述.json>]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("不接受位置参数")
	}
	if *bootstrapPath == "" {
		return errors.New("必须提供-bootstrap启动描述路径")
	}
	var security bootstrapSecurityDescription
	if *securityPath != "" {
		input, err := loadBootstrapSecurity(*securityPath)
		if err != nil {
			return err
		}
		security = input
	}
	options, err := loadBootstrap(*bootstrapPath)
	if err != nil {
		return err
	}
	runtime, err := node.Open(ctx, options)
	if err != nil {
		return fmt.Errorf("启动节点失败: %w", err)
	}
	status := runtime.MetaStatus()
	if _, err := fmt.Fprintf(stdout, "node started node=%s boot_id=%x meta_ready=%t\n", options.NodeUID, runtime.BootID(), status.Ready); err != nil {
		return errors.Join(fmt.Errorf("输出节点状态失败: %w", err), closeRuntime(runtime))
	}
	if *securityPath != "" {
		err := initializeBootstrapSecurity(ctx, runtime, security)
		if err != nil && ctx.Err() == nil {
			return errors.Join(fmt.Errorf("安全初始化失败: %w", err), closeRuntime(runtime))
		}
		if err == nil {
			if _, err := fmt.Fprintln(stdout, "security bootstrap confirmed"); err != nil {
				return errors.Join(fmt.Errorf("输出安全初始化结果失败: %w", err), closeRuntime(runtime))
			}
		}
	}
	<-ctx.Done()
	if err := closeRuntime(runtime); err != nil {
		return fmt.Errorf("节点关闭失败: %w", err)
	}
	if _, err := fmt.Fprintf(stdout, "node stopped node=%s\n", options.NodeUID); err != nil {
		return fmt.Errorf("输出关闭状态失败: %w", err)
	}
	return nil
}

func closeRuntime(runtime *node.Runtime) error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	return runtime.Close(ctx)
}
