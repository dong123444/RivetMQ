package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunRequiresOnlyBootstrapFlag(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{name: "missing bootstrap", want: "必须提供-bootstrap"},
		{name: "positional argument", args: []string{"-bootstrap", "ignored.json", "propose"}, want: "不接受位置参数"},
		{name: "unknown option", args: []string{"-bootstrap", "ignored.json", "-admin"}, want: "flag provided but not defined"},
		{name: "test controls disabled", args: []string{"-bootstrap", "ignored.json", "-testfaultRPC"}, want: "flag provided but not defined"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(context.Background(), test.args, &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("run error = %v, want substring %q", err, test.want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("invalid invocation wrote status to stdout: %q", stdout.String())
			}
		})
	}
}

func TestRunRejectsInvalidSecurityBootstrapBeforeOpeningNode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bootstrap-security.json")
	if err := os.WriteFile(path, []byte(`{"unexpected":"private-value"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{"-bootstrap", "missing-node.json", "-bootstrap-security", path}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "安全初始化描述") {
		t.Fatalf("run error = %v, want security bootstrap validation error", err)
	}
	if stdout.Len() != 0 || strings.Contains(err.Error()+stderr.String(), "private-value") {
		t.Fatal("invalid security bootstrap started the node or exposed input")
	}
}

func TestRunRejectsExtraArgumentsBeforeOpeningBootstrap(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{"-bootstrap", `Z:\missing\bootstrap.json`, "admin"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "不接受位置参数") {
		t.Fatalf("run error = %v, want positional argument rejection", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("invalid invocation wrote status to stdout: %q", stdout.String())
	}
}
