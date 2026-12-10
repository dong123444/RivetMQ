package apicontract

import (
	"errors"
	"testing"
)

func TestContractErrorUnwrapsByKind(t *testing.T) {
	if !errors.Is(newError(ErrorKindInvalidArgument, "request.target"), ErrInvalidArgument) {
		t.Fatal("invalid argument sentinel missing")
	}
	if !errors.Is(budgetError("response", 10, 9), ErrBudgetExceeded) {
		t.Fatal("budget sentinel missing")
	}
}

func TestContractErrorDoesNotExposeInputValues(t *testing.T) {
	err := newError(ErrorKindInvalidArgument, "request.message_id")
	if got := err.Error(); got != "API contract invalid_argument at request.message_id" {
		t.Fatalf("错误内容不稳定或包含输入值：%q", got)
	}
}
