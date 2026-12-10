package apicontract

import (
	"errors"
	"fmt"
)

type ErrorKind string

const (
	ErrorKindInvalidArgument ErrorKind = "invalid_argument"
	ErrorKindBudgetExceeded  ErrorKind = "budget_exceeded"
	ErrorKindProtocol        ErrorKind = "protocol"
)

var (
	ErrInvalidArgument = errors.New("API contract: invalid argument")
	ErrBudgetExceeded  = errors.New("API contract: budget exceeded")
	ErrProtocol        = errors.New("API contract: protocol error")
)

type ContractError struct {
	Kind          ErrorKind
	Field         string
	RequiredBytes uint64
	LimitBytes    uint64
}

func (e *ContractError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.RequiredBytes != 0 || e.LimitBytes != 0 {
		return fmt.Sprintf("API contract %s at %s: required %d bytes, limit %d bytes", e.Kind, e.Field, e.RequiredBytes, e.LimitBytes)
	}
	return fmt.Sprintf("API contract %s at %s", e.Kind, e.Field)
}

func (e *ContractError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Kind {
	case ErrorKindInvalidArgument:
		return ErrInvalidArgument
	case ErrorKindBudgetExceeded:
		return ErrBudgetExceeded
	default:
		return ErrProtocol
	}
}

func newError(kind ErrorKind, field string) error { return &ContractError{Kind: kind, Field: field} }
func budgetError(field string, required, limit uint64) error {
	return &ContractError{Kind: ErrorKindBudgetExceeded, Field: field, RequiredBytes: required, LimitBytes: limit}
}
