package partition

import "github.com/dong123444/RivetMQ/internal/logcodec"

type CreationAdmission struct {
	Scope          logcodec.Scope
	RunID          [16]byte
	LifecycleEpoch uint64
	RuntimeEpoch   uint64
}

type CreationGate interface {
	Admit(CreationAdmission, func() error) error
}
