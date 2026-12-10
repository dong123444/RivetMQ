package partition

import (
	"errors"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"time"
)

type Event struct {
	Kind          string
	QueueUID      queue.QueueUID
	PartitionUID  queue.PartitionUID
	Position      queue.Position
	Term          uint64
	Code          string
	Result        ObservationResult
	Duration      time.Duration
	DeliveryCount uint32
	Stage         StorageStage
	LateACK       LateACKDisposition
	Admission     AdmissionRejectReason
	Failure       StorageFailure
}

type StorageStage string

const (
	StageWALSync       StorageStage = "wal_sync"
	StageBodyAppend    StorageStage = "body_append"
	StageDBTransaction StorageStage = "db_transaction"
)

type StorageFailure string

const (
	FailureBodyRead         StorageFailure = "body_read"
	FailureBodyMissing      StorageFailure = "body_missing"
	FailureBodyWrite        StorageFailure = "body_write"
	FailureBodyCorrupt      StorageFailure = "body_corrupt"
	FailureBodyReference    StorageFailure = "body_reference"
	FailureWALSync          StorageFailure = "wal_sync"
	FailureDBTransaction    StorageFailure = "db_transaction"
	FailureSnapshotTransfer StorageFailure = "snapshot_transfer"
	FailureSnapshotInstall  StorageFailure = "snapshot_install"
)

type LateACKDisposition string

const (
	LateACKAccepted LateACKDisposition = "accepted"
	LateACKRejected LateACKDisposition = "rejected"
)

type EventSink interface{ Emit(Event) }

func enqueueEvent(ch chan<- Event, event Event) bool {
	select {
	case ch <- event:
		return true
	default:
		return false
	}
}

func bodyReadFailure(err error) StorageFailure {
	switch {
	case errors.Is(err, storage.ErrBodyMissing):
		return FailureBodyMissing
	case errors.Is(err, storage.ErrBodyVerifyFormat):
		return FailureBodyCorrupt
	default:
		return FailureBodyRead
	}
}
