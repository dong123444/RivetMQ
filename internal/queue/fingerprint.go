package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
)

func RenewFingerprint(cmd Command) ([32]byte, error) {
	if err := cmd.Validate(); err != nil {
		return [32]byte{}, err
	}
	if cmd.Kind != CmdRenew || cmd.Renew == nil {
		return [32]byte{}, errors.New("Renew fingerprint 需要 RENEW 命令")
	}
	h := sha256.New()
	writeString(h, string(CmdRenew))
	writeString(h, string(cmd.QueueUID))
	writeString(h, string(cmd.PartitionUID))
	writeEntryID(h, cmd.EntryID)
	writeUint64(h, cmd.Generation)
	_, _ = h.Write(cmd.Renew.TokenHash[:])
	writeUint64(h, cmd.Renew.ExpectedRevision)
	writeUint64(h, uint64(cmd.Renew.LeaseDuration))
	return digest(h), nil
}

func NackFingerprint(cmd Command) ([32]byte, error) {
	if err := cmd.Validate(); err != nil {
		return [32]byte{}, err
	}
	if (cmd.Kind != CmdRetryableNACK && cmd.Kind != CmdPermanentNACK) || cmd.NACK == nil {
		return [32]byte{}, errors.New("NACK fingerprint 需要 RETRYABLE_NACK 或 PERMANENT_NACK 命令")
	}
	h := sha256.New()
	writeString(h, string(cmd.Kind))
	writeString(h, string(cmd.QueueUID))
	writeString(h, string(cmd.PartitionUID))
	writeEntryID(h, cmd.EntryID)
	writeUint64(h, cmd.Generation)
	_, _ = h.Write(cmd.NACK.TokenHash[:])
	writeUint64(h, cmd.NACK.ExpectedRevision)
	writeString(h, cmd.NACK.Reason)
	return digest(h), nil
}

func AdminFingerprint(cmd Command) ([32]byte, error) {
	if err := cmd.Validate(); err != nil {
		return [32]byte{}, err
	}
	if (cmd.Kind != CmdRedrive && cmd.Kind != CmdForceRedrive && cmd.Kind != CmdDiscard) || cmd.Admin == nil {
		return [32]byte{}, errors.New("Admin fingerprint 需要管理业务命令")
	}
	audit := cmd.Admin.Audit
	h := sha256.New()
	writeString(h, string(cmd.Kind))
	writeString(h, string(audit.OwnerGroupUID))
	writeString(h, string(audit.ActionID))
	writeString(h, audit.Principal)
	writeString(h, string(cmd.QueueUID))
	writeString(h, string(cmd.PartitionUID))
	writeEntryID(h, cmd.EntryID)
	writeUint64(h, cmd.Generation)
	writeString(h, string(cmd.Admin.ExpectedState))
	writeString(h, audit.Reason)
	return digest(h), nil
}

func writeEntryID(h hash.Hash, id EntryID) {
	writeString(h, string(id.PartitionUID))
	writeUint64(h, id.Position.Index)
	writeUint32(h, id.Position.Ordinal)
}

func writeString(h hash.Hash, value string) {
	writeUint64(h, uint64(len(value)))
	_, _ = h.Write([]byte(value))
}

func writeUint64(h hash.Hash, value uint64) {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	_, _ = h.Write(encoded[:])
}

func writeUint32(h hash.Hash, value uint32) {
	var encoded [4]byte
	binary.BigEndian.PutUint32(encoded[:], value)
	_, _ = h.Write(encoded[:])
}

func digest(h hash.Hash) [32]byte {
	var value [32]byte
	copy(value[:], h.Sum(nil))
	return value
}
