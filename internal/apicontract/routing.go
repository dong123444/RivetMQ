package apicontract

import (
	"crypto/sha256"
	"encoding/binary"
	"unicode/utf8"
)

func PartitionIndex(messageID, routingKey string, partitionCount uint32) (uint32, error) {
	if partitionCount == 0 || partitionCount > 1024 {
		return 0, newError(ErrorKindInvalidArgument, "partition_count")
	}
	if !utf8.ValidString(messageID) || len(messageID) == 0 || len(messageID) > 128 {
		return 0, newError(ErrorKindInvalidArgument, "message_id")
	}
	if !utf8.ValidString(routingKey) || len(routingKey) > 256 {
		return 0, newError(ErrorKindInvalidArgument, "routing_key")
	}
	key := []byte(messageID)
	if routingKey != "" {
		key = []byte(routingKey)
	}
	digest := sha256.Sum256(key)
	value := binary.BigEndian.Uint64(digest[:8])
	return uint32(value % uint64(partitionCount)), nil
}
