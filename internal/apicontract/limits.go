package apicontract

import (
	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	MaxBatchMessages        = 32
	MaxClaimResponseBytes   = 4 << 20
	DefaultMaxMessageBytes  = 256 << 10
	MaxInternalCommandBytes = 1 << 20
	maxProtoVisitCount      = 1 << 20
	maxProtoDepth           = 64
)

func rejectUnknown(message proto.Message) error {
	if message == nil {
		return newError(ErrorKindProtocol, "message")
	}
	ref := message.ProtoReflect()
	if !ref.IsValid() {
		return newError(ErrorKindProtocol, "message")
	}
	visited := uint64(0)
	return rejectUnknownMessage(ref, "message", 0, &visited)
}

func rejectUnknownMessage(message protoreflect.Message, path string, depth int, visited *uint64) error {
	if depth > maxProtoDepth {
		return newError(ErrorKindProtocol, path)
	}
	*visited = *visited + 1
	if *visited > maxProtoVisitCount {
		return newError(ErrorKindProtocol, path)
	}
	if len(message.GetUnknown()) != 0 {
		return newError(ErrorKindProtocol, path)
	}
	var walkErr error
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		fieldPath := path + "." + string(field.Name())
		if field.IsMap() {
			mapping := value.Map()
			mapping.Range(func(_ protoreflect.MapKey, mapValue protoreflect.Value) bool {
				*visited = *visited + 1
				if *visited > maxProtoVisitCount {
					walkErr = newError(ErrorKindProtocol, fieldPath)
					return false
				}
				if field.MapValue().Kind() == protoreflect.EnumKind && field.MapValue().Enum().Values().ByNumber(mapValue.Enum()) == nil {
					walkErr = newError(ErrorKindProtocol, fieldPath)
					return false
				}
				if field.MapValue().Kind() == protoreflect.MessageKind && mapValue.Message().IsValid() {
					if err := rejectUnknownMessage(mapValue.Message(), fieldPath, depth+1, visited); err != nil {
						walkErr = err
						return false
					}
				}
				return true
			})
			return walkErr == nil
		}
		if field.IsList() {
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				*visited = *visited + 1
				if *visited > maxProtoVisitCount {
					walkErr = newError(ErrorKindProtocol, fieldPath)
					return false
				}
				item := list.Get(i)
				if field.Kind() == protoreflect.EnumKind && field.Enum().Values().ByNumber(item.Enum()) == nil {
					walkErr = newError(ErrorKindProtocol, fieldPath)
					return false
				}
				if field.Kind() == protoreflect.MessageKind && item.Message().IsValid() {
					if err := rejectUnknownMessage(item.Message(), fieldPath, depth+1, visited); err != nil {
						walkErr = err
						return false
					}
				}
			}
			return walkErr == nil
		}
		if field.Kind() == protoreflect.EnumKind && field.Enum().Values().ByNumber(value.Enum()) == nil {
			walkErr = newError(ErrorKindProtocol, fieldPath)
			return false
		}
		if field.Kind() == protoreflect.MessageKind && value.Message().IsValid() {
			if err := rejectUnknownMessage(value.Message(), fieldPath, depth+1, visited); err != nil {
				walkErr = err
				return false
			}
		}
		return true
	})
	return walkErr
}

func ClaimResponseSize(response *apiv1.ClaimResponse) (uint64, error) {
	if response == nil {
		return 0, newError(ErrorKindInvalidArgument, "response")
	}
	return uint64(proto.Size(response)), nil
}

func ValidateClaimResponseBudget(response *apiv1.ClaimResponse, maxBytes uint32) error {
	if response == nil {
		return newError(ErrorKindInvalidArgument, "response")
	}
	if maxBytes == 0 || maxBytes > MaxClaimResponseBytes {
		return newError(ErrorKindInvalidArgument, "max_response_bytes")
	}
	if err := rejectUnknown(response); err != nil {
		return err
	}
	size, err := ClaimResponseSize(response)
	if err != nil {
		return err
	}
	if size > uint64(maxBytes) {
		return budgetError("response", size, uint64(maxBytes))
	}
	return nil
}

func CheckCommandBudget(encoded []byte) error {
	if uint64(len(encoded)) > MaxInternalCommandBytes {
		return budgetError("command", uint64(len(encoded)), MaxInternalCommandBytes)
	}
	return nil
}
