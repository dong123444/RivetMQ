package queue

import (
	"errors"
	"unicode/utf8"
)

func EnvelopeEncodedSize(envelope MessageEnvelope) (uint64, error) {
	metadata := envelope.Metadata
	for _, value := range []string{metadata.MessageID, metadata.RoutingKey, metadata.ContentType, metadata.CorrelationID, metadata.ProducedAt, metadata.TraceParent, metadata.TraceState} {
		if !utf8.ValidString(value) {
			return 0, errors.New("信封字段必须为合法 UTF-8")
		}
	}
	var total uint64
	for field, value := range map[uint32]string{
		1: metadata.MessageID, 2: metadata.RoutingKey, 3: metadata.ContentType,
		4: metadata.CorrelationID, 8: metadata.ProducedAt, 9: metadata.TraceParent, 10: metadata.TraceState,
	} {
		if value == "" {
			continue
		}
		var err error
		total, err = addDelimitedSize(total, field, uint64(len(value)))
		if err != nil {
			return 0, err
		}
	}
	if metadata.BusinessVersion != 0 {
		var err error
		total, err = addSize(total, varintSize(uint64(5<<3))+varintSize(metadata.BusinessVersion))
		if err != nil {
			return 0, err
		}
	}
	for _, header := range metadata.Headers {
		if !utf8.ValidString(header.Key) || !utf8.ValidString(header.Value) {
			return 0, errors.New("信封 header 必须为合法 UTF-8")
		}
		var inner uint64
		var err error
		if header.Key != "" {
			inner, err = addDelimitedSize(inner, 1, uint64(len(header.Key)))
			if err != nil {
				return 0, err
			}
		}
		if header.Value != "" {
			inner, err = addDelimitedSize(inner, 2, uint64(len(header.Value)))
			if err != nil {
				return 0, err
			}
		}
		total, err = addDelimitedSize(total, 6, inner)
		if err != nil {
			return 0, err
		}
	}
	if len(envelope.Body) != 0 {
		var err error
		total, err = addDelimitedSize(total, 7, uint64(len(envelope.Body)))
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

func addDelimitedSize(total uint64, field uint32, length uint64) (uint64, error) {
	part := varintSize(uint64(field<<3 | 2))
	var err error
	part, err = addSize(part, varintSize(length))
	if err != nil {
		return 0, err
	}
	part, err = addSize(part, length)
	if err != nil {
		return 0, err
	}
	return addSize(total, part)
}

func addSize(left, right uint64) (uint64, error) {
	if ^uint64(0)-left < right {
		return 0, errors.New("信封编码长度溢出")
	}
	return left + right, nil
}

func varintSize(value uint64) uint64 {
	size := uint64(1)
	for value >= 1<<7 {
		value >>= 7
		size++
	}
	return size
}
