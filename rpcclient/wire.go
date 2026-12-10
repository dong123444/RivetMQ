package rpcclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"golang.org/x/net/http2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	grpcFrameHeaderBytes    = 5
	grpcMessageUncompressed = 0
	grpcContentType         = "application/grpc"
	grpcUserAgent           = "RivetMQ-Go/1"
)

// marshalFrame 构造一个未压缩的标准 gRPC 消息帧。
func marshalFrame(message []byte) []byte {
	frame := make([]byte, grpcFrameHeaderBytes+len(message))
	frame[0] = grpcMessageUncompressed
	binary.BigEndian.PutUint32(frame[1:grpcFrameHeaderBytes], uint32(len(message)))
	copy(frame[grpcFrameHeaderBytes:], message)
	return frame
}

// requestMetadataSize 保守计入伪首部、认证与普通 gRPC 请求首部的长度。
func requestMetadataSize(target *url.URL, method, apiKey string, ctx context.Context) int {
	return requestMetadataSizeURL(target, method, apiKey, ctx)
}

func (c *Conn) roundTripOnce(ctx context.Context, tlsConn *tls.Conn, method string, frame []byte, response proto.Message) error {
	transport := &http2.Transport{
		DisableCompression: true,
		MaxHeaderListSize:  uint32(c.config.MaxMetadataBytes),
	}
	clientConn, err := transport.NewClientConn(tlsConn)
	if err != nil {
		return ErrNotSent
	}
	defer clientConn.Close()

	requestURL := *c.target
	requestURL.Path = method
	requestURL.RawPath = ""
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL.String(), bytes.NewReader(frame))
	if err != nil {
		return ErrNotSent
	}
	// 防止请求对象暴露可重置 body；直接 ClientConn.RoundTrip 只接收这一份 body。
	req.GetBody = nil
	req.ContentLength = int64(len(frame))
	req.Header.Set("content-type", grpcContentType)
	req.Header.Set("te", "trailers")
	req.Header.Set("user-agent", grpcUserAgent)
	if c.config.APIKey != "" {
		req.Header.Set("authorization", "Bearer "+c.config.APIKey)
	}
	for name, value := range traceContextHeaders(ctx) {
		req.Header.Set(name, value[0])
	}
	// 唯一的 HTTP/2 unary 发送点。本调用禁止 client pool、Transport.RoundTrip 和重连循环。
	resp, err := clientConn.RoundTrip(req)
	if err != nil {
		return ErrOutcomeUnknown
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != grpcContentType || resp.Header.Get("Content-Encoding") != "" {
		return ErrOutcomeUnknown
	}
	maxResponseWireBytes := c.config.MaxResponseBytes + grpcFrameHeaderBytes
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxResponseWireBytes)+1))
	if readErr != nil || len(body) > maxResponseWireBytes {
		return ErrOutcomeUnknown
	}
	if headerMetadataSize(resp.StatusCode, resp.Header, resp.Trailer) > c.config.MaxMetadataBytes {
		return ErrOutcomeUnknown
	}
	statuses := resp.Trailer.Values("Grpc-Status")
	headerStatuses := resp.Header.Values("Grpc-Status")
	trailersOnly := len(headerStatuses) != 0
	if trailersOnly {
		// 标准即时拒绝可以用单个结束HEADERS携带状态，但不能与body或最终trailer混用。
		if len(statuses) != 0 || len(body) != 0 {
			return ErrOutcomeUnknown
		}
		statuses = headerStatuses
	}
	if len(statuses) != 1 {
		return ErrOutcomeUnknown
	}
	codeValue, parseErr := strconv.Atoi(statuses[0])
	if parseErr != nil || codeValue < int(codes.OK) || codeValue > int(codes.Unauthenticated) {
		return ErrOutcomeUnknown
	}
	if trailersOnly && strconv.Itoa(codeValue) != statuses[0] {
		return ErrOutcomeUnknown
	}
	if codeValue != int(codes.OK) {
		if len(body) != 0 && !validSingleFrame(body, c.config.MaxResponseBytes) {
			return ErrOutcomeUnknown
		}
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, status.Error(codes.Code(codeValue), "remote gRPC request failed before a complete application response"))
	}
	if trailersOnly {
		return ErrOutcomeUnknown
	} // unary成功仍须有完整消息，不能以空OK头冒充。
	if !validSingleFrame(body, c.config.MaxResponseBytes) {
		return ErrOutcomeUnknown
	}
	message := body[grpcFrameHeaderBytes:]
	decoded := proto.Clone(response)
	proto.Reset(decoded)
	if err := proto.Unmarshal(message, decoded); err != nil {
		return ErrOutcomeUnknown
	}
	proto.Reset(response)
	proto.Merge(response, decoded)
	return nil
}

func validSingleFrame(body []byte, maxBytes int) bool {
	if len(body) < grpcFrameHeaderBytes || body[0] != grpcMessageUncompressed {
		return false
	}
	messageBytes := int(binary.BigEndian.Uint32(body[1:grpcFrameHeaderBytes]))
	return messageBytes <= maxBytes && messageBytes == len(body)-grpcFrameHeaderBytes
}

func requestMetadataSizeURL(target *url.URL, method, apiKey string, ctx context.Context) int {
	pairs := [][2]string{
		{":method", http.MethodPost},
		{":scheme", "https"},
		{":authority", target.Host},
		{":path", method},
		{"content-type", grpcContentType},
		{"te", "trailers"},
		{"user-agent", grpcUserAgent},
	}
	if apiKey != "" {
		pairs = append(pairs, [2]string{"authorization", "Bearer " + apiKey})
	}
	for name, value := range traceContextHeaders(ctx) {
		pairs = append(pairs, [2]string{name, value[0]})
	}
	return metadataPairsSize(pairs)
}

// traceContextHeaders 仅注入标准 W3C TraceContext，不传播 baggage 或任意上下文值。
func traceContextHeaders(ctx context.Context) http.Header {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	headers := make(http.Header, 2)
	for _, name := range []string{"traceparent", "tracestate"} {
		if value := carrier.Get(name); value != "" {
			headers.Set(name, value)
		}
	}
	return headers
}

func metadataPairsSize(pairs [][2]string) int {
	var size int
	for _, pair := range pairs {
		size += 32 + len(pair[0]) + len(pair[1])
	}
	return size
}

func headerMetadataSize(statusCode int, headers, trailers http.Header) int {
	// HTTP response pseudo-header :status 也占用 HTTP/2 header-list 字节预算。
	size := 32 + len(":status") + len(strconv.Itoa(statusCode))
	for _, group := range []http.Header{headers, trailers} {
		for name, values := range group {
			for _, value := range values {
				size += 32 + len(strings.ToLower(name)) + len(value)
			}
		}
	}
	return size
}
