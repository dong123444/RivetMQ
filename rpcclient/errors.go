package rpcclient

import "errors"

var (
	// ErrUnsupported 标记该客户端明确不支持流式 RPC。
	ErrUnsupported = errors.New("rpcclient: 不支持 streaming RPC")
	// ErrClosed 表示连接已停止接纳新的调用。
	ErrClosed = errors.New("rpcclient: 连接已关闭")
	// ErrOutcomeUnknown 表示已发出调用但没有完整的可验证业务响应。
	ErrOutcomeUnknown = errors.New("rpcclient: UNKNOWN")
	// ErrNotSent 表示请求未进入 HTTP/2 unary 发送阶段。
	ErrNotSent = errors.New("rpcclient: NOT_SENT")
	// ErrInvalidArgument 表示本地请求不符合 wire 合同。
	ErrInvalidArgument = errors.New("rpcclient: invalid argument")
	// ErrProtocol 表示服务端响应违反 gRPC wire 合同。
	ErrProtocol = errors.New("rpcclient: invalid protocol response")
	// ErrOverloaded 表示本地 unary 并发预算已满。
	ErrOverloaded = errors.New("rpcclient: inflight budget exceeded")
)
