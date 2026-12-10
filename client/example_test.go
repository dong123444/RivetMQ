package client_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"time"

	sdk "github.com/dong123444/RivetMQ/client"
)

// Example 展示通过 CA 校验的 TLS 1.3 连接、一次 Publish、Consumer handler 和有界关闭。
// 该示例不包含 Output，因此 go test 只编译，不会连接示例 endpoint。
func Example() {
	caPEM, err := os.ReadFile("rivetmq-ca.pem")
	if err != nil {
		return
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return
	}
	apiKey := os.Getenv("RIVETMQ_API_KEY")
	if apiKey == "" {
		return
	}

	client, err := sdk.New(sdk.Config{
		Seeds: []sdk.Endpoint{{
			Client: "https://mq.example.com:9443",
			Admin:  "https://mq.example.com:9444",
		}},
		ClusterUID:  "orders-prod-01",
		APIKey:      apiKey,
		TLS:         &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		MaxInflight: 8, ClaimSlots: 2, ExecutionSlots: 4,
		RPCTimeout: 5 * time.Second, DiscoveryTimeout: 10 * time.Second, ResolveTimeout: 20 * time.Second,
	})
	if err != nil {
		return
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Close(closeCtx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, publishErr := client.Producer().Publish(ctx, sdk.QueueRef{UID: "orders"}, sdk.Message{
		ID: "order-2026-0001", ContentType: "application/json", Body: []byte(`{"order_id":"2026-0001"}`),
	})
	switch result.Outcome {
	case sdk.OutcomeKnownApplied:
		// 已收到可验证回执，可以记录 EntryID 与提交位置。
	case sdk.OutcomeKnownRejected:
		// 服务明确拒绝；修正请求后再由业务决定是否另行发送。
	case sdk.OutcomeUnknown:
		// 结果不确定时不要自动重投同一消息；应先用管理查询核对提交状态。
		return
	case sdk.OutcomeNotSent:
		if publishErr != nil {
			return
		}
	}
	if publishErr != nil {
		return
	}

	consumer := client.Consumer()
	_ = consumer.Run(ctx, sdk.QueueRef{UID: "orders"}, func(handlerCtx context.Context, delivery *sdk.Delivery) error {
		if err := handlerCtx.Err(); err != nil {
			return err
		}
		message := delivery.Message()
		if message.ContentType != "application/json" {
			return sdk.Permanent(errors.New("unsupported content type"))
		}
		// 返回 nil 表示处理成功，SDK 随后 ACK；不记录消息正文或租约 token。
		return nil
	})
}
