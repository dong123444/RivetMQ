package dataquery

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
)

func TestQueryAndDeliveryRequestFormattingDoesNotExposeCapability(t *testing.T) {
	secret := []byte("raw-token-sentinel-8c3939")
	for len(secret) < 32 {
		secret = append(secret, '!')
	}
	var raw [32]byte
	copy(raw[:], secret)
	hash := sha256.Sum256(raw[:])
	q := Query{Kind: KindDeliveryStatus, deliveryHash: queue.TokenHash(hash), hasDeliveryHash: true}
	r := DeliveryRequest{rawToken: raw}
	for name, rendered := range map[string]string{
		"query string":      q.String(),
		"query go string":   q.GoString(),
		"request string":    r.String(),
		"request go string": r.GoString(),
	} {
		if strings.Contains(rendered, string(secret)) || strings.Contains(rendered, fmt.Sprintf("%x", hash)) {
			t.Fatalf("%s泄露了能力哨兵", name)
		}
	}
	encoded, err := json.Marshal(struct {
		Query   Query
		Request DeliveryRequest
	}{q, r})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), string(secret)) || strings.Contains(string(encoded), fmt.Sprintf("%x", hash)) || strings.Contains(string(encoded), "deliveryHash") || strings.Contains(string(encoded), "rawToken") {
		t.Fatalf("JSON暴露了内部能力字段：%s", encoded)
	}

	metadataSecret := "private-metadata-sentinel-731"
	task := TaskSummary{Metadata: queue.EnvelopeMetadata{MessageID: metadataSecret, Headers: []queue.Header{{Key: "secret", Value: metadataSecret}}}}
	audit := AuditSummary{Principal: metadataSecret, Reason: metadataSecret}
	for name, rendered := range map[string]string{
		"task summary fmt":    fmt.Sprint(task),
		"task summary gofmt":  fmt.Sprintf("%#v", task),
		"audit summary fmt":   fmt.Sprint(audit),
		"audit summary gofmt": fmt.Sprintf("%#v", audit),
	} {
		if strings.Contains(rendered, metadataSecret) {
			t.Fatalf("%s泄露敏感摘要字段：%s", name, rendered)
		}
	}
}

func TestDataQuerySummaryJSONRedaction(t *testing.T) {
	sentinel := "dataquery-json-sensitive-sentinel-4711"
	metadata := queue.EnvelopeMetadata{
		MessageID: sentinel, RoutingKey: sentinel, ContentType: sentinel, CorrelationID: sentinel,
		Headers: []queue.Header{{Key: sentinel, Value: sentinel}}, ProducedAt: sentinel, TraceParent: sentinel, TraceState: sentinel,
	}
	task := TaskSummary{Metadata: metadata}
	audit := AuditSummary{Principal: sentinel, Reason: sentinel}
	value := Value{
		Task:   &task,
		Audits: []AuditSummary{audit},
	}
	for name, item := range map[string]any{"Value": value, "TaskSummary": task, "AuditSummary": audit} {
		encoded, err := json.Marshal(item)
		if err != nil {
			t.Fatalf("%s JSON编码失败：%v", name, err)
		}
		if strings.Contains(string(encoded), sentinel) {
			t.Errorf("%s JSON泄露了metadata/principal/reason哨兵：%s", name, encoded)
		}
	}
}
