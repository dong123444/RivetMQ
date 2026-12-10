package publicapi

import "testing"

func TestOperationMethodUsesP3AndFixedSpan(t *testing.T) {
	const method = "/rivetmq.api.v1.Admin/GetOperation"
	class, ok := classifyMethod(method)
	if !ok || class != priorityP3 {
		t.Fatalf("GetOperation priority=%v ok=%t，期望 P3", class, ok)
	}
	name, ok := operationSpanName(method)
	if !ok || name != "get_operation" {
		t.Fatalf("GetOperation span=%q ok=%t，期望固定名 get_operation", name, ok)
	}
	if _, ok := classifyMethod("/rivetmq.api.v1.Admin/NotRegistered"); ok {
		t.Fatal("未登记的 Admin 方法不得获得预算分类")
	}
}
