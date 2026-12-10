package raftplane

import (
	"encoding/json"
	"testing"
)

func TestEnrollmentBootDiscoveryProtocol(t *testing.T) {
	request, response := initFixture()
	request.ExpectedBootID = [16]byte{}
	// 用线上的明确字段构造反例，旧实现仍可编译并在行为处失败。
	raw, err := json.Marshal(struct {
		InitRequest
		DiscoverBoot bool
	}{request, true})
	if err != nil || json.Unmarshal(raw, &request) != nil {
		t.Fatal(err)
	}
	response.Request = request
	if err := validateInitResponse(request, response); err != nil {
		t.Fatal("首次加入不能发现实际Boot", err)
	}
	for _, mutate := range []func(*InitResponse){
		func(v *InitResponse) { v.Request.DiscoverBoot = false },
		func(v *InitResponse) { v.Receipt.Nonce[0]++ },
		func(v *InitResponse) { v.Receipt.NodeUID = "foreign" },
		func(v *InitResponse) { v.Receipt.Revision++ },
		func(v *InitResponse) { v.ServicePublicKey = [32]byte{} },
	} {
		bad := response
		mutate(&bad)
		if validateInitResponse(request, bad) == nil {
			t.Fatal("首次发现接受篡改的来源或启动响应")
		}
	}
	response.Receipt.BootID = [16]byte{}
	if validateInitResponse(request, response) == nil {
		t.Fatal("首次发现接受空Boot")
	}
	request.ExpectedBootID = [16]byte{4}
	if validateInitRequest(request) == nil {
		t.Fatal("首次发现混入预期Boot未拒绝")
	}
}
