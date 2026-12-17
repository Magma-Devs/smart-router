package spec

import (
	"encoding/json"
	"testing"
)

// send_once decodes from a spec's category, and a combined category (a batch, a GraphQL document
// with several root fields) is send-once when any part is: a broadcast would deliver that part to
// every provider (MAG-5975).
func TestSpecCategory_SendOnce(t *testing.T) {
	var api Api
	if err := json.Unmarshal([]byte(`{"name":"tempo_fundAddress","category":{"deterministic":false,"stateful":1,"send_once":true}}`), &api); err != nil {
		t.Fatal(err)
	}
	if !api.Category.GetSendOnce() || api.Category.Stateful != 1 {
		t.Fatalf("send_once did not decode: %+v", api.Category)
	}
	var nilCategory *SpecCategory
	if nilCategory.GetSendOnce() {
		t.Fatal("a nil category is not send-once")
	}

	write := SpecCategory{Stateful: 1}
	sendOnce := SpecCategory{Stateful: 1, SendOnce: true}
	if !write.Combine(sendOnce).SendOnce || !sendOnce.Combine(write).SendOnce {
		t.Fatal("a batch holding a send-once write must be send-once, in either order")
	}
	if write.Combine(write).SendOnce {
		t.Fatal("two ordinary writes stay broadcast")
	}
}
