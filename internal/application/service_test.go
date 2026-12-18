package application

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/local/distributed-webhook-platform/internal/domain"
)

func TestValidateEvent(t *testing.T) {
	good := domain.Event{EventType: "payment.approved", IdempotencyKey: "payment-123", Payload: json.RawMessage(`{"amount":150}`)}
	if err := ValidateEvent(good); err != nil {
		t.Fatal(err)
	}
	cases := []domain.Event{good, good, good, good, good, good}
	cases[0].EventType = ""
	cases[1].IdempotencyKey = " "
	cases[2].Payload = []byte(`{`)
	cases[3].Payload = []byte(`"\u0000"`)
	cases[4].Payload = []byte(`"` + strings.Repeat("a", 65536) + `"`)
	cases[5].EventType = "payment approved"
	for i, e := range cases {
		if err := ValidateEvent(e); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
}
