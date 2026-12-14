package event

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestLabels(t *testing.T) {
	tests := []struct {
		name, body, id, typ string
	}{
		{"stripe", `{"id":"evt_123","object":"event","type":"payment_intent.succeeded"}`, "evt_123", "payment_intent.succeeded"},
		{"mercado pago", `{"id":12345678,"type":"payment","action":"payment.created","data":{"id":"999"}}`, "12345678", "payment.created"},
		{"data id only", `{"type":"payment","data":{"id":"999"}}`, "999", "payment"},
		{"large numeric id", `{"id":123456789012,"type":"x"}`, "123456789012", "x"},
	}
	for _, tt := range tests {
		id, typ := Labels([]byte(tt.body))
		if id != tt.id || typ != tt.typ {
			t.Errorf("%s: Labels = (%q, %q), want (%q, %q)", tt.name, id, typ, tt.id, tt.typ)
		}
	}
}

func TestLabelsFallback(t *testing.T) {
	for _, body := range []string{"not json", `{"foo":1}`, `[1,2]`, ""} {
		id, typ := Labels([]byte(body))
		if !strings.HasPrefix(id, "body:") || len(id) != len("body:")+8 {
			t.Errorf("Labels(%q) id = %q, want body:<8 hex>", body, id)
		}
		if typ != "-" {
			t.Errorf("Labels(%q) type = %q, want -", body, typ)
		}
	}
	a, _ := Labels([]byte("same"))
	b, _ := Labels([]byte("same"))
	if a != b {
		t.Errorf("fallback id is not stable: %q vs %q", a, b)
	}
}

func TestNewClonesHeader(t *testing.T) {
	h := http.Header{"Stripe-Signature": {"t=1,v1=abc"}}
	e := New(1, time.Now(), "POST", "/", h, []byte(`{"id":"evt_1","type":"t"}`))
	h.Set("Stripe-Signature", "changed")
	if got := e.Header.Get("Stripe-Signature"); got != "t=1,v1=abc" {
		t.Errorf("event header changed with caller's map: %q", got)
	}
	if e.ID != "evt_1" || e.Type != "t" {
		t.Errorf("labels = (%q, %q)", e.ID, e.Type)
	}
}
