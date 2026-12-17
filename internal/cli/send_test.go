package cli

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/sign"
)

type captured struct {
	body   string
	header http.Header
}

// capture starts a server that records requests and answers with status(n).
func capture(t *testing.T, status func(n int) int) (*httptest.Server, func() []captured) {
	t.Helper()
	var mu sync.Mutex
	var got []captured
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, captured{string(b), r.Header.Clone()})
		n := len(got)
		mu.Unlock()
		w.WriteHeader(status(n))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []captured {
		mu.Lock()
		defer mu.Unlock()
		return append([]captured(nil), got...)
	}
}

func ok(int) int { return 200 }

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSendObjectAndArrayInOrder(t *testing.T) {
	srv, got := capture(t, ok)
	one := writeFile(t, "one.json", "{\"id\": \"evt_1\",  \"type\": \"invoice.paid\"}\n")
	many := writeFile(t, "many.json", `[
  {"id": "evt_2", "type": "payment_intent.created"},
  {"id": "evt_3",
   "type": "payment_intent.succeeded"}
]`)
	var out strings.Builder
	err := Send(context.Background(), SendOptions{
		Files: []string{one, many}, To: srv.URL, Timeout: time.Second,
		Headers: []string{"X-Test: yes"},
	}, &out, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	reqs := got()
	want := []string{
		`{"id": "evt_1",  "type": "invoice.paid"}`, // as written, whitespace and all
		`{"id": "evt_2", "type": "payment_intent.created"}`,
		"{\"id\": \"evt_3\",\n   \"type\": \"payment_intent.succeeded\"}",
	}
	if len(reqs) != len(want) {
		t.Fatalf("%d requests, want %d", len(reqs), len(want))
	}
	for i, r := range reqs {
		if r.body != want[i] {
			t.Errorf("request %d body = %q, want %q", i, r.body, want[i])
		}
		if r.header.Get("X-Test") != "yes" || r.header.Get("Content-Type") != "application/json" {
			t.Errorf("request %d headers = %v", i, r.header)
		}
		if r.header.Get(sign.StripeHeader) != "" {
			t.Errorf("request %d signed without --sign", i)
		}
	}
	for _, s := range []string{"→ evt_1  invoice.paid  · 200", "→ evt_3  payment_intent.succeeded  · 200", "sent 3 events to " + srv.URL} {
		if !strings.Contains(out.String(), s) {
			t.Errorf("output lacks %q:\n%s", s, out.String())
		}
	}
}

func TestSendSignsStripe(t *testing.T) {
	srv, got := capture(t, ok)
	now := time.Unix(1_700_000_000, 0)
	body := `{"id":"evt_1","type":"invoice.paid"}`
	var out strings.Builder
	err := Send(context.Background(), SendOptions{
		Files: []string{"-"}, Stdin: strings.NewReader(body + "\n"), To: srv.URL, Timeout: time.Second,
		Sign: "stripe", Secret: "whsec_test", SignAge: 10 * time.Minute, Now: func() time.Time { return now },
	}, &out, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	h := got()[0].header.Get(sign.StripeHeader)
	if want := sign.Stripe("whsec_test", now.Add(-10*time.Minute), []byte(body)); h != want {
		t.Errorf("signature = %q, want %q", h, want)
	}
	if !strings.Contains(out.String(), "signed 10m0s ago") {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestSendReportsRejections(t *testing.T) {
	srv, got := capture(t, func(n int) int {
		if n == 2 {
			return 400
		}
		return 200
	})
	f := writeFile(t, "e.json", `[{"id":"a"},{"id":"b"},{"id":"c"}]`)
	err := Send(context.Background(), SendOptions{Files: []string{f}, To: srv.URL, Timeout: time.Second}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "1 of 3 events got a non-2xx answer") {
		t.Errorf("err = %v", err)
	}
	if len(got()) != 3 {
		t.Errorf("a rejection should not stop the rest: %d sent", len(got()))
	}
}

func TestSendUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	f := writeFile(t, "e.json", `{"id":"a"}`)
	err := Send(context.Background(), SendOptions{Files: []string{f}, To: url, Timeout: time.Second}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "is hook-quake listen running?") {
		t.Errorf("err = %v", err)
	}
}

func TestSendErrors(t *testing.T) {
	good := writeFile(t, "good.json", `{"id":"a"}`)
	tests := []struct {
		name string
		mut  func(*SendOptions)
		want string
	}{
		{"bad json", func(o *SendOptions) { o.Files = []string{writeFile(t, "b.json", `{"id":`)} }, "not valid JSON"},
		{"not an object", func(o *SendOptions) { o.Files = []string{writeFile(t, "n.json", `42`)} }, "want an event object or an array"},
		{"array of strings", func(o *SendOptions) { o.Files = []string{writeFile(t, "s.json", `[{"id":"a"},"x"]`)} }, "s.json[1]: want an event object"},
		{"empty array", func(o *SendOptions) { o.Files = []string{writeFile(t, "e.json", `[]`)} }, "has no events"},
		{"missing file", func(o *SendOptions) { o.Files = []string{"nope.json"} }, "nope.json"},
		{"bad url", func(o *SendOptions) { o.To = "localhost:4400" }, "--to"},
		{"bad header", func(o *SendOptions) { o.Headers = []string{"novalue"} }, "--header"},
		{"unknown provider", func(o *SendOptions) { o.Sign = "paypal" }, "only stripe"},
		{"no secret", func(o *SendOptions) { o.Sign = "stripe" }, "needs a secret"},
		{"age without sign", func(o *SendOptions) { o.SignAge = time.Minute }, "--sign-age needs --sign"},
		{"header conflicts", func(o *SendOptions) {
			o.Sign, o.Secret, o.Headers = "stripe", "s", []string{"Stripe-Signature: x"}
		}, "conflicts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := SendOptions{Files: []string{good}, To: "http://127.0.0.1:1", Timeout: time.Second}
			tt.mut(&o)
			err := Send(context.Background(), o, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}
