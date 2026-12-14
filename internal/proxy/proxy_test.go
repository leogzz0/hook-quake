package proxy

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/pipeline"
	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/schedule"
)

const stripeSecret = "whsec_test_secret"

// signStripe builds a Stripe-Signature header: t=<ts>,v1=HMAC_SHA256(secret, "<ts>.<body>").
func signStripe(ts int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(stripeSecret))
	mac.Write([]byte(strconv.FormatInt(ts, 10) + "."))
	mac.Write(body)
	return "t=" + strconv.FormatInt(ts, 10) + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

// verifyStripe checks a Stripe-Signature header the way Stripe's libraries do.
func verifyStripe(header string, body []byte) bool {
	var ts, sig string
	for _, part := range strings.Split(header, ",") {
		k, v, _ := strings.Cut(part, "=")
		switch k {
		case "t":
			ts = v
		case "v1":
			sig = v
		}
	}
	t, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return false
	}
	return hmac.Equal([]byte(signStripe(t, body)), []byte("t="+ts+",v1="+sig))
}

type received struct {
	method string
	header http.Header
	body   []byte
}

func TestPassThroughKeepsSignedRequestIntact(t *testing.T) {
	got := make(chan received, 1)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- received{r.Method, r.Header.Clone(), body}
		w.WriteHeader(http.StatusOK)
	}))
	defer app.Close()

	run, err := record.Create(t.TempDir(), record.Meta{Command: "test", Seed: 42, Forward: app.URL})
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	p, pl := newTestProxy(run, deliver.New(app.URL+"/webhooks", 5*time.Second), &console.Printer{Out: &out, Err: &errOut})
	hq := httptest.NewServer(p)
	defer hq.Close()

	// Odd but legal JSON: spacing, key order and unicode must survive byte for byte.
	body := []byte("{\"id\":\"evt_8f2a\",  \"type\":\"payment_intent.succeeded\",\n \"data\":{\"amount\":1000,\"note\":\"caf\u00e9 \\u00e9\"}}")
	ts := time.Now().Unix()
	req, _ := http.NewRequest(http.MethodPost, hq.URL+"/?from=stripe", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Stripe-Signature", signStripe(ts, body))
	req.Header.Set("User-Agent", "Stripe/1.0 (+https://stripe.com/docs/webhooks)")
	req.Header.Add("X-Multi", "a")
	req.Header.Add("X-Multi", "b")
	req.Header.Set("Connection", "X-Hop-Secret")
	req.Header.Set("X-Hop-Secret", "must not be forwarded")

	// The provider must not send Accept-Encoding, so we can check hook-quake doesn't add one.
	provider := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	resp, err := provider.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("provider got %d, want 200", resp.StatusCode)
	}

	var r received
	select {
	case r = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("app never received the webhook")
	}
	pl.Stop(5 * time.Second)
	if err := run.Close(time.Now()); err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(r.body, body) {
		t.Errorf("body changed:\n got %q\nwant %q", r.body, body)
	}
	if !verifyStripe(r.header.Get("Stripe-Signature"), r.body) {
		t.Errorf("signature no longer verifies: %q", r.header.Get("Stripe-Signature"))
	}
	if r.method != http.MethodPost {
		t.Errorf("method = %s", r.method)
	}
	for name, want := range map[string]string{
		"Content-Type": "application/json; charset=utf-8",
		"User-Agent":   "Stripe/1.0 (+https://stripe.com/docs/webhooks)",
	} {
		if g := r.header.Get(name); g != want {
			t.Errorf("%s = %q, want %q", name, g, want)
		}
	}
	if g := r.header.Values("X-Multi"); len(g) != 2 || g[0] != "a" || g[1] != "b" {
		t.Errorf("X-Multi = %q, want [a b]", g)
	}
	if g := r.header.Get("X-Hop-Secret"); g != "" {
		t.Errorf("hop-by-hop header was forwarded: %q", g)
	}
	// Headers hook-quake must not invent.
	for _, name := range []string{"Accept-Encoding", "X-Forwarded-For", "Via"} {
		if g := r.header.Get(name); g != "" {
			t.Errorf("%s was added: %q", name, g)
		}
	}

	// The recorded body is the exact bytes received.
	stored, err := os.ReadFile(filepath.Join(run.Dir, "events", "000001.body"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, body) {
		t.Errorf("recorded body differs from received body")
	}

	f, err := os.Open(filepath.Join(run.Dir, "deliveries.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []record.Delivery
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var d record.Delivery
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, d)
	}
	if len(lines) != 1 {
		t.Fatalf("got %d delivery records, want 1", len(lines))
	}
	if d := lines[0]; d.EventID != "evt_8f2a" || d.Status != 200 || d.Outcome != "2xx" || d.Attempt != 1 {
		t.Errorf("delivery record = %+v", d)
	}

	if !strings.Contains(out.String(), "→ evt_8f2a  payment_intent.succeeded  · 200 · ") {
		t.Errorf("console line = %q", out.String())
	}
	if errOut.Len() > 0 {
		t.Errorf("unexpected errors: %s", errOut.String())
	}
}

func TestGetIsNotRecorded(t *testing.T) {
	run, err := record.Create(t.TempDir(), record.Meta{Command: "test"})
	if err != nil {
		t.Fatal(err)
	}
	p, pl := newTestProxy(run, deliver.New("http://127.0.0.1:1", time.Second), &console.Printer{Out: io.Discard, Err: io.Discard})
	hq := httptest.NewServer(p)
	defer hq.Close()

	resp, err := http.Get(hq.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET got %d, want 200", resp.StatusCode)
	}
	pl.Stop(time.Second)
	run.Close(time.Now())
	entries, _ := os.ReadDir(filepath.Join(run.Dir, "events"))
	if len(entries) != 0 {
		t.Errorf("GET was recorded as an event (%d files)", len(entries))
	}
}

func TestProviderGets200EvenWhenAppFails(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer app.Close()

	run, err := record.Create(t.TempDir(), record.Meta{Command: "test"})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	p, pl := newTestProxy(run, deliver.New(app.URL, time.Second), &console.Printer{Out: &out, Err: io.Discard})
	hq := httptest.NewServer(p)
	defer hq.Close()

	resp, err := http.Post(hq.URL, "application/json", strings.NewReader(`{"id":"evt_1","type":"invoice.paid"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("provider got %d, want 200", resp.StatusCode)
	}
	pl.Stop(5 * time.Second)
	run.Close(time.Now())
	if !strings.Contains(out.String(), "· 500 ·") {
		t.Errorf("console line = %q, want status 500", out.String())
	}
}

// newTestProxy wires a Proxy to a pipeline with no faults and no retries.
func newTestProxy(run *record.Run, d *deliver.Deliverer, log *console.Printer) (*Proxy, *pipeline.Pipeline) {
	pl := pipeline.New(pipeline.Config{Seed: 1}, schedule.RealClock{}, d, run, log)
	return New(run, pl, log), pl
}
