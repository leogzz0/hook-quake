package sign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"testing"
	"time"
)

// verify checks a header the way Stripe's libraries do.
func verify(header, secret string, body []byte, now time.Time, tolerance time.Duration) bool {
	var ts string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, _ := strings.Cut(part, "=")
		switch k {
		case "t":
			ts = v
		case "v1":
			sigs = append(sigs, v)
		}
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || now.Sub(time.Unix(sec, 0)) > tolerance {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + string(body)))
	want := hex.EncodeToString(mac.Sum(nil))
	for _, s := range sigs {
		if hmac.Equal([]byte(s), []byte(want)) {
			return true
		}
	}
	return false
}

func TestStripe(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	body := []byte(`{"id":"evt_1","type":"invoice.paid"}`)
	h := Stripe("whsec_test", now, body)
	if !strings.HasPrefix(h, "t=1700000000,v1=") || len(h) != len("t=1700000000,v1=")+64 {
		t.Fatalf("header = %q", h)
	}
	if !verify(h, "whsec_test", body, now, 5*time.Minute) {
		t.Error("fresh signature rejected")
	}
	if verify(h, "whsec_other", body, now, 5*time.Minute) {
		t.Error("wrong secret accepted")
	}
	if verify(h, "whsec_test", append(body, ' '), now, 5*time.Minute) {
		t.Error("changed body accepted")
	}
	if verify(Stripe("whsec_test", now.Add(-10*time.Minute), body), "whsec_test", body, now, 5*time.Minute) {
		t.Error("10-minute-old signature accepted")
	}
}
