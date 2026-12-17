// Package sign produces provider webhook signatures for hand-made events.
package sign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"
)

// StripeHeader is the header Stripe puts its signature in.
const StripeHeader = "Stripe-Signature"

// Stripe returns a Stripe-Signature value for body signed at the given time:
//
//	t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>
//
// This is the scheme Stripe's libraries verify, with secret the endpoint's
// signing secret (whsec_…), used as given.
func Stripe(secret string, at time.Time, body []byte) string {
	ts := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(body)
	return "t=" + ts + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}
