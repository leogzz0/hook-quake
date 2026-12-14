// Package event holds a received webhook request and the labels used to show it.
package event

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

// Event is one webhook request as received from the provider.
// Body and Header are kept byte for byte and are never modified.
type Event struct {
	Seq        int         // 1-based arrival order within a run
	ReceivedAt time.Time   // when hook-quake finished reading the request
	Method     string      // usually POST
	Path       string      // request path and query as received, for the record only
	Header     http.Header // original request headers
	Body       []byte      // original request body

	// ID and Type are display labels only. They never change what is delivered.
	ID   string
	Type string
}

// New builds an Event and fills in its display labels from the body.
func New(seq int, receivedAt time.Time, method, path string, header http.Header, body []byte) *Event {
	e := &Event{
		Seq:        seq,
		ReceivedAt: receivedAt,
		Method:     method,
		Path:       path,
		Header:     header.Clone(),
		Body:       body,
	}
	e.ID, e.Type = Labels(body)
	return e
}

// Labels extracts an event ID and type from a webhook body.
//
// It understands the common shapes used by Stripe ({"id": "evt_…", "type": "…"})
// and Mercado Pago ({"id": 123, "type": "payment", "action": "payment.created",
// "data": {"id": "…"}}). If no ID is found, it falls back to a short hash of the
// body, prefixed with "body:". If no type is found, the type is "-".
func Labels(body []byte) (id, typ string) {
	var doc map[string]any
	if json.Unmarshal(body, &doc) == nil {
		id = scalar(doc["id"])
		if id == "" {
			if data, ok := doc["data"].(map[string]any); ok {
				id = scalar(data["id"])
			}
		}
		// Mercado Pago's "action" (payment.created) is more specific than its "type" (payment).
		typ = scalar(doc["action"])
		if typ == "" {
			typ = scalar(doc["type"])
		}
	}
	if id == "" {
		id = "body:" + ShortHash(body)
	}
	if typ == "" {
		typ = "-"
	}
	return id, typ
}

// ShortHash returns the first 8 hex characters of the body's SHA-256.
func ShortHash(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:4])
}

func scalar(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case json.Number:
		return x.String()
	default:
		return ""
	}
}
