package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/sign"
)

// SecretEnv is the environment variable send reads the signing secret from.
const SecretEnv = "HOOK_QUAKE_SECRET"

// SendOptions configures send.
type SendOptions struct {
	Files    []string // JSON files; "-" reads stdin
	To       string
	Headers  []string // "Name: value"
	Sign     string   // "" or "stripe"
	Secret   string
	SignAge  time.Duration // sign as if the event was created this long ago
	Interval time.Duration // wait between events
	Timeout  time.Duration

	Stdin io.Reader
	Now   func() time.Time
}

func newSendCmd() *cobra.Command {
	o := SendOptions{Now: time.Now}
	cmd := &cobra.Command{
		Use:   "send <event.json>...",
		Short: "Inject an event by hand, for offline demos or providers without a sandbox",
		Long: `Send webhook events from JSON files to a running hook-quake, as a provider would.
Each file holds one event object, or an array of events sent in order.
Use - to read from stdin. The bytes are sent as written in the file.

With --sign stripe, each event gets a Stripe-Signature header made with the
secret from --secret or $` + SecretEnv + `, so your app's signature check
passes. --sign-age backdates that signature to test timestamp checks.`,
		Example: `  hook-quake send fixtures/payment_succeeded.json
  hook-quake send fixtures/*.json --interval 500ms
  HOOK_QUAKE_SECRET=whsec_... hook-quake send event.json --sign stripe
  hook-quake send event.json --sign stripe --sign-age 10m   # should be rejected
  cat events.json | hook-quake send -`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			o.Files = args
			if o.Secret == "" {
				o.Secret = os.Getenv(SecretEnv)
			}
			o.Stdin = cmd.InOrStdin()
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return Send(ctx, o, cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&o.To, "to", "http://localhost:4400", "where to send: hook-quake, or your app directly")
	fl.StringArrayVarP(&o.Headers, "header", "H", nil, `extra header, "Name: value" (repeatable)`)
	fl.StringVar(&o.Sign, "sign", "", "sign each event like a provider: stripe")
	fl.StringVar(&o.Secret, "secret", "", "signing secret (default $"+SecretEnv+")")
	fl.DurationVar(&o.SignAge, "sign-age", 0, "backdate the signature by this much, e.g. 10m")
	fl.DurationVar(&o.Interval, "interval", 0, "wait between events")
	fl.DurationVar(&o.Timeout, "timeout", 10*time.Second, "how long to wait for each answer")
	return cmd
}

// outgoing is one event to send.
type outgoing struct {
	source string // file name, plus [i] for array elements
	body   []byte
}

// Send posts every event in o.Files to o.To, in order.
func Send(ctx context.Context, o SendOptions, stdout, stderr io.Writer) error {
	log := &console.Printer{Out: stdout, Err: stderr}
	if o.Now == nil {
		o.Now = time.Now
	}
	header, err := o.validate()
	if err != nil {
		return err
	}
	var events []outgoing
	for _, f := range o.Files {
		evs, err := readEvents(f, o.Stdin)
		if err != nil {
			return err
		}
		events = append(events, evs...)
	}

	client := &http.Client{
		Timeout:       o.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	rejected := 0
	for i, ev := range events {
		if i > 0 && o.Interval > 0 {
			select {
			case <-time.After(o.Interval):
			case <-ctx.Done():
				return fmt.Errorf("stopped after %s", count(i, "event", "events"))
			}
		}
		status, latency, err := o.post(ctx, client, header, ev.body)
		id, typ := event.Labels(ev.body)
		line := fmt.Sprintf("→ %s  %s", id, typ)
		if o.Sign != "" {
			tag := "signed"
			if o.SignAge > 0 {
				tag += " " + console.FormatDuration(o.SignAge) + " ago"
			}
			line += "  " + tag
		}
		if err != nil {
			log.Infof("%s  · error", line)
			return fmt.Errorf("%s: could not reach %s: %w (is hook-quake listen running?)", ev.source, o.To, err)
		}
		log.Infof("%s  · %d · %dms", line, status, latency.Milliseconds())
		if status < 200 || status > 299 {
			rejected++
		}
	}

	log.Infof("\nsent %s to %s", count(len(events), "event", "events"), o.To)
	if rejected > 0 {
		return fmt.Errorf("%d of %s got a non-2xx answer", rejected, count(len(events), "event", "events"))
	}
	return nil
}

// validate checks the options and returns the headers every event gets.
func (o SendOptions) validate() (http.Header, error) {
	u, err := url.Parse(o.To)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("--to %q: want an http:// or https:// URL", o.To)
	}
	if o.Timeout <= 0 {
		return nil, errors.New("--timeout must be positive")
	}
	if o.Interval < 0 || o.SignAge < 0 {
		return nil, errors.New("--interval and --sign-age cannot be negative")
	}
	switch o.Sign {
	case "":
		if o.SignAge > 0 {
			return nil, errors.New("--sign-age needs --sign stripe")
		}
	case "stripe":
		if o.Secret == "" {
			return nil, fmt.Errorf("--sign stripe needs a secret: pass --secret or set $%s", SecretEnv)
		}
	default:
		return nil, fmt.Errorf("--sign %q: only stripe is supported", o.Sign)
	}

	h := http.Header{}
	for _, raw := range o.Headers {
		name, value, ok := strings.Cut(raw, ":")
		name = strings.TrimSpace(name)
		if !ok || name == "" || strings.ContainsAny(name, " \t") {
			return nil, fmt.Errorf("--header %q: want \"Name: value\"", raw)
		}
		h.Add(name, strings.TrimSpace(value))
	}
	if o.Sign == "stripe" && h.Get(sign.StripeHeader) != "" {
		return nil, fmt.Errorf("--header %s conflicts with --sign stripe", sign.StripeHeader)
	}
	if h.Get("Content-Type") == "" {
		h.Set("Content-Type", "application/json")
	}
	if h.Get("User-Agent") == "" {
		h.Set("User-Agent", "hook-quake-send/"+Version)
	}
	return h, nil
}

func (o SendOptions) post(ctx context.Context, client *http.Client, header http.Header, body []byte) (int, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.To, bytes.NewReader(body))
	if err != nil {
		return 0, 0, err
	}
	req.Header = header.Clone()
	if o.Sign == "stripe" {
		req.Header.Set(sign.StripeHeader, sign.Stripe(o.Secret, o.Now().Add(-o.SignAge), body))
	}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	return resp.StatusCode, time.Since(start), nil
}

// readEvents reads one event object, or an array of them, from a file or stdin.
func readEvents(path string, stdin io.Reader) ([]outgoing, error) {
	var data []byte
	var err error
	if path == "-" {
		if stdin == nil {
			stdin = os.Stdin
		}
		data, err = io.ReadAll(stdin)
		path = "stdin"
	} else {
		data, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	data = bytes.TrimSpace(data)
	if !json.Valid(data) {
		var syn *json.SyntaxError
		if err := json.Unmarshal(data, new(any)); errors.As(err, &syn) {
			return nil, fmt.Errorf("%s: not valid JSON: %v (at byte %d)", path, syn, syn.Offset)
		}
		return nil, fmt.Errorf("%s: not valid JSON", path)
	}
	switch {
	case len(data) > 0 && data[0] == '{':
		return []outgoing{{source: path, body: data}}, nil
	case len(data) > 0 && data[0] == '[':
		var items []json.RawMessage // keeps each element's bytes as written
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("%s: the array has no events", path)
		}
		out := make([]outgoing, len(items))
		for i, it := range items {
			if len(it) == 0 || it[0] != '{' {
				return nil, fmt.Errorf("%s[%d]: want an event object", path, i)
			}
			out[i] = outgoing{source: fmt.Sprintf("%s[%d]", path, i), body: it}
		}
		return out, nil
	}
	return nil, fmt.Errorf("%s: want an event object or an array of events", path)
}
