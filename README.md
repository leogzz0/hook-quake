# hook-quake

**Break your webhook integration before production does.**

hook-quake is a local proxy and CLI that sits between a webhook provider and your app. It re-delivers events the way real providers behave on a bad day: duplicated, out of order, late, and retried. It only speaks HTTP, so it works with any language or framework.

> **Status:** early development. Every command below works when built from source; the first release (v0.1.0) is in progress.

---

## Why

Webhook providers promise **at-least-once, unordered** delivery. Most webhook handlers are written and tested as if delivery were **exactly-once and in order**.

In development, every webhook arrives once, in order, and on time. In production:

- **Duplicates.** If your endpoint was slow to answer, the provider sends the same event again. Without idempotency, a user gets credited twice.
- **Out of order.** A late `payment.pending` lands after `payment.succeeded` and rolls an order back to pending.
- **Delays and retries.** Events arrive minutes late, or in bursts after an outage.

These bugs rarely show up in tests because nobody triggers them on purpose. hook-quake triggers them on purpose, on your laptop or in CI.

## How it works

```
Provider ──webhook──► ┌──────────── hook-quake ────────────┐ ──deliver──► Your app
(Stripe, Mercado      │ receive & record                   │ ◄──status──  POST /webhooks
 Pago, or             │   → fault engine (seeded):         │
 hook-quake send)     │     duplicate · reorder · delay    │
                      │   → deliver, retry on 5xx/timeout  │
                      └─────────────────┬──────────────────┘
                                        ▼
                             .hook-quake/runs  →  report · replay
```

- Request bodies and headers pass through **untouched**, so your signature checks keep working.
- Every run is **seeded**: the same seed and the same events produce the same chaos. Each event's duplicates and delays depend only on the seed and the event's ID, not on arrival order. Which events share a reorder window depends on when they arrive, so use `replay` for an exact repeat.
- Every delivery is recorded, so you can **replay** a run after fixing your code.

## Quick start

```bash
# 1. Start hook-quake in front of your app
hook-quake listen \
  --port 4400 \
  --forward http://localhost:8000/webhooks \
  --dup 0.3 --reorder-window 5s --delay 0-3s \
  --seed 42

# 2. Point your provider at hook-quake instead of your app, e.g. with the Stripe CLI
stripe listen --forward-to localhost:4400

# 3. Trigger some events and watch what your app does with them
stripe trigger payment_intent.succeeded
```

Each delivery prints one line:

```
→ evt_8f2a  payment_intent.succeeded  copy 2/3  · 500 · 120ms
→ evt_91c0  invoice.paid  reordered  · 200 · 35ms
```

## Faults

| Fault | What hook-quake does | Bug it exposes |
| --- | --- | --- |
| Duplicate | Delivers the same request one or more extra times, byte for byte | Missing idempotency: double credits, double emails, double fulfilment |
| Reorder | Holds events inside a time window and delivers them shuffled | State machines that trust arrival order |
| Delay | Waits a fixed or random time before delivering | Races between the webhook and the user's own request |
| Provider retry | Re-delivers on a backoff schedule when your app answers non-2xx or times out | Handlers that partly succeed, fail, then repeat the successful part |
| Stale timestamp (opt-in, `--stale`) | Holds some events until the provider's signature tolerance has passed, then delivers them | Missing or wrong timestamp checks |

## Commands

| Command | What it does |
| --- | --- |
| `hook-quake listen` | Start the proxy, configured with flags |
| `hook-quake run <scenario.yaml>` | Start the proxy, configured from a scenario file |
| `hook-quake send <event.json>` | Inject an event by hand, for offline demos or providers without a sandbox |
| `hook-quake replay <run-id>` | Re-deliver a recorded run with the same seed and timing |
| `hook-quake report <run-id>` | Print the report of a past run (`last` for the most recent, `--json` for every delivery) |

Main flags for `listen`:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--port` | `4400` | Port hook-quake listens on |
| `--forward` | required | Your app's webhook URL |
| `--timeout` | `10s` | How long to wait for your app to answer before counting a timeout |
| `--dup` | `0` | Probability (0 to 1) that an event is duplicated |
| `--dup-count` | `1-2` | Extra copies per duplicated event |
| `--dup-spacing` | `0-2s` | Gap before each extra copy of a duplicated event |
| `--reorder-window` | `0s` | Events inside this window can be shuffled |
| `--delay` | `0s` | Fixed (`2s`) or random (`0-5s`) delay before each delivery |
| `--retry` | `on` | Retry like a provider on non-2xx or timeout |
| `--retry-backoff` | `5s,30s,2m` | Wait before each retry; the number of entries is the retry limit |
| `--stale` | `off` | Probability (0 to 1, or `on` for every event) that an event is held past the signature tolerance |
| `--tolerance` | `5m` | Your provider's signature tolerance (Stripe: 5m) |
| `--seed` | random | Makes a run reproducible; printed at the start of every run |
| `--record` | `.hook-quake/runs` | Where runs are stored |

A stale event is held for the tolerance plus a tenth of it (at most 30s more), so 5m30s with Stripe's default. Your app should reject it. A stale event is never retried, because a real provider signs each retry afresh and hook-quake can't. Without `--stale`, hook-quake warns at start when your delays and retries could push a delivery past the tolerance by accident.

## Scenario files

Commit a scenario to your repo so your whole team (and CI) runs the same chaos:

```yaml
version: 1
name: payments-bad-day
seed: 42

listen:
  port: 4400

forward:
  url: http://localhost:8000/webhooks
  timeout: 10s

faults:
  duplicate:
    probability: 0.3
    extra_copies: 1-2
    spacing: 0-2s
  reorder:
    window: 5s
  delay:
    range: 0-3s
  retry:
    on_status: ["5xx", "timeout"]
    backoff: [5s, 30s, 2m]

# Stronger faults for specific event types
rules:
  - match:
      json_path: $.type
      equals: payment_intent.succeeded
    faults:
      duplicate:
        probability: 1.0
```

```bash
hook-quake run payments-bad-day.yaml
hook-quake run payments-bad-day.yaml --seed 7     # flags override the file: --seed, --port, --forward
hook-quake run payments-bad-day.yaml --check      # validate and print what it would do, then exit
```

Only `version` and `forward.url` are required. Everything else defaults to what `listen` does: no faults, port 4400, a 10s timeout, and retries on any non-2xx answer after 5s, 30s and 2m. `on_status` accepts `3xx`, `4xx`, `5xx`, `timeout`, `error` and `non-2xx`. An empty `backoff: []` turns retries off. Stale events are set with `stale: {probability: 0.1, tolerance: 5m}` under `faults`.

**Rules** change the duplicate, delay and stale faults for matching events. A rule matches when the event's JSON value at `json_path` equals `equals`. Paths are dotted, like `$.type` or `$.data.object.status`. A rule only replaces the fields it sets; the rest come from the top-level `faults`. When several rules match, they apply in order, so a later rule wins. Reorder, retry and the stale tolerance apply to the whole run, so they can't be set in a rule.

Mistakes are reported all at once, with the line of each one:

```
hook-quake: invalid scenario:
  payments-bad-day.yaml:7: forward.url: want an http:// or https:// URL, got "localhost:8000"
  payments-bad-day.yaml:12: unknown field "probabilty"
```

## Sending events by hand

No sandbox, no internet, or a demo to give? `send` plays the provider: it posts events from JSON files to hook-quake, which then applies its faults as usual.

```bash
hook-quake send fixtures/payment_succeeded.json          # one event object
hook-quake send fixtures/checkout.json --interval 500ms   # an array of events, sent in order
cat event.json | hook-quake send -                        # from stdin

# Sign like Stripe, so your app's signature check passes
HOOK_QUAKE_SECRET=whsec_... hook-quake send event.json --sign stripe

# Sign as if the event were 10 minutes old: your app should answer 4xx
hook-quake send event.json --sign stripe --sign-age 10m --to http://localhost:8000/webhooks
```

Each event is sent byte for byte as it is written in the file. `send` exits with an error if any event got a non-2xx answer, so it also works as a quick check in CI.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--to` | `http://localhost:4400` | Where to send: hook-quake, or your app directly |
| `--header`, `-H` | none | Extra header, `"Name: value"` (repeatable) |
| `--sign` | none | Sign each event like a provider: `stripe` |
| `--secret` | `$HOOK_QUAKE_SECRET` | Signing secret |
| `--sign-age` | `0s` | Backdate the signature, to test timestamp checks |
| `--interval` | `0s` | Wait between events |

## Reports

Every run ends with a summary, and writes `.hook-quake/runs/<run-id>/report.json` with one entry per delivery.

```
hook-quake run payments-bad-day  run=7c1e  seed=42  duration=00:02:14

Received from provider     18 events
Delivered to app           31 deliveries
  duplicated               7 events  (+11 copies)
  reordered                5 events
  delayed (avg)            1.4s  (12 events)
  provider retries         2

App responses
  2xx                      27
  5xx                      3     evt_8f2a (payment_intent.succeeded) x2, evt_91c0 (invoice.paid) x1
  timeout                  1     evt_77de (invoice.paid) x1

Replay     hook-quake replay 7c1e
```

Fixed the bug? Replay the exact same run and compare:

```bash
hook-quake replay 7c1e              # or: hook-quake replay last
```

A replay sends every first delivery of the original run again: the same events, the same duplicate copies, in the same order and at the same moments, byte for byte. Retries are not copied. They happened because your app failed, so in a replay they happen only if your app fails again, using the original run's retry settings. The replay is saved as a new run and ends with a comparison:

```
Compared with run 7c1e
                           before   after
  deliveries               31       29  (-2)
  2xx                      27       29  (+2)
  5xx                      3        0  (-3)
  timeout                  1        0  (-1)
  provider retries         2        0  (-2)
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--speed` | `1` | Replay this many times faster; retry waits shrink too |
| `--forward` | original URL | Send to a different URL |
| `--record` | `.hook-quake/runs` | Where runs are stored |

> **Signed events and replay.** Replay sends the recorded bytes unchanged, including the provider's signature header. Providers such as Stripe sign a timestamp and reject events older than a tolerance window (5 minutes for Stripe), so replaying an old run fails signature checks. When replaying, use your provider's test mode or relax the timestamp check in your local config.

## Try it on a broken app

`examples/naive-payments` is a small FastAPI + Postgres service with the classic webhook bugs: no idempotency, and order status set from whatever event arrived last.

```bash
cd examples/naive-payments
docker compose up
```

This starts the app, a fake provider and hook-quake. Watch the balance get credited twice, then check out the `fixed` branch and run it again.

## Install

> Available from v0.1.0.

```bash
# Homebrew
brew install leogzz0/tap/hook-quake

# Go
go install github.com/leogzz0/hook-quake@latest

# Docker
docker run --rm -p 4400:4400 ghcr.io/leogzz0/hook-quake listen --forward http://host.docker.internal:8000/webhooks
```

Prebuilt binaries for macOS, Linux and Windows are on the [Releases](../../releases) page.

## Roadmap

- **v1: inbound chaos.** Duplicates, reordering, delays, provider retries, scenario files, reports, replay, example app.
- **v2: outbound chaos.** Faults on your app's calls to third-party APIs: timeouts after the call succeeded (did the charge happen?), 429s with `Retry-After`, intermittent 5xx. Presets like `flaky-network` and `black-friday`. A live terminal view.
- **v3: verification in CI.** Checks defined in the scenario (for example, "order 123 was paid exactly once"), pass/fail exit codes, a GitHub Action and a pytest plugin.

## License

[MIT](LICENSE)