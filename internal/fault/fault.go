// Package fault makes the seeded chaos decisions for each event.
//
// Every decision about an event comes from a random source seeded with
// (run seed, event identity). An event's identity is its ID plus how many
// times that ID was seen before in the run. So the same seed and the same
// events give the same decisions, whatever order the events arrive in and
// however requests interleave.
package fault

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/leogzz0/hook-quake/internal/config"
)

// Config is the fault settings for one event.
type Config struct {
	Dup        float64              // probability that an event is duplicated
	DupCount   config.IntRange      // extra copies when duplicated
	DupSpacing config.DurationRange // gap before each extra copy
	Delay      config.DurationRange // delay before the first copy
}

// Copy is one planned delivery of an event, before retries.
type Copy struct {
	N     int           // 1-based copy number
	At    time.Duration // when to send, relative to the event's release
	Delay time.Duration // the delay fault applied to the first copy
}

// Plan is the set of deliveries planned for one event.
type Plan struct {
	Identity string
	Copies   []Copy
}

// Duplicated reports whether the plan has extra copies.
func (p Plan) Duplicated() bool { return len(p.Copies) > 1 }

// Planner turns events into plans. It is safe for concurrent use.
type Planner struct {
	Seed int64

	mu   sync.Mutex
	seen map[string]int
}

// NewPlanner returns a Planner for a run with the given seed.
func NewPlanner(seed int64) *Planner {
	return &Planner{Seed: seed, seen: map[string]int{}}
}

// Identity returns the identity of the next event with this ID and counts it.
func (p *Planner) Identity(eventID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := p.seen[eventID]
	p.seen[eventID] = n + 1
	return eventID + "#" + strconv.Itoa(n)
}

// Plan decides the copies and delays for the event with this identity.
// It is a pure function of (seed, identity, cfg).
func (p *Planner) Plan(identity string, cfg Config) Plan {
	rng := RNG(p.Seed, "event", identity)

	// Draw every value, used or not, so one setting never shifts another's dice.
	dupRoll := rng.Float64()
	extra := intIn(rng, cfg.DupCount)
	delay := durIn(rng, cfg.Delay)

	copies := []Copy{{N: 1, At: delay, Delay: delay}}
	if cfg.Dup > 0 && dupRoll < cfg.Dup {
		at := delay
		for i := 0; i < extra; i++ {
			at += durIn(rng, cfg.DupSpacing)
			copies = append(copies, Copy{N: i + 2, At: at})
		}
	}
	return Plan{Identity: identity, Copies: copies}
}

// Shuffle returns a seeded permutation of identities for one reorder batch.
// The result depends only on the seed and the set of identities, not on the
// order they arrived in.
func Shuffle(seed int64, identities []string) []string {
	out := append([]string(nil), identities...)
	sort.Strings(out)
	key := ""
	for _, id := range out {
		key += id + "\x00"
	}
	rng := RNG(seed, "reorder", key)
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// RNG returns a random source derived from the seed, a domain and a key.
func RNG(seed int64, domain, key string) *rand.Rand {
	h := sha256.New()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(seed))
	h.Write(b[:])
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write([]byte(key))
	sum := h.Sum(nil)
	return rand.New(rand.NewPCG(binary.BigEndian.Uint64(sum[:8]), binary.BigEndian.Uint64(sum[8:16])))
}

func intIn(rng *rand.Rand, r config.IntRange) int {
	if r.Max <= r.Min {
		return r.Min
	}
	return r.Min + rng.IntN(r.Max-r.Min+1)
}

func durIn(rng *rand.Rand, r config.DurationRange) time.Duration {
	if r.Max <= r.Min {
		return r.Min
	}
	// Millisecond resolution keeps recorded offsets readable.
	span := (r.Max - r.Min) / time.Millisecond
	return r.Min + time.Duration(rng.Int64N(int64(span)+1))*time.Millisecond
}
