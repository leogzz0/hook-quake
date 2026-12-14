package fault

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/config"
)

var chaos = Config{
	Dup:        0.3,
	DupCount:   config.IntRange{Min: 1, Max: 2},
	DupSpacing: config.DurationRange{Min: 0, Max: 2 * time.Second},
	Delay:      config.DurationRange{Min: 0, Max: 3 * time.Second},
}

func ids(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("evt_%03d", i)
	}
	return out
}

func planAll(seed int64, order []string) map[string]Plan {
	p := NewPlanner(seed)
	out := map[string]Plan{}
	for _, id := range order {
		ident := p.Identity(id)
		out[ident] = p.Plan(ident, chaos)
	}
	return out
}

func TestSameSeedSameDecisionsInAnyOrder(t *testing.T) {
	events := ids(200)
	want := planAll(42, events)

	shuffled := append([]string(nil), events...)
	rand.New(rand.NewPCG(1, 2)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	if got := planAll(42, shuffled); !reflect.DeepEqual(got, want) {
		t.Fatal("plans changed when events arrived in a different order")
	}
}

func TestDifferentSeedDifferentDecisions(t *testing.T) {
	events := ids(200)
	if reflect.DeepEqual(planAll(42, events), planAll(43, events)) {
		t.Fatal("seeds 42 and 43 gave identical plans for 200 events")
	}
}

func TestPlanInvariants(t *testing.T) {
	plans := planAll(7, ids(2000))
	dups := 0
	for ident, p := range plans {
		if len(p.Copies) < 1 || len(p.Copies) > 1+chaos.DupCount.Max {
			t.Fatalf("%s: %d copies", ident, len(p.Copies))
		}
		if p.Duplicated() {
			dups++
		}
		first := p.Copies[0]
		if first.N != 1 || first.At < chaos.Delay.Min || first.At > chaos.Delay.Max || first.At != first.Delay {
			t.Fatalf("%s: bad first copy %+v", ident, first)
		}
		for i := 1; i < len(p.Copies); i++ {
			c, prev := p.Copies[i], p.Copies[i-1]
			if c.N != i+1 || c.At < prev.At || c.At-prev.At > chaos.DupSpacing.Max {
				t.Fatalf("%s: bad copy %d %+v after %+v", ident, i, c, prev)
			}
		}
	}
	// 30% of 2000 = 600; allow wide margin, this only guards against a broken roll.
	if dups < 450 || dups > 750 {
		t.Errorf("duplicated %d of 2000 events at p=0.3", dups)
	}
}

func TestNoChaosIsOneImmediateCopy(t *testing.T) {
	p := NewPlanner(1)
	plan := p.Plan(p.Identity("evt_1"), Config{DupCount: config.IntRange{Min: 1, Max: 2}})
	if len(plan.Copies) != 1 || plan.Copies[0].At != 0 {
		t.Errorf("plan = %+v", plan)
	}
}

func TestRepeatedIDGetsNewIdentity(t *testing.T) {
	p := NewPlanner(1)
	a, b := p.Identity("evt_1"), p.Identity("evt_1")
	if a == b {
		t.Errorf("same identity for two arrivals of evt_1: %s", a)
	}
}

func TestShuffleDependsOnSetNotOrder(t *testing.T) {
	a := Shuffle(42, []string{"a#0", "b#0", "c#0", "d#0", "e#0"})
	b := Shuffle(42, []string{"e#0", "c#0", "a#0", "d#0", "b#0"})
	if !reflect.DeepEqual(a, b) {
		t.Errorf("shuffle depends on input order: %v vs %v", a, b)
	}
	if len(a) != 5 {
		t.Errorf("lost elements: %v", a)
	}
}
