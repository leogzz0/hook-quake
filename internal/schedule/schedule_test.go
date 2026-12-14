package schedule

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestSchedulerRunsInTimeOrder(t *testing.T) {
	clk := NewFakeClock(time.Unix(0, 0))
	s := New(clk)
	var mu sync.Mutex
	var got []string
	add := func(name string) func() {
		return func() { mu.Lock(); got = append(got, name); mu.Unlock() }
	}
	s.After(3*time.Second, add("c"), nil)
	s.After(1*time.Second, add("a"), nil)
	s.After(1*time.Second, add("a2"), nil) // tie: creation order
	s.After(2*time.Second, func() {
		add("b")()
		s.After(500*time.Millisecond, add("b+0.5"), nil) // scheduled from inside a job
	}, nil)

	clk.Advance(2 * time.Second)
	if want := []string{"a", "a2", "b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after 2s got %v, want %v", got, want)
	}
	clk.Advance(5 * time.Second)
	if want := []string{"a", "a2", "b", "b+0.5", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after 7s got %v, want %v", got, want)
	}
	if s.Pending() != 0 {
		t.Errorf("pending = %d", s.Pending())
	}
	s.Wait()
}

func TestStopCancelsPending(t *testing.T) {
	clk := NewFakeClock(time.Unix(0, 0))
	s := New(clk)
	ran, cancelled := 0, []int{}
	for i := 1; i <= 3; i++ {
		i := i
		s.After(time.Duration(i)*time.Second, func() { ran++ }, func() { cancelled = append(cancelled, i) })
	}
	clk.Advance(time.Second)
	if n := s.Stop(); n != 2 {
		t.Errorf("Stop cancelled %d, want 2", n)
	}
	clk.Advance(time.Minute)
	s.Wait()
	if ran != 1 || !reflect.DeepEqual(cancelled, []int{2, 3}) {
		t.Errorf("ran=%d cancelled=%v", ran, cancelled)
	}
	if s.After(time.Second, func() { ran++ }, nil) {
		t.Error("After succeeded on a stopped scheduler")
	}
}

func TestRealClock(t *testing.T) {
	s := New(RealClock{})
	done := make(chan struct{})
	s.After(10*time.Millisecond, func() { close(done) }, nil)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("job never ran")
	}
	s.Wait()
}
