package journal

import (
	"strings"
	"testing"
	"time"
)

func TestEventsKeepTheLastOnesAndWakeReaders(t *testing.T) {
	e := NewEvents(3)
	_, more := e.After(0)
	for _, r := range []string{"a", "b", "c", "d"} {
		e.Add(Normal, r, "Pod/x", "")
	}
	select {
	case <-more:
	default:
		t.Fatal("the reader was not woken")
	}
	list, more := e.After(0)
	if len(list) != 3 || list[0].Reason != "b" {
		t.Fatalf("events %+v", list)
	}
	if rest, _ := e.After(list[1].ID); len(rest) != 1 || rest[0].Reason != "d" {
		t.Errorf("after the second: %+v", rest)
	}
	select {
	case <-more:
		t.Error("nothing new happened")
	default:
	}
}

func TestOutputHasALimitPerPod(t *testing.T) {
	const limit = 10 << 10
	p := NewPods(limit)
	p.Append("quiet", time.Now(), "stdout", "only line")
	line := strings.Repeat("x", 100)
	for range 10_000 {
		p.Append("noisy", time.Now(), "stdout", line)
	}
	lines, _ := p.After("noisy", 0)
	if n := len(lines); n == 0 || n*(100+lineCost) > limit || lines[n-1].N != 10_000 {
		t.Errorf("%d lines, last %d", len(lines), lines[len(lines)-1].N)
	}
	if got := len(p.pods["noisy"].lines); cap(p.pods["noisy"].lines) > 8*got {
		t.Errorf("%d lines hold an array of %d", got, cap(p.pods["noisy"].lines))
	}
	if lines, _ := p.After("quiet", 0); len(lines) != 1 {
		t.Error("a noisy pod must not drop the output of another one")
	}
	p.Append("noisy", time.Now(), "stdout", strings.Repeat("y", 100<<10))
	lines, more := p.After("noisy", 10_000)
	if len(lines) != 1 || len(lines[0].Text) > MaxLine+20 {
		t.Error("a long line must be cut")
	}
	p.Forget("noisy")
	select {
	case <-more:
	default:
		t.Error("a follower must notice that the pod is gone")
	}
}
