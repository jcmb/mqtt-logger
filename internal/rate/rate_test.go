package rate

import (
	"testing"
	"time"
)

func TestAllowUnlimited(t *testing.T) {
	l := New(0)
	now := time.Unix(1000, 0)
	for i := 0; i < 5; i++ {
		if !l.Allow(now) {
			t.Fatalf("expected allow on call %d", i)
		}
	}
}

func TestAllowInterval(t *testing.T) {
	l := New(10)
	t0 := time.Unix(1000, 0)
	if !l.Allow(t0) {
		t.Fatal("first should allow")
	}
	if l.Allow(t0.Add(5 * time.Second)) {
		t.Fatal("within window should deny")
	}
	if !l.Allow(t0.Add(10 * time.Second)) {
		t.Fatal("at boundary should allow")
	}
}
