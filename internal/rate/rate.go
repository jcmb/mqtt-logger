package rate

import "time"

// Limiter allows at most one acceptance per interval.
// Interval of 0 means every call is allowed.
type Limiter struct {
	interval time.Duration
	last     time.Time
	haveLast bool
}

// New returns a Limiter for the given interval in seconds.
// rateSec <= 0 means unrestricted.
func New(rateSec int) *Limiter {
	if rateSec <= 0 {
		return &Limiter{interval: 0}
	}
	return &Limiter{interval: time.Duration(rateSec) * time.Second}
}

// Allow reports whether a message at now should be accepted.
func (l *Limiter) Allow(now time.Time) bool {
	if l.interval == 0 {
		return true
	}
	if !l.haveLast || now.Sub(l.last) >= l.interval {
		l.last = now
		l.haveLast = true
		return true
	}
	return false
}
