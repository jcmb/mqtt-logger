package cache

import (
	"sync"
	"testing"
	"time"

	"github.com/gkirk/mqtt-logger/internal/csvlog"
)

type memWriter struct {
	mu   sync.Mutex
	rows []csvlog.Row
}

func (m *memWriter) WriteRows(rows []csvlog.Row) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows = append(m.rows, rows...)
	return nil
}

func (m *memWriter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.rows)
}

func TestWriteThrough(t *testing.T) {
	w := &memWriter{}
	c := New(w, 0, 100)
	defer func() { _ = c.Stop() }()

	if err := c.Add(csvlog.Row{Basename: "a.csv", Cells: []string{"1"}}); err != nil {
		t.Fatal(err)
	}
	if w.count() != 1 {
		t.Fatalf("got %d rows, want 1", w.count())
	}
	if c.Buffered() != 0 {
		t.Fatalf("buffer should be empty")
	}
}

func TestFlushInterval(t *testing.T) {
	w := &memWriter{}
	c := New(w, 1, 100)
	defer func() { _ = c.Stop() }()

	if err := c.Add(csvlog.Row{Basename: "a.csv", Cells: []string{"1"}}); err != nil {
		t.Fatal(err)
	}
	if w.count() != 0 {
		t.Fatalf("should still be buffered")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w.count() >= 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for interval flush")
}

func TestStopFlushes(t *testing.T) {
	w := &memWriter{}
	c := New(w, 60, 100)
	if err := c.Add(csvlog.Row{Basename: "a.csv", Cells: []string{"1"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(); err != nil {
		t.Fatal(err)
	}
	if w.count() != 1 {
		t.Fatalf("got %d, want 1 after Stop", w.count())
	}
}
