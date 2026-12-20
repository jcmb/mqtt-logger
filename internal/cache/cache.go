package cache

import (
	"sync"
	"time"

	"github.com/gkirk/mqtt-logger/internal/csvlog"
)

// Writer persists buffered CSV rows.
type Writer interface {
	WriteRows(rows []csvlog.Row) error
}

// Cache buffers rows and flushes on an interval, size limit, or explicit Flush.
type Cache struct {
	mu       sync.Mutex
	writer   Writer
	interval time.Duration
	maxRows  int
	bufs     map[string][]csvlog.Row // basename -> rows
	total    int
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// New creates a Cache. intervalSec <= 0 means write-through (Flush after every Add).
// maxRows forces an early flush when the buffered row count reaches it (0 = 10_000).
func New(writer Writer, intervalSec, maxRows int) *Cache {
	if maxRows <= 0 {
		maxRows = 10_000
	}
	c := &Cache{
		writer:   writer,
		interval: time.Duration(intervalSec) * time.Second,
		maxRows:  maxRows,
		bufs:     make(map[string][]csvlog.Row),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	if intervalSec > 0 {
		go c.loop()
	} else {
		close(c.doneCh)
	}
	return c
}

func (c *Cache) loop() {
	defer close(c.doneCh)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_ = c.Flush()
		case <-c.stopCh:
			_ = c.Flush()
			return
		}
	}
}

// Add queues a row. Write-through mode flushes immediately.
func (c *Cache) Add(row csvlog.Row) error {
	c.mu.Lock()
	c.bufs[row.Basename] = append(c.bufs[row.Basename], row)
	c.total++
	writeThrough := c.interval == 0
	over := c.total >= c.maxRows
	c.mu.Unlock()

	if writeThrough || over {
		return c.Flush()
	}
	return nil
}

// Flush writes all buffered rows to the Writer.
func (c *Cache) Flush() error {
	c.mu.Lock()
	if c.total == 0 {
		c.mu.Unlock()
		return nil
	}
	rows := make([]csvlog.Row, 0, c.total)
	for _, list := range c.bufs {
		rows = append(rows, list...)
	}
	c.bufs = make(map[string][]csvlog.Row)
	c.total = 0
	c.mu.Unlock()
	return c.writer.WriteRows(rows)
}

// Stop stops the background flusher (if any) and flushes remaining rows.
func (c *Cache) Stop() error {
	select {
	case <-c.stopCh:
		// already stopped
	default:
		close(c.stopCh)
	}
	<-c.doneCh
	return c.Flush()
}

// Buffered returns the number of buffered rows (for tests).
func (c *Cache) Buffered() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}
