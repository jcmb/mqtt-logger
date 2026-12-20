package csvlog

import (
	"bytes"
	"encoding/csv"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSortedHeadersAndNullMissing(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer
	lg := log.New(&buf, "", 0)
	l, err := New(dir, lg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/a", "a.csv", nil, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("a.csv", []byte(`{"z":1,"a":null,"m":"hi"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	got := readCSV(t, filepath.Join(dir, "a.csv"))
	if len(got) < 2 {
		t.Fatalf("rows: %v", got)
	}
	wantHeader := []string{"TIMESTAMP", "a", "m", "z"} // no JSON timestamp → TIMESTAMP
	if !equal(got[0], wantHeader) {
		t.Fatalf("header %v want %v", got[0], wantHeader)
	}
	if got[1][0] != now.Format(time.RFC3339) {
		t.Fatalf("expected receive time %s, got %q", now.Format(time.RFC3339), got[1][0])
	}
	if got[1][1] != "" || got[1][2] != "hi" || got[1][3] != "1" {
		t.Fatalf("data row %v", got[1])
	}
	if !strings.Contains(buf.String(), "fields for topic") {
		t.Fatalf("expected first-seen field log, got %q", buf.String())
	}
}

func TestTimestampFromJSONPreferred(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/ts", "ts.csv", nil, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("ts.csv", []byte(`{"z":1,"timestamp":"2024-01-02T03:04:05Z","a":2}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, "ts.csv"))
	want := []string{"timestamp", "a", "z"} // matches JSON key case
	if !equal(got[0], want) {
		t.Fatalf("header %v want %v", got[0], want)
	}
	if got[1][0] != "2024-01-02T03:04:05Z" || got[1][1] != "2" || got[1][2] != "1" {
		t.Fatalf("row %v", got[1])
	}
}

func TestFixedFieldsSortedTimestampFirst(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/b", "b.csv", []string{"only", "timestamp", "keep"}, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("b.csv", []byte(`{"keep":2,"only":1,"timestamp":"t0","extra":99}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, "b.csv"))
	if !equal(got[0], []string{"timestamp", "keep", "only"}) {
		t.Fatalf("header %v", got[0])
	}
	if len(got[1]) != 3 || got[1][0] != "t0" || got[1][1] != "2" || got[1][2] != "1" {
		t.Fatalf("row %v", got[1])
	}
	cols, pending, _ := l.HeaderSnapshot("b.csv")
	if len(pending) != 0 {
		t.Fatalf("fixed mode should not track pending, got %v", pending)
	}
	if !equal(cols, []string{"timestamp", "keep", "only"}) {
		t.Fatalf("cols %v", cols)
	}
}

func TestLateKeysAppendAndHeaderOnReopen(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer
	lg := log.New(&buf, "", 0)
	l, err := New(dir, lg)
	if err != nil {
		t.Fatal(err)
	}

	if err := l.Register("t/c", "c.csv", nil, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	r1, err := l.BuildRow("c.csv", []byte(`{"b":1,"a":2}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{r1}); err != nil {
		t.Fatal(err)
	}

	r2, err := l.BuildRow("c.csv", []byte(`{"a":3,"b":4,"c":5}`), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "new fields") || !strings.Contains(buf.String(), "c") {
		t.Fatalf("expected late-key warning, got %q", buf.String())
	}
	if len(r2.Cells) != 4 { // TIMESTAMP + a + b + c
		t.Fatalf("cells %v", r2.Cells)
	}
	if err := l.WriteRows([]Row{r2}); err != nil {
		t.Fatal(err)
	}

	got := readCSV(t, filepath.Join(dir, "c.csv"))
	if !equal(got[0], []string{"TIMESTAMP", "a", "b"}) {
		t.Fatalf("mid-file header must stay %v, got %v", []string{"TIMESTAMP", "a", "b"}, got[0])
	}
	if len(got[2]) < 4 || got[2][3] != "5" {
		t.Fatalf("late value should be trailing cell, got %v", got[2])
	}

	_ = l.Close()
	if err := os.Remove(filepath.Join(dir, "c.csv")); err != nil {
		t.Fatal(err)
	}
	if err := l.Reopen(); err != nil {
		t.Fatal(err)
	}
	r3, err := l.BuildRow("c.csv", []byte(`{"a":1,"b":2,"c":3}`), now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{r3}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got2 := readCSV(t, filepath.Join(dir, "c.csv"))
	want := []string{"TIMESTAMP", "a", "b", "c"}
	if !equal(got2[0], want) {
		t.Fatalf("header after reopen %v want %v", got2[0], want)
	}
}

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	rows, err := r.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestAutoDropsRefIDByDefault(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/r", "r.csv", nil, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("r.csv", []byte(`{"a":1,"refId":"abc-123"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, "r.csv"))
	if !equal(got[0], []string{"TIMESTAMP", "a"}) {
		t.Fatalf("header %v", got[0])
	}
}

func TestAutoKeepsRefIDWhenEnabled(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/r2", "r2.csv", nil, true); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("r2.csv", []byte(`{"a":1,"refId":"abc-123"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, "r2.csv"))
	if !equal(got[0], []string{"TIMESTAMP", "a", "refId"}) {
		t.Fatalf("header %v", got[0])
	}
	if got[1][2] != "abc-123" {
		t.Fatalf("row %v", got[1])
	}
}

func TestFileCreatedOnFirstBuildRow(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/early", "early.csv", nil, false); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "early.csv")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file should not exist before first data, err=%v", err)
	}
	now := time.Unix(1700000000, 0).UTC()
	if _, err := l.BuildRow("early.csv", []byte(`{"a":1}`), now); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("file should exist after first BuildRow: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("file should contain a header after first BuildRow")
	}
	got := readCSV(t, path)
	if !equal(got[0], []string{"TIMESTAMP", "a"}) {
		t.Fatalf("header %v", got[0])
	}
	if len(got) != 1 {
		t.Fatalf("only header expected before WriteRows, got %v", got)
	}
}

func TestOrderColumns(t *testing.T) {
	got := orderColumns([]string{"z", "timestamp", "a", "m"})
	want := []string{"timestamp", "a", "m", "z"}
	if !equal(got, want) {
		t.Fatalf("%v want %v", got, want)
	}
	got = orderColumns([]string{"z", "TimeStamp", "a"})
	want = []string{"TimeStamp", "a", "z"}
	if !equal(got, want) {
		t.Fatalf("%v want %v", got, want)
	}
	got = orderColumns([]string{"z", "a"})
	want = []string{"TIMESTAMP", "a", "z"}
	if !equal(got, want) {
		t.Fatalf("%v want %v", got, want)
	}
}
