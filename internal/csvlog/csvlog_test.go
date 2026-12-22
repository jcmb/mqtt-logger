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
	l, err := New(dir, lg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/a", "a.csv", nil, false, false); err != nil {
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

	got := readCSV(t, filepath.Join(dir, DatedBasename("a.csv", now)))
	if len(got) < 2 {
		t.Fatalf("rows: %v", got)
	}
	wantHeader := []string{"TIMESTAMP", "a", "m", "z"} // no JSON timestamp → TIMESTAMP
	if !equal(got[0], wantHeader) {
		t.Fatalf("header %v want %v", got[0], wantHeader)
	}
	wantTS := formatTimeOfDay(now)
	if got[1][0] != wantTS {
		t.Fatalf("expected receive time %s, got %q", wantTS, got[1][0])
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
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/ts", "ts.csv", nil, false, false); err != nil {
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

	got := readCSV(t, filepath.Join(dir, DatedBasename("ts.csv", now)))
	want := []string{"timestamp", "a", "z"} // matches JSON key case
	if !equal(got[0], want) {
		t.Fatalf("header %v want %v", got[0], want)
	}
	wantTS := formatTimeOfDay(mustParseTS(t, "2024-01-02T03:04:05Z"))
	if got[1][0] != wantTS || got[1][1] != "2" || got[1][2] != "1" {
		t.Fatalf("row %v want ts %s", got[1], wantTS)
	}
}

func TestFixedFieldsSortedTimestampFirst(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/b", "b.csv", []string{"only", "timestamp", "keep"}, false, false); err != nil {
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

	got := readCSV(t, filepath.Join(dir, DatedBasename("b.csv", now)))
	if !equal(got[0], []string{"timestamp", "keep", "only"}) {
		t.Fatalf("header %v", got[0])
	}
	// "t0" is not a valid timestamp → left as-is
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
	l, err := New(dir, lg, true)
	if err != nil {
		t.Fatal(err)
	}

	if err := l.Register("t/c", "c.csv", nil, false, false); err != nil {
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

	got := readCSV(t, filepath.Join(dir, DatedBasename("c.csv", now)))
	if !equal(got[0], []string{"TIMESTAMP", "a", "b"}) {
		t.Fatalf("mid-file header must stay %v, got %v", []string{"TIMESTAMP", "a", "b"}, got[0])
	}
	if len(got[2]) < 4 || got[2][3] != "5" {
		t.Fatalf("late value should be trailing cell, got %v", got[2])
	}

	_ = l.Close()
	if err := os.Remove(filepath.Join(dir, DatedBasename("c.csv", now))); err != nil {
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

	got2 := readCSV(t, filepath.Join(dir, DatedBasename("c.csv", now)))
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
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/r", "r.csv", nil, false, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("r.csv", []byte(`{"a":1,"refId":"abc-123","deviceId":"dev-1"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, DatedBasename("r.csv", now)))
	if !equal(got[0], []string{"TIMESTAMP", "a"}) {
		t.Fatalf("header %v", got[0])
	}
}

func TestAutoKeepsDeviceIDWhenEnabled(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/d", "d.csv", nil, false, true); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("d.csv", []byte(`{"a":1,"deviceId":"dev-1","refId":"x"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	got := readCSV(t, filepath.Join(dir, DatedBasename("d.csv", now)))
	if !equal(got[0], []string{"TIMESTAMP", "a", "deviceId"}) {
		t.Fatalf("header %v", got[0])
	}
	if got[1][2] != "dev-1" {
		t.Fatalf("row %v", got[1])
	}
}

func TestAutoKeepsRefIDWhenEnabled(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/r2", "r2.csv", nil, true, false); err != nil {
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

	got := readCSV(t, filepath.Join(dir, DatedBasename("r2.csv", now)))
	if !equal(got[0], []string{"TIMESTAMP", "a", "refId"}) {
		t.Fatalf("header %v", got[0])
	}
	if got[1][2] != "abc-123" {
		t.Fatalf("row %v", got[1])
	}
}

func TestFileCreatedOnFirstBuildRow(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/early", "early.csv", nil, false, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	path := filepath.Join(dir, DatedBasename("early.csv", now))
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file should not exist before first data, err=%v", err)
	}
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

func mustParseTS(t *testing.T, s string) time.Time {
	t.Helper()
	ts, ok := parseTimestamp(s)
	if !ok {
		t.Fatalf("parse %q", s)
	}
	return ts
}

func TestAdjustTimestamp(t *testing.T) {
	got := adjustTimestampString("2024-01-02T03:04:05.670000000Z")
	want := formatTimeOfDay(mustParseTS(t, "2024-01-02T03:04:05.670000000Z"))
	if got != want {
		t.Fatalf("%q want %q", got, want)
	}
	if adjustTimestampString("not-a-time") != "not-a-time" {
		t.Fatal("invalid should pass through")
	}
	if adjustTimestampString("t0") != "t0" {
		t.Fatal("invalid should pass through")
	}
}

func TestAdjustTimestampDisabled(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), false)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Register("t/raw", "raw.csv", nil, false, false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	row, err := l.BuildRow("raw.csv", []byte(`{"timestamp":"2024-01-02T03:04:05Z","a":1}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{row}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	got := readCSV(t, filepath.Join(dir, DatedBasename("raw.csv", now)))
	if got[1][0] != "2024-01-02T03:04:05Z" {
		t.Fatalf("expected raw RFC3339, got %q", got[1][0])
	}
}

func TestDatedBasename(t *testing.T) {
	now := time.Date(2026, 12, 21, 15, 0, 0, 0, time.Local)
	got := DatedBasename("gnss_status.csv", now)
	want := "gnss_status-20261221-15.csv"
	if got != want {
		t.Fatalf("%q want %q", got, want)
	}
}

func TestHourRolloverNewFile(t *testing.T) {
	dir := t.TempDir()
	l, err := New(dir, log.New(os.Stderr, "", 0), true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if err := l.Register("t/hour", "hour.csv", nil, false, false); err != nil {
		t.Fatal(err)
	}
	h1 := time.Date(2026, 12, 21, 10, 0, 0, 0, time.Local)
	h2 := time.Date(2026, 12, 21, 11, 0, 0, 0, time.Local)
	r1, err := l.BuildRow("hour.csv", []byte(`{"a":1}`), h1)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{r1}); err != nil {
		t.Fatal(err)
	}
	r2, err := l.BuildRow("hour.csv", []byte(`{"a":2}`), h2)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.WriteRows([]Row{r2}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()

	p1 := filepath.Join(dir, DatedBasename("hour.csv", h1))
	p2 := filepath.Join(dir, DatedBasename("hour.csv", h2))
	if _, err := os.Stat(p1); err != nil {
		t.Fatalf("hour1 file: %v", err)
	}
	if _, err := os.Stat(p2); err != nil {
		t.Fatalf("hour2 file: %v", err)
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
