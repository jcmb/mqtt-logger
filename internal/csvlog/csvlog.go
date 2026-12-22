package csvlog

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// TimestampColumn is the header used when JSON has no timestamp field.
// When JSON includes a timestamp key, that key's spelling/case is used instead.
const TimestampColumn = "TIMESTAMP"

// Logger writes JSON MQTT payloads as CSV rows under logDir.
type Logger struct {
	mu              sync.Mutex
	logDir          string
	files           map[string]*fileState // keyed by basename
	logf            *log.Logger
	adjustTimestamp bool // valid timestamps → HH:MM:SS.ss (local); invalid kept as-is
}

type fileState struct {
	basename        string // logical config name, e.g. gnss_status.csv
	topic           string
	fixed           []string // configured fields; nil = auto mode
	includeRefID    bool     // when false (default), auto mode skips refId
	includeDeviceID bool     // when false (default), auto mode skips deviceId
	columns         []string // current header columns (TIMESTAMP first)
	pending         []string // late keys to merge into next header (auto mode)
	headerOnDisk    bool
	loggedFirst     bool
	activePeriod    string // YYYYMMDD-HH of the open file (local)
	activeFile      string // dated basename on disk, e.g. gnss_status-20261221-15.csv
	f               *os.File
	w               *csv.Writer
}

// New creates a Logger that writes under logDir.
// When adjustTimestamp is true (default), valid timestamp values are written as
// HH:MM:SS.ss in local time; unparseable values are left unchanged.
func New(logDir string, appLog *log.Logger, adjustTimestamp bool) (*Logger, error) {
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return nil, fmt.Errorf("create log_dir: %w", err)
	}
	if appLog == nil {
		appLog = log.Default()
	}
	return &Logger{
		logDir:          logDir,
		files:           make(map[string]*fileState),
		logf:            appLog,
		adjustTimestamp: adjustTimestamp,
	}, nil
}

// Register prepares a destination file for a topic.
// fixedFields, when non-empty, overrides JSON key detection (TIMESTAMP first,
// then alphabetical). includeRefID / includeDeviceID control whether auto mode
// keeps those keys (both omitted by default).
func (l *Logger) Register(topic, basename string, fixedFields []string, includeRefID, includeDeviceID bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if st, ok := l.files[basename]; ok {
		if st.topic != topic {
			return fmt.Errorf("file %q already registered for topic %q", basename, st.topic)
		}
		return nil
	}
	var fixed []string
	if len(fixedFields) > 0 {
		fixed = orderColumns(fixedFields)
	}
	l.files[basename] = &fileState{
		basename:        basename,
		topic:           topic,
		fixed:           fixed,
		includeRefID:    includeRefID,
		includeDeviceID: includeDeviceID,
		columns:         append([]string(nil), fixed...),
	}
	return nil
}

// Row is a ready-to-write CSV data row.
type Row struct {
	Basename string
	Cells    []string
	When     time.Time // used for dated filenames and hour rollover
}

// BuildRow parses payload JSON and returns a CSV row for the given file.
// It may append trailing cells for late keys (auto mode) and logs warnings.
func (l *Logger) BuildRow(basename string, payload []byte, now time.Time) (Row, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.files[basename]
	if !ok {
		return Row{}, fmt.Errorf("unknown file %q", basename)
	}

	obj, err := parseObject(payload)
	if err != nil {
		return Row{}, err
	}

	var row Row
	var errBuild error
	if len(st.fixed) > 0 {
		row, errBuild = l.buildFixed(st, obj, now)
	} else {
		row, errBuild = l.buildAuto(st, obj, now)
	}
	if errBuild != nil {
		return Row{}, errBuild
	}
	row.When = now
	// Create the dated CSV (header) immediately so logrotate sees the file even
	// when the write cache delays the first data row.
	if err := l.ensureHeaderLocked(st, now); err != nil {
		return Row{}, err
	}
	return row, nil
}

func (l *Logger) buildFixed(st *fileState, obj map[string]json.RawMessage, now time.Time) (Row, error) {
	if !st.loggedFirst {
		l.logFirstValues(st, obj, st.fixed, now)
		st.loggedFirst = true
	}
	return Row{Basename: st.basename, Cells: l.rowCells(st.fixed, nil, obj, now), When: now}, nil
}

func (l *Logger) buildAuto(st *fileState, obj map[string]json.RawMessage, now time.Time) (Row, error) {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		if skipAutoKey(st, k) {
			continue
		}
		keys = append(keys, k)
	}
	// Preserve established timestamp column spelling once chosen.
	forceTS := ""
	if len(st.columns) > 0 && isTimestampKey(st.columns[0]) {
		forceTS = st.columns[0]
	}
	keys = orderColumnsTS(keys, forceTS)

	// If the CSV path is missing or empty, fold pending late keys into a
	// sorted header before building the row so cells match the new header.
	if l.fileIsEmptyLocked(st) && (len(st.pending) > 0 || len(st.columns) > 0) {
		if len(st.pending) > 0 {
			st.columns = l.headerColumns(st)
			st.pending = nil
		}
		st.headerOnDisk = false
	}

	if len(st.columns) == 0 {
		st.columns = keys
		if !st.loggedFirst {
			l.logFirstValues(st, obj, st.columns, now)
			st.loggedFirst = true
		}
	} else {
		known := make(map[string]struct{}, len(st.columns)+len(st.pending))
		for _, k := range st.columns {
			known[k] = struct{}{}
		}
		for _, k := range st.pending {
			known[k] = struct{}{}
		}
		var late []string
		for _, k := range keys {
			if isTimestampKey(k) {
				continue
			}
			if _, ok := known[k]; !ok {
				late = append(late, k)
			}
		}
		if len(late) > 0 {
			sort.Strings(late)
			st.pending = append(st.pending, late...)
			l.logf.Printf("warning: topic %q file %q new fields %v (appended to row; included in header on next reopen)",
				st.topic, st.basename, late)
		}
	}

	return Row{
		Basename: st.basename,
		Cells:    l.rowCells(st.columns, st.pending, obj, now),
		When:     now,
	}, nil
}

func (l *Logger) rowCells(columns, pending []string, obj map[string]json.RawMessage, now time.Time) []string {
	cells := make([]string, 0, len(columns)+len(pending))
	for _, key := range columns {
		cells = append(cells, l.cellForColumn(key, obj, now))
	}
	for _, key := range pending {
		cells = append(cells, l.cellForColumn(key, obj, now))
	}
	return cells
}

func (l *Logger) cellForColumn(key string, obj map[string]json.RawMessage, now time.Time) string {
	if isTimestampKey(key) {
		return l.timestampValue(obj, now)
	}
	return cellValue(obj, key)
}

func (l *Logger) fileIsEmptyLocked(st *fileState) bool {
	if st.f != nil {
		return !st.headerOnDisk
	}
	name := st.activeFile
	if name == "" {
		name = st.basename
	}
	path := filepath.Join(l.logDir, name)
	info, err := os.Stat(path)
	if err != nil {
		return os.IsNotExist(err)
	}
	return info.Size() == 0
}

func (l *Logger) logFirstValues(st *fileState, obj map[string]json.RawMessage, fields []string, now time.Time) {
	parts := make([]string, 0, len(fields))
	for _, key := range fields {
		parts = append(parts, fmt.Sprintf("%s=%s", key, l.cellForColumn(key, obj, now)))
	}
	l.logf.Printf("fields for topic %q file %q: %s", st.topic, DatedBasename(st.basename, now), strings.Join(parts, ", "))
}

// WriteRows appends rows to their CSV files, writing headers when needed.
func (l *Logger) WriteRows(rows []Row) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, row := range rows {
		if err := l.writeRowLocked(row); err != nil {
			return err
		}
	}
	return nil
}

func (l *Logger) writeRowLocked(row Row) error {
	st, ok := l.files[row.Basename]
	if !ok {
		return fmt.Errorf("unknown file %q", row.Basename)
	}
	when := row.When
	if when.IsZero() {
		when = time.Now()
	}
	if err := l.ensureHeaderLocked(st, when); err != nil {
		return err
	}
	if err := st.w.Write(row.Cells); err != nil {
		return fmt.Errorf("write row %s: %w", st.activeFile, err)
	}
	st.w.Flush()
	if err := st.w.Error(); err != nil {
		return err
	}
	return nil
}

// ensureHeaderLocked opens the dated CSV if needed and writes the header as
// soon as columns are known, so the file exists on disk for logrotate before
// cached data rows are flushed.
func (l *Logger) ensureHeaderLocked(st *fileState, now time.Time) error {
	if len(st.columns) == 0 && len(st.fixed) == 0 {
		return nil
	}
	if err := l.rollDateLocked(st, now); err != nil {
		return err
	}
	if err := l.ensureOpenLocked(st); err != nil {
		return err
	}
	if st.headerOnDisk {
		return nil
	}
	cols := l.headerColumns(st)
	st.columns = cols
	st.pending = nil
	if err := st.w.Write(cols); err != nil {
		return fmt.Errorf("write header %s: %w", st.activeFile, err)
	}
	st.w.Flush()
	if err := st.w.Error(); err != nil {
		return err
	}
	if err := st.f.Sync(); err != nil {
		return fmt.Errorf("sync header %s: %w", st.activeFile, err)
	}
	st.headerOnDisk = true
	return nil
}

// DatedBasename inserts -YYYYMMDD-HH (local) before the extension.
// Example: gnss_status.csv → gnss_status-20261221-15.csv
func DatedBasename(logical string, t time.Time) string {
	period := t.In(time.Local).Format("20060102-15")
	ext := filepath.Ext(logical)
	stem := strings.TrimSuffix(logical, ext)
	if ext == "" {
		ext = ".csv"
	}
	return stem + "-" + period + ext
}

func filePeriod(t time.Time) string {
	return t.In(time.Local).Format("20060102-15")
}

func (l *Logger) rollDateLocked(st *fileState, now time.Time) error {
	period := filePeriod(now)
	want := DatedBasename(st.basename, now)
	if st.activePeriod == period && st.activeFile == want {
		return nil
	}
	if st.f != nil {
		if err := l.closeFileLocked(st); err != nil {
			return err
		}
	}
	if st.activePeriod != "" && st.activePeriod != period {
		// New hour: write a fresh header (include any pending late keys).
		st.columns = l.headerColumns(st)
		st.pending = nil
		st.headerOnDisk = false
		l.logf.Printf("log file hour rollover topic %q: %s -> %s", st.topic, st.activeFile, want)
	}
	st.activePeriod = period
	st.activeFile = want
	return nil
}

// headerColumns returns column names for a fresh header: timestamp column
// first (JSON key case when known, else TIMESTAMP), then other keys A–Z.
func (l *Logger) headerColumns(st *fileState) []string {
	if len(st.fixed) > 0 {
		return append([]string(nil), st.fixed...)
	}
	forceTS := ""
	if len(st.columns) > 0 && isTimestampKey(st.columns[0]) {
		forceTS = st.columns[0]
	}
	set := make(map[string]struct{}, len(st.columns)+len(st.pending))
	for _, k := range st.columns {
		set[k] = struct{}{}
	}
	for _, k := range st.pending {
		set[k] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return orderColumnsTS(out, forceTS)
}

func (l *Logger) ensureOpenLocked(st *fileState) error {
	if st.f != nil {
		return nil
	}
	if st.activeFile == "" {
		n := time.Now()
		st.activeFile = DatedBasename(st.basename, n)
		st.activePeriod = filePeriod(n)
	}
	path := filepath.Join(l.logDir, st.activeFile)
	info, err := os.Stat(path)
	exists := err == nil && info.Size() > 0
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	st.f = f
	st.w = csv.NewWriter(f)
	st.headerOnDisk = exists
	if !exists {
		st.columns = l.headerColumns(st)
		st.pending = nil
		st.headerOnDisk = false
	}
	return nil
}

// Reopen closes open files so the next write re-opens paths (logrotate).
func (l *Logger) Reopen() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var firstErr error
	for _, st := range l.files {
		if err := l.closeFileLocked(st); err != nil && firstErr == nil {
			firstErr = err
		}
		st.headerOnDisk = false
		// Keep activePeriod/activeFile so we reopen the same dated path after HUP.
	}
	return firstErr
}

// Close flushes and closes all open files.
func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var firstErr error
	for _, st := range l.files {
		if err := l.closeFileLocked(st); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (l *Logger) closeFileLocked(st *fileState) error {
	if st.f == nil {
		return nil
	}
	st.w.Flush()
	errFlush := st.w.Error()
	errSync := st.f.Sync()
	errClose := st.f.Close()
	st.f = nil
	st.w = nil
	if errFlush != nil {
		return errFlush
	}
	if errSync != nil {
		return errSync
	}
	return errClose
}

// HeaderSnapshot returns current columns (for tests).
func (l *Logger) HeaderSnapshot(basename string) (columns, pending []string, headerOnDisk bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.files[basename]
	if st == nil {
		return nil, nil, false
	}
	return append([]string(nil), st.columns...), append([]string(nil), st.pending...), st.headerOnDisk
}

// orderColumns puts the timestamp field first (preserving JSON/config case when
// present; otherwise TIMESTAMP), then sorts the remaining keys A–Z.
func orderColumns(keys []string) []string {
	return orderColumnsTS(keys, "")
}

func orderColumnsTS(keys []string, forceTS string) []string {
	tsName := forceTS
	seen := make(map[string]struct{}, len(keys))
	uniq := make([]string, 0, len(keys))
	for _, k := range keys {
		if isTimestampKey(k) {
			if tsName == "" {
				tsName = k // keep the JSON/config spelling
			}
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		uniq = append(uniq, k)
	}
	sort.Strings(uniq)
	if tsName == "" {
		tsName = TimestampColumn
	}
	out := make([]string, 0, 1+len(uniq))
	out = append(out, tsName)
	out = append(out, uniq...)
	return out
}

func isTimestampKey(key string) bool {
	return strings.EqualFold(key, "timestamp")
}

func (l *Logger) timestampValue(obj map[string]json.RawMessage, now time.Time) string {
	raw := ""
	for k := range obj {
		if !isTimestampKey(k) {
			continue
		}
		if v := cellValue(obj, k); v != "" {
			raw = v
			break
		}
	}
	if raw == "" {
		raw = now.UTC().Format(time.RFC3339)
	}
	if !l.adjustTimestamp {
		return raw
	}
	return adjustTimestampString(raw)
}

// adjustTimestampString converts a parseable timestamp to HH:MM:SS.ss in local
// time. Invalid / unparseable values are returned unchanged.
func adjustTimestampString(s string) string {
	t, ok := parseTimestamp(s)
	if !ok {
		return s
	}
	return formatTimeOfDay(t)
}

func parseTimestamp(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func formatTimeOfDay(t time.Time) string {
	t = t.In(time.Local)
	centi := t.Nanosecond() / 10_000_000
	return fmt.Sprintf("%02d:%02d:%02d.%02d", t.Hour(), t.Minute(), t.Second(), centi)
}

func parseObject(payload []byte) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		return nil, fmt.Errorf("payload is not a JSON object: %w", err)
	}
	if obj == nil {
		return nil, fmt.Errorf("payload is not a JSON object")
	}
	return obj, nil
}

func isRefIDKey(key string) bool {
	return strings.EqualFold(key, "refid")
}

func isDeviceIDKey(key string) bool {
	return strings.EqualFold(key, "deviceid")
}

func skipAutoKey(st *fileState, key string) bool {
	if isRefIDKey(key) && !st.includeRefID {
		return true
	}
	if isDeviceIDKey(key) && !st.includeDeviceID {
		return true
	}
	return false
}

func cellValue(obj map[string]json.RawMessage, key string) string {
	raw, ok := obj[key]
	if !ok || string(raw) == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var n json.Number
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&n); err == nil {
		return n.String()
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return fmt.Sprintf("%t", b)
	}
	return strings.TrimSpace(string(raw))
}
