# mqtt-logger

Subscribe to MQTT topics and append JSON payloads to CSV files. Built for on-device use (`localhost:1883` by default) and for lab Macs against a remote broker (optional mTLS).

**Version:** see [`VERSION`](VERSION) (currently 0.7.0).

## Build

```bash
make build          # bin/mqtt-logger
make test
make dist           # multi-OS binaries under dist/ (incl. linux/arm GOARM=5)
```

Or without Make:

```bash
go build -ldflags "-X main.version=$(tr -d '\n' < VERSION)" -o bin/mqtt-logger ./cmd/mqtt-logger
go run ./cmd/mqtt-logger -config configs/example.toml
```

Requires Go 1.22+.

## Configure

See [`configs/example.toml`](configs/example.toml). Minimal:

```toml
broker = "localhost"
port = 1883
log_dir = "/var/log/mqtt-logger"
cache_sec = 300

[[topic]]
topic = "device/event/status"
file = "status.csv"
# rate_sec = 0
# fields = ["a", "b"]
# include_refid = false
# include_deviceid = false

[[topic]]
topic = "device/event/#"
basefile = "event"
# device/event/gnss/status -> event_gnss_status-YYYYMMDD-HH.csv
```

Run:

```bash
./bin/mqtt-logger -config configs/example.toml
./bin/mqtt-logger -config mqtt-logger.toml -broker 192.168.1.10 -cache 0
./bin/mqtt-logger -config mqtt-logger.toml -tls -cert-dir ~/.mp10xx/mqtt-certs
./bin/mqtt-logger -config configs/example.toml -v
```

If the broker is down, mqtt-logger logs the error and **keeps retrying** every 5 seconds until it connects (or you stop with Ctrl+C). After a TCP drop it reconnects and **resubscribes** all topics. Use `-v` / `--verbose` for more detail.

### Defaults

| Setting | Default |
|---------|---------|
| broker | `localhost` |
| port | `1883` |
| `cache_sec` | `300` (5 minutes); `0` = write-through |
| topic `rate_sec` | `0` (store everything) |
| cert dir | `~/.mqtt-logger/mqtt-certs` |
| `include_refid` | `false` |
| `include_deviceid` | `false` |
| `adjust_timestamp` | `true` (CLI: `-adjust-timestamp`) |

### Dated log files

Config `file` / `basefile` are logical names. On disk the app writes:

`{stem}-YYYYMMDD-HH.csv`

using the **local** date and hour (example: `status.csv` → `status-20261221-15.csv`). When the hour changes, it opens a new file and writes a fresh header.

### Wildcard `#` subscriptions

Use a trailing `#` filter with `basefile` instead of `file`. Each concrete topic under the `#` gets its own CSV: `{basefile}_{levels_under_hash}-YYYYMMDD-HH.csv`, with `/` turned into `_`.

| Filter | Message topic | `basefile` | Output file (example) |
|--------|---------------|------------|------------------------|
| `device/event/#` | `device/event/gnss/status` | `event` | `event_gnss_status-20261221-15.csv` |
| `device/event/#` | `device/event` | `event` | `event-20261221-15.csv` |
| `#` | `a/b/c` | `all` | `all_a_b_c-20261221-15.csv` |

### Columns

- Column 1 is the time field: if JSON has a timestamp key, that key’s spelling/case is used; otherwise the header is `TIMESTAMP` and the value is receive time. Remaining JSON keys are sorted A–Z.
- **`adjust_timestamp` (default on):** valid timestamps are written as `HH:MM:SS.ss` in local time (no date/zone). Unparseable values are written unchanged. Disable with `adjust_timestamp = false` or `-adjust-timestamp=false`.
- **First message:** application log prints each field name and value.
- **Missing / null:** empty CSV cell. Nested objects/arrays are stored as compact JSON.
- **Late keys (auto only):** values are appended at the end of that row; a warning is logged; keys are included the next time a header is written (new/empty file after hour rollover, SIGHUP, or logrotate).
- **`fields`:** fixed column names for that subscription (timestamp first if listed, then A–Z); other JSON keys ignored.
- **`refId` / `deviceId`:** omitted by default in auto mode. Set `include_refid = true` and/or `include_deviceid = true` to keep them. Explicit `fields` lists are unchanged (list those keys if you want them).

### Rate vs cache

- **`rate_sec`:** per topic — at most one *accepted* message per N seconds (`0` = all).
- **`cache_sec`:** global — how often buffered rows are flushed to disk (`0` = every accepted message). Flushed on clean exit and before SIGHUP reopen. The CSV file and header are created on the **first** accepted message (so logrotate can see the path) even when data rows are still cached.

## TLS (mTLS)

Same layout as the MP10xx toolkit:

- `ca.crt`, `client.crt`, `client.key` under `--cert-dir` (default `~/.mqtt-logger/mqtt-certs`)
- `--tls` fails if certs are missing/invalid
- `--tls-insecure` / `--tls-insecure=false`: skip or force broker cert verify. Default is insecure unless the broker is `gradecontrol.net` or `192.168.88.3`

Mac users can point at existing toolkit certs: `-cert-dir ~/.mp10xx/mqtt-certs`.

## Logrotate

Sample: [`deploy/logrotate.mqtt-logger`](deploy/logrotate.mqtt-logger).

Prefer **`create` + SIGHUP**:

1. Run with `-pid-file /run/mqtt-logger/mqtt-logger.pid`
2. On rotate, `kill -HUP` the PID
3. mqtt-logger flushes the cache, closes FDs, and reopens the same dated paths

Active files are already dated hourly by the app; logrotate runs **hourly** and retains about **3 days** (`rotate 72`, `maxage 3`). Avoid `copytruncate` unless you use `-cache 0`.

## systemd

Unit: [`deploy/mqtt-logger.service`](deploy/mqtt-logger.service).

- `LogsDirectory=mqtt-logger` creates `/var/log/mqtt-logger` on start (no manual `mkdir`)
- `RuntimeDirectory` / `ConfigurationDirectory` create `/run/mqtt-logger` and `/etc/mqtt-logger`
- By default runs as root (no extra user required)

Optional dedicated user: install [`deploy/sysusers.d/mqtt-logger.conf`](deploy/sysusers.d/mqtt-logger.conf), run `systemd-sysusers`, uncomment `User=` / `Group=` in the unit, and adjust logrotate’s `create` ownership.

Put the TOML at `/etc/mqtt-logger/mqtt-logger.toml` with `log_dir = "/var/log/mqtt-logger"`.

## Memory / CPU notes

Go keeps RSS modest for a long-running subscriber. The write cache reduces disk I/O at the cost of buffered RAM and up to `cache_sec` of data on a hard crash. High-rate topics should use `rate_sec` so dropped messages never enter the cache. A high-water flush (10 000 rows) bounds memory if cache is long and rates are zero.

## Phase 2

A `…/sys/snapshot` topic hook (flush before snap) is deferred; the log directory is already included in device snapshots.
