package main

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/gkirk/mqtt-logger/internal/cache"
	"github.com/gkirk/mqtt-logger/internal/config"
	"github.com/gkirk/mqtt-logger/internal/csvlog"
	mqttclient "github.com/gkirk/mqtt-logger/internal/mqtt"
	"github.com/gkirk/mqtt-logger/internal/rate"
	"github.com/gkirk/mqtt-logger/internal/tlsconfig"
)

// Set via: go build -ldflags "-X main.version=$(cat VERSION)"
var version = "0.7.0"

func main() {
	os.Exit(run())
}

func run() int {
	var (
		configPath  string
		broker      string
		port        int
		logDir      string
		cacheSec    int
		useTLS      bool
		certDir     string
		tlsInsecure = tlsInsecureFlag{}
		pidFile     string
		verbose         bool
		adjustTimestamp bool
		showVersion     bool
	)

	flag.StringVar(&configPath, "config", "mqtt-logger.toml", "path to TOML config")
	flag.StringVar(&broker, "broker", "", "MQTT broker host (overrides config)")
	flag.IntVar(&port, "port", 0, "MQTT broker port (overrides config)")
	flag.StringVar(&logDir, "log-dir", "", "CSV log directory (overrides config)")
	flag.IntVar(&cacheSec, "cache", -1, "write cache interval seconds; 0=write-through (overrides config)")
	flag.BoolVar(&useTLS, "tls", false, "enable mTLS using certs in cert-dir")
	flag.StringVar(&certDir, "cert-dir", "", "mTLS cert directory (default ~/.mqtt-logger/mqtt-certs)")
	flag.Var(&tlsInsecure, "tls-insecure", "skip broker cert verification (default: insecure unless trusted broker)")
	flag.StringVar(&pidFile, "pid-file", "", "write PID to this path (for logrotate)")
	flag.BoolVar(&verbose, "verbose", false, "verbose logging (connect attempts, per-topic subscribe)")
	flag.BoolVar(&verbose, "v", false, "verbose logging (shorthand)")
	flag.BoolVar(&adjustTimestamp, "adjust-timestamp", true, "write timestamps as HH:MM:SS.ss (local); invalid values kept as-is")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version)
		return 0
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		log.Printf("error: %v", err)
		return 1
	}
	if broker != "" {
		cfg.Broker = broker
	}
	if port > 0 {
		cfg.Port = port
	}
	if logDir != "" {
		cfg.LogDir = logDir
	}
	if cacheSec >= 0 {
		cfg.CacheSec = cacheSec
	}
	adjustFlagSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "adjust-timestamp" {
			adjustFlagSet = true
		}
	})
	if adjustFlagSet {
		cfg.AdjustTimestamp = adjustTimestamp
	}
	if useTLS {
		cfg.TLS = true
	}
	if certDir != "" {
		cfg.CertDir = certDir
	}
	if tlsInsecure.set {
		v := tlsInsecure.value
		cfg.TLSInsecure = &v
	}
	expanded, err := config.ExpandCertDir(cfg.CertDir)
	if err != nil {
		log.Printf("error: cert-dir: %v", err)
		return 1
	}
	cfg.CertDir = expanded

	appLog := log.New(os.Stderr, "", log.LstdFlags)
	appLog.Printf("mqtt-logger %s starting", version)
	if verbose {
		appLog.Printf("verbose logging enabled")
		appLog.Printf("broker=%s port=%d log_dir=%s cache_sec=%d tls=%v topics=%d",
			cfg.Broker, cfg.Port, cfg.LogDir, cfg.CacheSec, cfg.TLS, len(cfg.Topics))
	}

	csvLogger, err := csvlog.New(cfg.LogDir, appLog, cfg.AdjustTimestamp)
	if err != nil {
		appLog.Printf("error: %v", err)
		return 1
	}
	defer func() { _ = csvLogger.Close() }()

	var limMu sync.Mutex
	limiters := make(map[string]*rate.Limiter)
	topics := make([]string, 0, len(cfg.Topics))
	for _, t := range cfg.Topics {
		if !t.UsesWildcard() {
			if err := csvLogger.Register(t.Topic, t.File, t.Fields, t.IncludeRefID, t.IncludeDeviceID); err != nil {
				appLog.Printf("error: %v", err)
				return 1
			}
			limiters[t.Topic] = rate.New(t.RateSec)
		}
		topics = append(topics, t.Topic)
		if verbose {
			if t.UsesWildcard() {
				appLog.Printf("topic %q -> basefile %q (rate_sec=%d fields=%v include_refid=%v include_deviceid=%v)",
					t.Topic, t.BaseFile, t.RateSec, t.Fields, t.IncludeRefID, t.IncludeDeviceID)
			} else {
				appLog.Printf("topic %q -> %s (rate_sec=%d fields=%v include_refid=%v include_deviceid=%v)",
					t.Topic, t.File, t.RateSec, t.Fields, t.IncludeRefID, t.IncludeDeviceID)
			}
		}
	}

	buf := cache.New(csvLogger, cfg.CacheSec, 0)

	if pidFile != "" {
		if err := writePID(pidFile); err != nil {
			appLog.Printf("error: pid-file: %v", err)
			return 1
		}
		defer func() { _ = os.Remove(pidFile) }()
	}

	mqttOpts := mqttclient.Options{
		Broker:   cfg.Broker,
		Port:     cfg.Port,
		ClientID: "mqtt-logger-" + randomID(),
		Logger:   appLog,
		Verbose:  verbose,
		OnMessage: func(topic string, payload []byte) {
			sub := matchSubscription(cfg.Topics, topic)
			if sub == nil {
				if verbose {
					appLog.Printf("ignore unmatched topic %q", topic)
				}
				return
			}
			file := sub.File
			if sub.UsesWildcard() {
				file = config.WildcardCSVFile(sub.BaseFile, sub.Topic, topic)
				if err := csvLogger.Register(topic, file, sub.Fields, sub.IncludeRefID, sub.IncludeDeviceID); err != nil {
					appLog.Printf("error: topic %q file %q: %v", topic, file, err)
					return
				}
			}
			limMu.Lock()
			lim := limiters[topic]
			if lim == nil {
				lim = rate.New(sub.RateSec)
				limiters[topic] = lim
			}
			limMu.Unlock()
			now := time.Now()
			if !lim.Allow(now) {
				if verbose {
					appLog.Printf("rate-limit drop topic %q", topic)
				}
				return
			}
			row, err := csvLogger.BuildRow(file, payload, now)
			if err != nil {
				appLog.Printf("error: topic %q: %v", topic, err)
				return
			}
			if err := buf.Add(row); err != nil {
				appLog.Printf("error: write: %v", err)
			} else if verbose {
				appLog.Printf("queued topic %q -> %s (%d cells)", topic, file, len(row.Cells))
			}
		},
	}

	if cfg.TLS {
		status := tlsconfig.Check(cfg.CertDir)
		if !status.Available {
			appLog.Printf("error: --tls requires mTLS certs: %s", status.Message)
			return 1
		}
		appLog.Printf("%s", status.Message)
		insecure := tlsconfig.ResolveInsecure(cfg.Broker, cfg.TLSInsecure)
		if insecure {
			appLog.Printf("TLS: broker certificate verification disabled")
		}
		tc, err := tlsconfig.LoadTLSConfig(status.CertDir, insecure)
		if err != nil {
			appLog.Printf("error: tls: %v", err)
			return 1
		}
		mqttOpts.TLS = tc
	}

	sigCh := make(chan os.Signal, 1)
	notify := append([]os.Signal{syscall.SIGINT, syscall.SIGTERM}, extraSignals()...)
	signal.Notify(sigCh, notify...)

	stopConnect := make(chan struct{})
	client := mqttclient.New(mqttOpts)

	type connectResult struct{ err error }
	connCh := make(chan connectResult, 1)
	go func() {
		connCh <- connectResult{client.ConnectAndSubscribe(stopConnect, topics)}
	}()

	// Wait for first connection, but still honor shutdown signals.
	for {
		select {
		case res := <-connCh:
			if res.err != nil {
				appLog.Printf("error: %v", res.err)
				_ = buf.Stop()
				_ = csvLogger.Close()
				return 1
			}
			goto running
		case sig := <-sigCh:
			if isSIGHUP(sig) {
				appLog.Printf("SIGHUP: flushing and reopening log files")
				if err := buf.Flush(); err != nil {
					appLog.Printf("error: flush: %v", err)
				}
				if err := csvLogger.Reopen(); err != nil {
					appLog.Printf("error: reopen: %v", err)
				}
				continue
			}
			appLog.Printf("signal %v: stopping connect and exiting", sig)
			close(stopConnect)
			<-connCh
			client.Disconnect()
			_ = buf.Stop()
			_ = csvLogger.Close()
			return 0
		}
	}

running:
	defer client.Disconnect()
	appLog.Printf("logging to %s (cache_sec=%d)", cfg.LogDir, cfg.CacheSec)

	for sig := range sigCh {
		if isSIGHUP(sig) {
			appLog.Printf("SIGHUP: flushing and reopening log files")
			if err := buf.Flush(); err != nil {
				appLog.Printf("error: flush: %v", err)
			}
			if err := csvLogger.Reopen(); err != nil {
				appLog.Printf("error: reopen: %v", err)
			}
			continue
		}
		appLog.Printf("signal %v: flushing and exiting", sig)
		_ = buf.Stop()
		_ = csvLogger.Close()
		return 0
	}
	return 0
}

type tlsInsecureFlag struct {
	set   bool
	value bool
}

func (f *tlsInsecureFlag) String() string {
	if !f.set {
		return "default"
	}
	return fmt.Sprintf("%v", f.value)
}

func (f *tlsInsecureFlag) Set(s string) error {
	switch s {
	case "true", "1", "yes", "":
		f.set = true
		f.value = true
		return nil
	case "false", "0", "no":
		f.set = true
		f.value = false
		return nil
	default:
		return fmt.Errorf("invalid boolean %q", s)
	}
}

func (f *tlsInsecureFlag) IsBoolFlag() bool { return true }

func writePID(path string) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644)
}

func randomID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano()&0xffffffff)
	}
	return hex.EncodeToString(b[:])
}

// matchSubscription picks the best config entry for a concrete MQTT topic.
// Exact filters win; among # filters the longest filter string wins.
func matchSubscription(subs []config.TopicConfig, topic string) *config.TopicConfig {
	var best *config.TopicConfig
	bestLen := -1
	for i := range subs {
		s := &subs[i]
		if !config.TopicMatches(s.Topic, topic) {
			continue
		}
		if !s.UsesWildcard() {
			return s
		}
		if len(s.Topic) > bestLen {
			best = s
			bestLen = len(s.Topic)
		}
	}
	return best
}
