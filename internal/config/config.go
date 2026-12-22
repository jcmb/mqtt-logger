package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	DefaultBroker   = "localhost"
	DefaultPort     = 1883
	DefaultCacheSec = 300
	DefaultLogDir   = "/var/log/mqtt-logger"
)

// Config is the top-level mqtt-logger configuration.
type Config struct {
	Broker           string        `toml:"broker"`
	Port             int           `toml:"port"`
	LogDir           string        `toml:"log_dir"`
	CacheSec         int           `toml:"cache_sec"`
	AdjustTimestamp  bool          `toml:"adjust_timestamp"` // default true; HH:MM:SS.ss
	TLS              bool          `toml:"tls"`
	CertDir          string        `toml:"cert_dir"`
	TLSInsecure      *bool         `toml:"tls_insecure"`
	Topics           []TopicConfig `toml:"topic"`
}

// TopicConfig describes one MQTT subscription and its CSV destination.
// Exact topics use File. Filters ending in # use BaseFile; each matched
// topic becomes "{basefile}_{topic_with_slashes_as_underscores}.csv".
type TopicConfig struct {
	Topic    string   `toml:"topic"`
	File     string   `toml:"file"`
	BaseFile string   `toml:"basefile"`
	RateSec  int      `toml:"rate_sec"`
	Fields          []string `toml:"fields"`
	IncludeRefID    bool     `toml:"include_refid"`    // default false; auto mode drops refId
	IncludeDeviceID bool     `toml:"include_deviceid"` // default false; auto mode drops deviceId
}

// Defaults returns a Config with built-in defaults (no topics).
func Defaults() Config {
	return Config{
		Broker:          DefaultBroker,
		Port:            DefaultPort,
		LogDir:          DefaultLogDir,
		CacheSec:        DefaultCacheSec,
		AdjustTimestamp: true,
	}
}

// Load reads a TOML config file and applies defaults for unset fields.
func Load(path string) (Config, error) {
	cfg := Defaults()
	meta, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}
	_ = meta
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks required fields after defaults are applied.
func (c *Config) Validate() error {
	if c.Broker == "" {
		c.Broker = DefaultBroker
	}
	if c.Port <= 0 {
		c.Port = DefaultPort
	}
	if c.LogDir == "" {
		c.LogDir = DefaultLogDir
	}
	if c.CacheSec < 0 {
		return fmt.Errorf("cache_sec must be >= 0")
	}
	if len(c.Topics) == 0 {
		return fmt.Errorf("at least one [[topic]] is required")
	}
	seenFiles := make(map[string]string, len(c.Topics))
	for i := range c.Topics {
		t := &c.Topics[i]
		if strings.TrimSpace(t.Topic) == "" {
			return fmt.Errorf("topic[%d]: topic is required", i)
		}
		if err := ValidateWildcardFilter(t.Topic); err != nil {
			return fmt.Errorf("topic[%d]: %w", i, err)
		}
		if t.RateSec < 0 {
			return fmt.Errorf("topic[%d]: rate_sec must be >= 0", i)
		}

		if t.UsesWildcard() {
			if strings.TrimSpace(t.BaseFile) == "" {
				return fmt.Errorf("topic[%d]: basefile is required when topic contains #", i)
			}
			if strings.TrimSpace(t.File) != "" {
				return fmt.Errorf("topic[%d]: use basefile (not file) when topic contains #", i)
			}
			base := filepath.Base(t.BaseFile)
			if base != t.BaseFile || strings.Contains(t.BaseFile, "..") {
				return fmt.Errorf("topic[%d]: basefile must be a basename (got %q)", i, t.BaseFile)
			}
			continue
		}

		if strings.TrimSpace(t.BaseFile) != "" {
			return fmt.Errorf("topic[%d]: basefile is only valid with a # topic filter", i)
		}
		if strings.TrimSpace(t.File) == "" {
			return fmt.Errorf("topic[%d]: file is required", i)
		}
		base := filepath.Base(t.File)
		if base != t.File || strings.Contains(t.File, "..") {
			return fmt.Errorf("topic[%d]: file must be a basename (got %q)", i, t.File)
		}
		if prev, ok := seenFiles[t.File]; ok && prev != t.Topic {
			return fmt.Errorf("topic[%d]: file %q already used by topic %q", i, t.File, prev)
		}
		seenFiles[t.File] = t.Topic
	}
	return nil
}

// ExpandCertDir expands ~ in CertDir; empty means default handled by tlsconfig.
func ExpandCertDir(dir string) (string, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return "", nil
	}
	if strings.HasPrefix(dir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Join(home, dir[2:]), nil
	}
	return dir, nil
}
