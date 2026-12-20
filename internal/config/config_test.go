package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDefaultsAndFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.toml")
	content := `
[[topic]]
topic = "x/y"
file = "out.csv"
fields = ["b", "a"]
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Broker != DefaultBroker || cfg.Port != DefaultPort {
		t.Fatalf("broker defaults: %s:%d", cfg.Broker, cfg.Port)
	}
	if cfg.CacheSec != DefaultCacheSec {
		t.Fatalf("cache_sec=%d want %d", cfg.CacheSec, DefaultCacheSec)
	}
	if len(cfg.Topics) != 1 || cfg.Topics[0].RateSec != 0 {
		t.Fatalf("topic %+v", cfg.Topics[0])
	}
	if len(cfg.Topics[0].Fields) != 2 || cfg.Topics[0].Fields[0] != "b" {
		t.Fatalf("fields %v", cfg.Topics[0].Fields)
	}
}

func TestRejectDuplicateFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.toml")
	content := `
[[topic]]
topic = "a"
file = "same.csv"
[[topic]]
topic = "b"
file = "same.csv"
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected error")
	}
}
