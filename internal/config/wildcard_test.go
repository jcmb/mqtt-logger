package config

import (
	"os"
	"testing"
)

func TestTopicMatchesHash(t *testing.T) {
	cases := []struct {
		filter, topic string
		want          bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"#", "x", true},
		{"#", "x/y", true},
		{"foo/#", "foo", true},
		{"foo/#", "foo/bar", true},
		{"foo/#", "foo/bar/baz", true},
		{"foo/#", "food", false},
		{"foo/#", "foo2/bar", false},
		{"a/b/#", "a/b/c/d", true},
		{"a/b/#", "a/c/d", false},
	}
	for _, tc := range cases {
		if got := TopicMatches(tc.filter, tc.topic); got != tc.want {
			t.Fatalf("TopicMatches(%q,%q)=%v want %v", tc.filter, tc.topic, got, tc.want)
		}
	}
}

func TestWildcardCSVFile(t *testing.T) {
	cases := []struct {
		base, filter, topic, want string
	}{
		{"event", "mp1010/event/#", "mp1010/event/gnss/status", "event_gnss_status.csv"},
		{"event.csv", "mp1010/event/#", "mp1010/event/gnss/status", "event_gnss_status.csv"},
		{"event", "mp1010/event/#", "mp1010/event", "event.csv"},
		{"all", "#", "a/b/c", "all_a_b_c.csv"},
	}
	for _, tc := range cases {
		got := WildcardCSVFile(tc.base, tc.filter, tc.topic)
		if got != tc.want {
			t.Fatalf("WildcardCSVFile(%q,%q,%q)=%q want %q", tc.base, tc.filter, tc.topic, got, tc.want)
		}
	}
}

func TestValidateWildcardFilter(t *testing.T) {
	if err := ValidateWildcardFilter("foo/#"); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWildcardFilter("#"); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWildcardFilter("foo/#/bar"); err == nil {
		t.Fatal("expected error")
	}
	if err := ValidateWildcardFilter("foo#"); err == nil {
		t.Fatal("expected error")
	}
}

func TestLoadWildcardRequiresBasefile(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/cfg.toml"
	bad := `
[[topic]]
topic = "a/#"
file = "x.csv"
`
	if err := writeFile(path, bad); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected error for file with #")
	}
	good := `
[[topic]]
topic = "a/#"
basefile = "out"
`
	if err := writeFile(path, good); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Topics[0].BaseFile != "out" {
		t.Fatalf("%+v", cfg.Topics[0])
	}
}

func writeFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o644)
}
