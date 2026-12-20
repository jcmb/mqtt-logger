package config

import (
	"fmt"
	"strings"
)

// UsesWildcard reports whether the subscription filter contains MQTT #.
func (t TopicConfig) UsesWildcard() bool {
	return strings.Contains(t.Topic, "#")
}

// TopicMatches reports whether an MQTT topic filter matches a concrete topic.
// Supports exact filters and a trailing multi-level # wildcard.
func TopicMatches(filter, topic string) bool {
	if filter == topic {
		return true
	}
	if filter == "#" {
		return topic != ""
	}
	if strings.HasSuffix(filter, "/#") {
		prefix := strings.TrimSuffix(filter, "/#")
		return topic == prefix || strings.HasPrefix(topic, prefix+"/")
	}
	if strings.HasSuffix(filter, "#") && !strings.Contains(filter[:len(filter)-1], "#") {
		// reject malformed filters like "foo#"; only "/#" or "#" are valid
		return false
	}
	return false
}

// WildcardCSVFile builds the CSV basename for a # subscription.
// basefile is the configured stem (optional .csv); the concrete topic has
// every "/" replaced with "_", then joined as "{base}_{topic}.csv".
// When the matched topic is exactly the prefix before "/#" (empty under #),
// the file is "{base}.csv".
func WildcardCSVFile(basefile, filter, topic string) string {
	stem := strings.TrimSuffix(strings.TrimSpace(basefile), ".csv")
	part := topicUnderHash(filter, topic)
	part = strings.ReplaceAll(part, "/", "_")
	if part == "" {
		return stem + ".csv"
	}
	return stem + "_" + part + ".csv"
}

func topicUnderHash(filter, topic string) string {
	if filter == "#" {
		return topic
	}
	if strings.HasSuffix(filter, "/#") {
		prefix := strings.TrimSuffix(filter, "/#")
		if topic == prefix {
			return ""
		}
		if strings.HasPrefix(topic, prefix+"/") {
			return topic[len(prefix)+1:]
		}
	}
	return topic
}

// ValidateWildcardFilter ensures # is only used as a trailing multi-level wildcard.
func ValidateWildcardFilter(filter string) error {
	if !strings.Contains(filter, "#") {
		return nil
	}
	if filter == "#" {
		return nil
	}
	if strings.HasSuffix(filter, "/#") && strings.Count(filter, "#") == 1 {
		return nil
	}
	return fmt.Errorf("topic %q: # must be a trailing multi-level wildcard (e.g. \"foo/bar/#\" or \"#\")", filter)
}
