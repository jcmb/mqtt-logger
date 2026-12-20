package tlsconfig

import "testing"

func TestInsecureDefault(t *testing.T) {
	if !InsecureDefault("localhost") {
		t.Fatal("localhost should default insecure")
	}
	if InsecureDefault("gradecontrol.net") {
		t.Fatal("trusted broker should verify")
	}
	f := true
	if !ResolveInsecure("gradecontrol.net", &f) {
		t.Fatal("explicit true should win")
	}
	f = false
	if ResolveInsecure("localhost", &f) {
		t.Fatal("explicit false should win")
	}
}
