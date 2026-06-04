package users

import (
	"testing"
	"time"
)

func TestParseWhoSessions(t *testing.T) {
	loc := time.FixedZone("test", 8*3600)
	raw := `alice pts/0 2026-06-04 10:20 (192.168.1.10)
bob tty1 2026-06-04 09:00
`
	sessions := parseWhoSessions(raw, loc)
	if len(sessions) != 2 {
		t.Fatalf("len=%d, want 2", len(sessions))
	}
	if sessions[0].user != "alice" || sessions[0].tty != "pts/0" || sessions[0].source != "192.168.1.10" {
		t.Fatalf("bad first session: %#v", sessions[0])
	}
	want := time.Date(2026, 6, 4, 10, 20, 0, 0, loc).Unix()
	if int64(sessions[0].loginTime) != want {
		t.Fatalf("loginTime=%v, want %v", sessions[0].loginTime, want)
	}
	if sessions[1].source != "local" {
		t.Fatalf("local source=%q, want local", sessions[1].source)
	}
}

func TestCleanWhoSource(t *testing.T) {
	cases := map[string]string{
		"(10.0.0.1)": "10.0.0.1",
		":0":         ":0",
		"":           "local",
	}
	for input, want := range cases {
		if got := cleanWhoSource(input); got != want {
			t.Fatalf("cleanWhoSource(%q)=%q, want %q", input, got, want)
		}
	}
}
