package gpfs

import (
	"testing"
	"time"
)

func TestParseFSIOSamples(t *testing.T) {
	raw := `
_fs_ gpfs _br_ 1048576 _bw_ 2097152 _rdc_ 10 _wc_ 20 _t_ 1710000000 _tu_ 500000
_n_ ignored _fs_ scratch _br_ 4096 _bw_ 8192 _rdc_ 1 _wc_ 2 _t_ 1710000001 _tu_ 0
`
	got := parseFSIOSamples(raw, time.Unix(1, 0))
	if len(got) != 2 {
		t.Fatalf("len(got)=%d, want 2", len(got))
	}
	if got[0].filesystem != "gpfs" || got[0].readBytes != 1048576 || got[0].writeBytes != 2097152 || got[0].reads != 10 || got[0].writes != 20 {
		t.Fatalf("first sample = %+v", got[0])
	}
	if got[0].timestamp != 1710000000.5 {
		t.Fatalf("timestamp=%v, want 1710000000.5", got[0].timestamp)
	}
}

func TestSampleElapsedPrefersMMPMonTimestamp(t *testing.T) {
	prev := sample{timestamp: 100, wallTime: time.Unix(0, 0)}
	cur := sample{timestamp: 160, wallTime: time.Unix(10, 0)}
	if got := sampleElapsed(prev, cur); got != 60 {
		t.Fatalf("sampleElapsed()=%v, want 60", got)
	}
}

func TestSampleElapsedFallsBackToWallTime(t *testing.T) {
	prev := sample{wallTime: time.Unix(10, 0)}
	cur := sample{wallTime: time.Unix(40, 0)}
	if got := sampleElapsed(prev, cur); got != 30 {
		t.Fatalf("sampleElapsed()=%v, want 30", got)
	}
}

func TestCounterRate(t *testing.T) {
	if got := counterRate(100, 220, 60); got != 2 {
		t.Fatalf("counterRate()=%v, want 2", got)
	}
	if got := counterRate(220, 100, 60); got != 0 {
		t.Fatalf("counter reset rate=%v, want 0", got)
	}
}
