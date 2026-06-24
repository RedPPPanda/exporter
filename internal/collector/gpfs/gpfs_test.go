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
	if got := sampleElapsed(100, 160, time.Unix(0, 0), time.Unix(10, 0)); got != 60 {
		t.Fatalf("sampleElapsed()=%v, want 60", got)
	}
}

func TestSampleElapsedFallsBackToWallTime(t *testing.T) {
	if got := sampleElapsed(0, 0, time.Unix(10, 0), time.Unix(40, 0)); got != 30 {
		t.Fatalf("sampleElapsed()=%v, want 30", got)
	}
}

func TestParseLocIOSamples(t *testing.T) {
	raw := `
mmpmon node 10.10.22.101 name cnode01-ib0 loc_io_s OK
cluster:              ece_cluster.io01
filesystem:                 gpfs
pool:                          *
timestamp:            1782266957/978285
bytes read:           301521800728576
local bytes read:              100
bytes written:        4846409388032
local bytes written:           32
reads:                70276514971
local reads:                   7
writes:                564820982
local writes:                  2
`
	got := parseLocIOSamples(raw, time.Unix(1, 0))
	if len(got) != 1 {
		t.Fatalf("len(got)=%d, want 1", len(got))
	}
	s := got[0]
	if s.mmpmonNode != "cnode01-ib0" || s.gpfsCluster != "ece_cluster.io01" || s.filesystem != "gpfs" || s.pool != "*" {
		t.Fatalf("labels parsed incorrectly: %+v", s)
	}
	if s.timestamp != 1782266957.978285 {
		t.Fatalf("timestamp=%v, want 1782266957.978285", s.timestamp)
	}
	if s.remoteReadBytes != 301521800728476 {
		t.Fatalf("remoteReadBytes=%v", s.remoteReadBytes)
	}
	if s.remoteWriteBytes != 4846409388000 {
		t.Fatalf("remoteWriteBytes=%v", s.remoteWriteBytes)
	}
	if s.remoteReads != 70276514964 || s.remoteWrites != 564820980 {
		t.Fatalf("remote ops parsed incorrectly: reads=%v writes=%v", s.remoteReads, s.remoteWrites)
	}
}

func TestCounterDiffDoesNotGoNegative(t *testing.T) {
	if got := counterDiff(20, 10); got != 0 {
		t.Fatalf("counterDiff()=%v, want 0", got)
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
