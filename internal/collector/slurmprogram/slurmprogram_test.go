package slurmprogram

import (
	"testing"

	"node-metrics-exporter/internal/collector/slurmparse"
)

func TestParseSqueueJobWithPipeInName(t *testing.T) {
	line := slurmparse.Format("1073247", "hzhh", "RUNNING", "train|phase-1", "gnode08")
	parts, ok := slurmparse.SplitExact(line, 5)
	if !ok || parts[3] != "train|phase-1" {
		t.Fatalf("squeue job name was not preserved: %#v, ok=%t", parts, ok)
	}
}

func TestCanonicalFromArgvRoaryWinsOverPerl(t *testing.T) {
	got := canonicalFromArgv([]string{"/usr/bin/perl", "/opt/roary/bin/roary", "-e", "--mafft"})
	if got.Program != "roary" {
		t.Fatalf("expected roary, got %#v", got)
	}
}

func TestCanonicalFromArgvBBMapWinsOverJava(t *testing.T) {
	got := canonicalFromArgv([]string{"/usr/bin/java", "-cp", "/opt/bbmap-39.01-1/current/", "align2.BBMap"})
	if got.Program != "bbmap" {
		t.Fatalf("expected bbmap, got %#v", got)
	}
}

func TestCanonicalFromArgvDeconwolfShortBinary(t *testing.T) {
	got := canonicalFromArgv([]string{"/opt/deconwolf/builddir/dw", "--input", "image.tif"})
	if got.Program != "deconwolf" {
		t.Fatalf("expected deconwolf, got %#v", got)
	}
}

func TestCanonicalFromBaseSlurmstepdIsIgnored(t *testing.T) {
	got := canonicalFromBase("slurmstepd_1061822.0")
	if got.Program != "" {
		t.Fatalf("expected wrapper process to be ignored, got %#v", got)
	}
}

func TestCanonicalFromBasePython(t *testing.T) {
	got := canonicalFromBase("python3.11")
	if got.Program != "python" {
		t.Fatalf("expected python, got %#v", got)
	}
}
