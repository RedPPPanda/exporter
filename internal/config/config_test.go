package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestSlurmProgramFallbackConfigDefaultsAndRoundTrip(t *testing.T) {
	defaults := Default()
	program := defaults.Collectors.SlurmProgram
	if program.FallbackUIDMin != 0 || program.FallbackUIDMax != 0 {
		t.Fatalf("unexpected fallback UID defaults: min=%d max=%d", program.FallbackUIDMin, program.FallbackUIDMax)
	}
	if len(program.ExcludeUsers) != 0 || len(program.ExcludeUIDs) != 0 {
		t.Fatalf("unexpected fallback exclusion defaults: users=%#v uids=%#v", program.ExcludeUsers, program.ExcludeUIDs)
	}

	path := filepath.Join(t.TempDir(), "legacy.yaml")
	legacy := []byte("collectors:\n  slurm_program:\n    enabled: true\n")
	if err := os.WriteFile(path, legacy, 0644); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("loading legacy config failed: %v", err)
	}
	legacyProgram := loaded.Collectors.SlurmProgram
	if legacyProgram.FallbackUIDMin != 0 || legacyProgram.FallbackUIDMax != 0 || len(legacyProgram.ExcludeUsers) != 0 || len(legacyProgram.ExcludeUIDs) != 0 {
		t.Fatalf("legacy config changed fallback defaults: %#v", legacyProgram)
	}

	loadedProgram := &loaded.Collectors.SlurmProgram
	loadedProgram.FallbackUIDMin = 1200
	loadedProgram.FallbackUIDMax = 59999
	loadedProgram.ExcludeUsers = []string{"root", "munge", "slurm"}
	loadedProgram.ExcludeUIDs = []int{0, 997, 998}
	if err := Save(path, loaded); err != nil {
		t.Fatalf("saving fallback config failed: %v", err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(saved)
	for _, field := range []string{"fallback_uid_min: 1200", "fallback_uid_max: 59999", "exclude_users:", "- root", "- munge", "exclude_uids:", "- 997"} {
		if !strings.Contains(text, field) {
			t.Fatalf("saved YAML missing %q:\n%s", field, text)
		}
	}

	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("reloading saved config failed: %v", err)
	}
	got := reloaded.Collectors.SlurmProgram
	if got.FallbackUIDMin != 1200 || got.FallbackUIDMax != 59999 || !reflect.DeepEqual(got.ExcludeUsers, []string{"root", "munge", "slurm"}) || !reflect.DeepEqual(got.ExcludeUIDs, []int{0, 997, 998}) {
		t.Fatalf("fallback config did not round-trip: min=%d max=%d users=%#v uids=%#v", got.FallbackUIDMin, got.FallbackUIDMax, got.ExcludeUsers, got.ExcludeUIDs)
	}
}
