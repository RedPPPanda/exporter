package configui

import (
	"reflect"
	"testing"
)

func TestParseCSVInts(t *testing.T) {
	got, err := parseCSVInts("1000, 2000,3000")
	if err != nil {
		t.Fatalf("parseCSVInts returned error: %v", err)
	}
	if want := []int{1000, 2000, 3000}; !reflect.DeepEqual(got, want) {
		t.Fatalf("parseCSVInts = %#v, want %#v", got, want)
	}

	got, err = parseCSVInts("")
	if err != nil {
		t.Fatalf("empty list returned error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty list = %#v, want empty", got)
	}

	for _, input := range []string{"1000,,2000", "munge", "-1"} {
		if _, err := parseCSVInts(input); err == nil {
			t.Fatalf("parseCSVInts(%q) accepted invalid input", input)
		}
	}
}

func TestFormatIntList(t *testing.T) {
	if got, want := formatIntList([]int{0, 1000, 2000}), "0, 1000, 2000"; got != want {
		t.Fatalf("formatIntList = %q, want %q", got, want)
	}
	if got := formatIntList(nil); got != "" {
		t.Fatalf("formatIntList(nil) = %q, want empty", got)
	}
}
