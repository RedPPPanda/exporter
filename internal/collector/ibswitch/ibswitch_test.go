package ibswitch

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParsePerfquery(t *testing.T) {
	raw := `
# Port extended counters: Lid 4 port 39
PortSelect:......................39
PortXmitData:....................1000
PortRcvData:.....................2000
PortXmitPkts:....................30
PortRcvPkts:.....................40
# Port extended counters: Lid 4 port 40
PortSelect:......................40
PortXmitData:....................3000
PortRcvData:.....................4000
PortXmitPkts:....................50
PortRcvPkts:.....................60
`
	got := parsePerfquery(raw)
	if len(got) != 2 {
		t.Fatalf("len(got)=%d, want 2", len(got))
	}
	if got["39"].xmitData != 1000 || got["39"].rcvData != 2000 || got["39"].xmitPkts != 30 || got["39"].rcvPkts != 40 {
		t.Fatalf("port 39 counters = %+v", got["39"])
	}
	if got["40"].xmitData != 3000 || got["40"].rcvData != 4000 || got["40"].xmitPkts != 50 || got["40"].rcvPkts != 60 {
		t.Fatalf("port 40 counters = %+v", got["40"])
	}
}

func TestReadMappings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mapping.csv")
	content := "node,switch_lid,switch_port,link_gbps\nanode01,4,39,100\ncnode01,1,51,100\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := readMappings(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got)=%d, want 2", len(got))
	}
	if got[0].node != "anode01" || got[0].switchLID != "4" || got[0].switchPort != "39" || got[0].linkGbps != 100 {
		t.Fatalf("first mapping = %+v", got[0])
	}
}

func TestCompactPorts(t *testing.T) {
	got := compactPorts([]int{5, 1, 3, 2, 2, 8, 7})
	if got != "1-3,5,7-8" {
		t.Fatalf("compactPorts()=%q, want %q", got, "1-3,5,7-8")
	}
}

func TestRateValid(t *testing.T) {
	if !rateValid(12.4e9, 1e9, 100, 1.05) {
		t.Fatal("100G link should allow 12.4 GB/s")
	}
	if rateValid(13.2e9, 1e9, 100, 1.05) {
		t.Fatal("100G link should reject 13.2 GB/s with 1.05 headroom")
	}
	if !rateValid(20e9, 20e9, 0, 1.05) {
		t.Fatal("unknown link speed should not invalidate rates")
	}
}
