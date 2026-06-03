package collector

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

type commandTraceKey struct{}

type CommandTraceEntry struct {
	Command  string
	Args     []string
	Duration time.Duration
	Output   string
	Err      error
}

type CommandTracer struct {
	mu      sync.Mutex
	entries []CommandTraceEntry
}

func NewCommandTracer() *CommandTracer {
	return &CommandTracer{}
}

func ContextWithCommandTracer(ctx context.Context, tracer *CommandTracer) context.Context {
	return context.WithValue(ctx, commandTraceKey{}, tracer)
}

func TraceExternalCall(ctx context.Context, command string, args []string, duration time.Duration, output string, err error) {
	if tracer, ok := ctx.Value(commandTraceKey{}).(*CommandTracer); ok {
		tracer.Add(CommandTraceEntry{
			Command:  command,
			Args:     append([]string(nil), args...),
			Duration: duration,
			Output:   output,
			Err:      err,
		})
	}
}

func (t *CommandTracer) Add(entry CommandTraceEntry) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.entries = append(t.entries, entry)
}

func (t *CommandTracer) Entries() []CommandTraceEntry {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]CommandTraceEntry, len(t.entries))
	copy(out, t.entries)
	return out
}

func RunCommand(ctx context.Context, name string, args ...string) (string, error) {
	start := time.Now()
	cmd := exec.CommandContext(ctx, name, args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	result := out.String()
	TraceExternalCall(ctx, name, args, time.Since(start), result, err)
	return result, err
}

func WriteJSONAtomic(path string, value any) {
	if path == "" {
		return
	}
	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		_ = os.MkdirAll(dir, 0755)
	}
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0600); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

func FieldsByLine(data string) [][]string {
	var rows [][]string
	scanner := bufio.NewScanner(strings.NewReader(data))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 0 {
			rows = append(rows, fields)
		}
	}
	return rows
}

func CompileRegexps(patterns []string) []*regexp.Regexp {
	out := make([]*regexp.Regexp, 0, len(patterns))
	for _, p := range patterns {
		if re, err := regexp.Compile(p); err == nil {
			out = append(out, re)
		}
	}
	return out
}

func MatchesAny(value string, res []*regexp.Regexp) bool {
	for _, re := range res {
		if re.MatchString(value) {
			return true
		}
	}
	return false
}
