package users

import (
	"bufio"
	"context"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	collectLoginSessions   bool
	collectLoginHistory    bool
	loginHistoryLimit      int
	collectZombieProcesses bool
}

func New(cfg config.UsersConfig) *Collector {
	if cfg.LoginHistoryLimit <= 0 {
		cfg.LoginHistoryLimit = 100
	}
	return &Collector{
		collectLoginSessions:   cfg.CollectLoginSessions,
		collectLoginHistory:    cfg.CollectLoginHistory,
		loginHistoryLimit:      cfg.LoginHistoryLimit,
		collectZombieProcesses: cfg.CollectZombieProcesses,
	}
}

func (c *Collector) Name() string { return "users" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var ms []metrics.Metric
	if c.collectLoginSessions {
		ms = append(ms, loginSessionMetrics(ctx)...)
	}
	if c.collectLoginHistory {
		ms = append(ms, loginHistoryMetrics(ctx, c.loginHistoryLimit)...)
	}
	if c.collectZombieProcesses {
		ms = append(ms, metrics.Metric{Name: "user_zombie_processes_total", Value: float64(zombieProcessCount(ctx))})
	}
	return ms, nil
}

type loginSession struct {
	user      string
	tty       string
	source    string
	loginTime float64
}

type loginHistoryEntry struct {
	user      string
	tty       string
	source    string
	status    string
	loginTime float64
	logout    float64
	duration  float64
}

func loginSessionMetrics(ctx context.Context) []metrics.Metric {
	out, err := collector.RunCommand(ctx, "who")
	if err != nil {
		return []metrics.Metric{{Name: "user_login_sessions_total", Value: 0}}
	}
	sessions := parseWhoSessions(out, time.Local)
	var ms []metrics.Metric
	byUser := map[string]int{}
	bySource := map[string]int{}
	for i, session := range sessions {
		byUser[session.user]++
		source := session.source
		if source == "" {
			source = "local"
		}
		bySource[source]++
		labels := map[string]string{
			"user":    session.user,
			"tty":     session.tty,
			"source":  source,
			"session": strconv.Itoa(i + 1),
		}
		ms = append(ms, metrics.Metric{Name: "user_login_session_info", Labels: labels, Value: 1})
		if session.loginTime > 0 {
			ms = append(ms, metrics.Metric{Name: "user_login_session_start_timestamp_seconds", Labels: labels, Value: session.loginTime})
		}
	}
	ms = append(ms, metrics.Metric{Name: "user_login_sessions_total", Value: float64(len(sessions))})
	for user, count := range byUser {
		ms = append(ms, metrics.Metric{Name: "user_login_sessions", Labels: map[string]string{"user": user}, Value: float64(count)})
	}
	for source, count := range bySource {
		ms = append(ms, metrics.Metric{Name: "user_login_sessions_by_source", Labels: map[string]string{"source": source}, Value: float64(count)})
	}
	return ms
}

func parseWhoSessions(raw string, loc *time.Location) []loginSession {
	var sessions []loginSession
	for _, fields := range collector.FieldsByLine(raw) {
		if len(fields) < 2 {
			continue
		}
		session := loginSession{
			user:   fields[0],
			tty:    fields[1],
			source: "local",
		}
		if len(fields) >= 4 {
			session.loginTime = parseWhoTimestamp(fields[2], fields[3], loc)
		}
		if len(fields) >= 5 {
			session.source = cleanWhoSource(strings.Join(fields[4:], " "))
		}
		sessions = append(sessions, session)
	}
	return sessions
}

func parseWhoTimestamp(datePart, timePart string, loc *time.Location) float64 {
	raw := datePart + " " + timePart
	for _, layout := range []string{"2006-01-02 15:04", "2006-01-02 15:04:05", "Jan 2 15:04"} {
		if ts, err := time.ParseInLocation(layout, raw, loc); err == nil {
			if layout == "Jan 2 15:04" {
				now := time.Now().In(loc)
				ts = time.Date(now.Year(), ts.Month(), ts.Day(), ts.Hour(), ts.Minute(), ts.Second(), 0, loc)
			}
			return float64(ts.Unix())
		}
	}
	return 0
}

func cleanWhoSource(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "(")
	raw = strings.TrimSuffix(raw, ")")
	if raw == "" {
		return "local"
	}
	return raw
}

func loginHistoryMetrics(ctx context.Context, limit int) []metrics.Metric {
	if limit <= 0 {
		limit = 100
	}
	out, err := collector.RunCommand(ctx, "last", "-Fw", "-n", strconv.Itoa(limit))
	if err != nil {
		out, err = collector.RunCommand(ctx, "last", "-w", "-n", strconv.Itoa(limit))
	}
	if err != nil {
		return []metrics.Metric{{Name: "user_login_history_entries_total", Value: 0}}
	}
	entries := parseLastEntries(out, time.Local)
	var ms []metrics.Metric
	byUser := map[string]int{}
	bySource := map[string]int{}
	lastByUser := map[string]float64{}
	for i, entry := range entries {
		byUser[entry.user]++
		source := entry.source
		if source == "" {
			source = "local"
		}
		bySource[source]++
		if entry.loginTime > lastByUser[entry.user] {
			lastByUser[entry.user] = entry.loginTime
		}
		labels := map[string]string{
			"user":    entry.user,
			"tty":     entry.tty,
			"source":  source,
			"status":  entry.status,
			"session": strconv.Itoa(i + 1),
		}
		ms = append(ms, metrics.Metric{Name: "user_login_history_session_info", Labels: labels, Value: 1})
		if entry.loginTime > 0 {
			ms = append(ms, metrics.Metric{Name: "user_login_history_session_start_timestamp_seconds", Labels: labels, Value: entry.loginTime})
		}
		if entry.logout > 0 {
			ms = append(ms, metrics.Metric{Name: "user_login_history_session_logout_timestamp_seconds", Labels: labels, Value: entry.logout})
		}
		if entry.duration > 0 {
			ms = append(ms, metrics.Metric{Name: "user_login_history_session_duration_seconds", Labels: labels, Value: entry.duration})
		}
	}
	ms = append(ms, metrics.Metric{Name: "user_login_history_entries_total", Value: float64(len(entries))})
	for user, count := range byUser {
		ms = append(ms, metrics.Metric{Name: "user_login_history_sessions", Labels: map[string]string{"user": user}, Value: float64(count)})
	}
	for source, count := range bySource {
		ms = append(ms, metrics.Metric{Name: "user_login_history_sessions_by_source", Labels: map[string]string{"source": source}, Value: float64(count)})
	}
	for user, ts := range lastByUser {
		if ts > 0 {
			ms = append(ms, metrics.Metric{Name: "user_last_login_timestamp_seconds", Labels: map[string]string{"user": user}, Value: ts})
		}
	}
	return ms
}

func parseLastEntries(raw string, loc *time.Location) []loginHistoryEntry {
	var entries []loginHistoryEntry
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 7 {
			continue
		}
		user := fields[0]
		if user == "reboot" || user == "shutdown" || user == "wtmp" || strings.HasPrefix(user, "btmp") {
			continue
		}
		if fields[1] == "system" && len(fields) > 2 && fields[2] == "boot" {
			continue
		}
		dateIdx := findLastDateIndex(fields)
		if dateIdx < 0 || dateIdx+4 >= len(fields) {
			continue
		}
		sourceFields := fields[2:dateIdx]
		source := "local"
		if len(sourceFields) > 0 {
			source = cleanWhoSource(strings.Join(sourceFields, " "))
		}
		loginTime := parseLastTimestamp(fields[dateIdx:dateIdx+5], loc)
		status, logout, duration := parseLastSessionEnd(fields[dateIdx+5:], loginTime, loc)
		entries = append(entries, loginHistoryEntry{
			user:      user,
			tty:       fields[1],
			source:    source,
			status:    status,
			loginTime: loginTime,
			logout:    logout,
			duration:  duration,
		})
	}
	return entries
}

func parseLastSessionEnd(fields []string, loginTime float64, loc *time.Location) (string, float64, float64) {
	if len(fields) == 0 {
		return "unknown", 0, 0
	}
	joined := strings.Join(fields, " ")
	switch {
	case strings.Contains(joined, "still logged in"):
		return "active", 0, 0
	case strings.Contains(joined, "gone - no logout"):
		return "no_logout", 0, 0
	case strings.Contains(joined, "down"):
		return "down", 0, parseDurationFromLastFields(fields)
	case strings.Contains(joined, "crash"):
		return "crash", 0, parseDurationFromLastFields(fields)
	}
	for i := 0; i+2 < len(fields); i++ {
		if fields[i] != "-" || !looksClock(fields[i+1]) {
			continue
		}
		logout := parseLogoutClock(loginTime, fields[i+1], loc)
		duration := parseDurationFromLastFields(fields)
		if duration <= 0 && logout > loginTime && loginTime > 0 {
			duration = logout - loginTime
		}
		return "closed", logout, duration
	}
	return "unknown", 0, parseDurationFromLastFields(fields)
}

func parseDurationFromLastFields(fields []string) float64 {
	for _, field := range fields {
		if strings.HasPrefix(field, "(") && strings.HasSuffix(field, ")") {
			if seconds := parseLastDuration(strings.Trim(field, "()")); seconds > 0 {
				return seconds
			}
		}
	}
	return 0
}

func parseLastDuration(raw string) float64 {
	days := 0
	if strings.Contains(raw, "+") {
		parts := strings.SplitN(raw, "+", 2)
		parsedDays, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0
		}
		days = parsedDays
		raw = parts[1]
	}
	parts := strings.Split(raw, ":")
	if len(parts) != 2 {
		return 0
	}
	hours, err1 := strconv.Atoi(parts[0])
	minutes, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return 0
	}
	return float64(days*24*3600 + hours*3600 + minutes*60)
}

func parseLogoutClock(loginTime float64, clock string, loc *time.Location) float64 {
	if loginTime <= 0 || !looksClock(clock) {
		return 0
	}
	parts := strings.Split(clock, ":")
	hour, err1 := strconv.Atoi(parts[0])
	minute, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return 0
	}
	start := time.Unix(int64(loginTime), 0).In(loc)
	logout := time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, loc)
	if logout.Before(start) {
		logout = logout.Add(24 * time.Hour)
	}
	return float64(logout.Unix())
}

func looksClock(raw string) bool {
	parts := strings.Split(raw, ":")
	if len(parts) != 2 {
		return false
	}
	_, err1 := strconv.Atoi(parts[0])
	_, err2 := strconv.Atoi(parts[1])
	return err1 == nil && err2 == nil
}

func findLastDateIndex(fields []string) int {
	for i := 0; i+4 < len(fields); i++ {
		if isWeekday(fields[i]) && isMonth(fields[i+1]) {
			return i
		}
	}
	return -1
}

func parseLastTimestamp(parts []string, loc *time.Location) float64 {
	if len(parts) < 4 {
		return 0
	}
	candidates := []struct {
		raw    string
		layout string
	}{
		{strings.Join(firstN(parts, 5), " "), "Mon Jan 2 15:04:05 2006"},
		{strings.Join(firstN(parts, 5), " "), "Mon Jan _2 15:04:05 2006"},
		{strings.Join(firstN(parts, 5), " "), "Mon Jan 2 15:04 2006"},
		{strings.Join(firstN(parts, 5), " "), "Mon Jan _2 15:04 2006"},
		{strings.Join(firstN(parts, 4), " "), "Mon Jan 2 15:04"},
		{strings.Join(firstN(parts, 4), " "), "Mon Jan _2 15:04"},
	}
	for _, candidate := range candidates {
		if candidate.raw == "" {
			continue
		}
		ts, err := time.ParseInLocation(candidate.layout, candidate.raw, loc)
		if err != nil {
			continue
		}
		if !strings.Contains(candidate.layout, "2006") {
			now := time.Now().In(loc)
			ts = time.Date(now.Year(), ts.Month(), ts.Day(), ts.Hour(), ts.Minute(), ts.Second(), 0, loc)
		}
		return float64(ts.Unix())
	}
	return 0
}

func firstN(values []string, n int) []string {
	if len(values) < n {
		return nil
	}
	return values[:n]
}

func isWeekday(raw string) bool {
	switch raw {
	case "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun":
		return true
	default:
		return false
	}
}

func isMonth(raw string) bool {
	switch raw {
	case "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec":
		return true
	default:
		return false
	}
}

func zombieProcessCount(ctx context.Context) int {
	out, err := collector.RunCommand(ctx, "ps", "-eo", "user=,stat=")
	if err != nil {
		return 0
	}
	count := 0
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && strings.Contains(fields[1], "Z") {
			count++
		}
	}
	return count
}
