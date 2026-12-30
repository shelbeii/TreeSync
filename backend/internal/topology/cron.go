package topology

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CronSchedule represents a parsed standard 5-field cron expression:
// minute (0-59), hour (0-23), day-of-month (1-31), month (1-12), day-of-week (0-6, 0=Sunday, 7=Sunday).
type CronSchedule struct {
	minutes uint64 // bits 0..59
	hours   uint32 // bits 0..23
	dom     uint32 // bits 1..31
	months  uint16 // bits 1..12
	dow     uint8  // bits 0..6
	domWild bool
	dowWild bool
}

// ValidateCronExpr validates a standard 5-field cron expression (or @hourly/@daily/@weekly/@monthly macros)
// and ensures it actually matches at least one real calendar date (rejecting impossible dates such as Feb 31).
func ValidateCronExpr(expr string) error {
	sched, err := ParseCronExpr(expr)
	if err != nil {
		return err
	}
	if sched.Next(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
		return fmt.Errorf("cron expression %q matches no valid calendar date", expr)
	}
	return nil
}

// ParseCronExpr parses a standard 5-field cron expression without external dependencies.
func ParseCronExpr(expr string) (*CronSchedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, fmt.Errorf("cron expression cannot be empty")
	}
	switch strings.ToLower(trimmed) {
	case "@hourly":
		trimmed = "0 * * * *"
	case "@daily", "@midnight":
		trimmed = "0 0 * * *"
	case "@weekly":
		trimmed = "0 0 * * 0"
	case "@monthly":
		trimmed = "0 0 1 * *"
	}
	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return nil, fmt.Errorf("expected 5 cron fields (minute hour dom month dow), got %d", len(fields))
	}
	mins, err := parseCronField(fields[0], 0, 59, false)
	if err != nil {
		return nil, fmt.Errorf("minute field: %w", err)
	}
	hrs, err := parseCronField(fields[1], 0, 23, false)
	if err != nil {
		return nil, fmt.Errorf("hour field: %w", err)
	}
	dom, err := parseCronField(fields[2], 1, 31, false)
	if err != nil {
		return nil, fmt.Errorf("day-of-month field: %w", err)
	}
	mons, err := parseCronField(fields[3], 1, 12, false)
	if err != nil {
		return nil, fmt.Errorf("month field: %w", err)
	}
	dow, err := parseCronField(fields[4], 0, 7, true)
	if err != nil {
		return nil, fmt.Errorf("day-of-week field: %w", err)
	}
	// Map bit 7 (Sunday alias) to bit 0.
	if dow&(1<<7) != 0 {
		dow |= 1 << 0
		dow &^= 1 << 7
	}
	sched := &CronSchedule{
		minutes: mins,
		hours:   uint32(hrs),
		dom:     uint32(dom),
		months:  uint16(mons),
		dow:     uint8(dow),
		domWild: fields[2] == "*" || fields[2] == "*/1",
		dowWild: fields[4] == "*" || fields[4] == "*/1",
	}
	// Reject impossible calendar dates (e.g., Feb 30 or Apr 31) when dom is constrained and dow is wildcard.
	if !sched.domWild && sched.dowWild {
		maxDays := [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
		possible := false
		for m := 1; m <= 12 && !possible; m++ {
			if sched.months&(1<<uint(m)) == 0 {
				continue
			}
			for d := 1; d <= maxDays[m]; d++ {
				if sched.dom&(1<<uint(d)) != 0 {
					possible = true
					break
				}
			}
		}
		if !possible {
			return nil, fmt.Errorf("cron expression %q matches no valid calendar date", expr)
		}
	}
	return sched, nil
}

func parseCronField(field string, minVal, maxVal int, allowSeven bool) (uint64, error) {
	var bits uint64
	parts := strings.Split(field, ",")
	for _, rawPart := range parts {
		part := strings.TrimSpace(rawPart)
		if part == "" {
			return 0, fmt.Errorf("empty token in %q", field)
		}
		step := 1
		rangeSpec := part
		hasStep := false
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			hasStep = true
			rangeSpec = part[:idx]
			if strings.TrimSpace(rangeSpec) == "" {
				return 0, fmt.Errorf("missing base range before '/' in %q", part)
			}
			stepStr := part[idx+1:]
			s, err := strconv.Atoi(stepStr)
			if err != nil || s <= 0 || s > maxVal-minVal+1 {
				return 0, fmt.Errorf("invalid step %q", stepStr)
			}
			step = s
		}
		var start, end int
		if rangeSpec == "*" {
			start = minVal
			end = maxVal
			if allowSeven {
				end = 6
			}
		} else if dash := strings.IndexByte(rangeSpec, '-'); dash >= 0 {
			lo, err1 := strconv.Atoi(rangeSpec[:dash])
			hi, err2 := strconv.Atoi(rangeSpec[dash+1:])
			if err1 != nil || err2 != nil {
				return 0, fmt.Errorf("invalid range %q", rangeSpec)
			}
			if lo < minVal || hi > maxVal || lo > hi {
				return 0, fmt.Errorf("range %d-%d out of bounds [%d,%d]", lo, hi, minVal, maxVal)
			}
			start, end = lo, hi
		} else {
			v, err := strconv.Atoi(rangeSpec)
			if err != nil {
				return 0, fmt.Errorf("invalid integer %q", rangeSpec)
			}
			if v < minVal || v > maxVal {
				return 0, fmt.Errorf("value %d out of bounds [%d,%d]", v, minVal, maxVal)
			}
			start = v
			if hasStep {
				if allowSeven && start == 7 {
					start = 0
				}
				end = maxVal
				if allowSeven {
					end = 6
				}
			} else {
				end = v
			}
		}
		for v := start; v <= end; v += step {
			bits |= 1 << uint(v)
		}
	}
	if bits == 0 {
		return 0, fmt.Errorf("field %q matched no values", field)
	}
	return bits, nil
}

func (s *CronSchedule) matchesDay(t time.Time) bool {
	domMatch := (s.dom & (1 << uint(t.Day()))) != 0
	dowMatch := (s.dow & (1 << uint(t.Weekday()))) != 0
	if s.domWild && s.dowWild {
		return true
	}
	if s.domWild {
		return dowMatch
	}
	if s.dowWild {
		return domMatch
	}
	// Standard Vixie cron semantics: when both DOM and DOW are restricted, either match fires.
	return domMatch || dowMatch
}

// advanceStrictForward guarantees monotonic forward progression even across DST spring-forward
// gaps where Go's time.Date() in negative-offset timezones (e.g. America/New_York 02:00)
// resolves a non-existent wall-clock time backwards to 01:00, which would otherwise cause an
// infinite loop.
// advanceWallClockHour steps forward to the next local wall-clock hour boundary (minute == 0),
// unlike time.Truncate(time.Hour) which truncates to UTC epoch hours and skips valid triggers
// across DST spring-forward in half-hour/quarter-hour zones (e.g. America/St_Johns, Australia/Lord_Howe, Pacific/Chatham).
func advanceWallClockHour(t time.Time) time.Time {
	base := t.Truncate(time.Minute)
	rem := 60 - base.Minute()
	if rem <= 0 {
		rem = 60
	}
	return base.Add(time.Duration(rem) * time.Minute)
}

func advanceCronMonth(t time.Time) time.Time {
	cand := time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, t.Location())
	if cand.After(t) {
		return cand
	}
	origYear, origMonth := t.Year(), t.Month()
	cur := advanceWallClockHour(t)
	for cur.Year() == origYear && cur.Month() == origMonth {
		cur = advanceWallClockHour(cur)
	}
	return cur
}

func advanceCronDay(t time.Time) time.Time {
	cand := time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, t.Location())
	if cand.After(t) {
		return cand
	}
	origYear, origMonth, origDay := t.Year(), t.Month(), t.Day()
	cur := advanceWallClockHour(t)
	for cur.Year() == origYear && cur.Month() == origMonth && cur.Day() == origDay {
		cur = advanceWallClockHour(cur)
	}
	return cur
}

func advanceCronHour(t time.Time) time.Time {
	cand := time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, t.Location())
	if cand.After(t) {
		return cand
	}
	return advanceWallClockHour(t)
}

// Next returns the first timestamp strictly after `after` (at minute granularity) matching the schedule.
func (s *CronSchedule) Next(after time.Time) time.Time {
	if s == nil {
		return time.Time{}
	}
	t := after.Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(8, 0, 0) // Covers century non-leap gaps (e.g. 2096 -> 2104 for Feb 29)
	for !t.After(limit) {
		if (s.months & (1 << uint(t.Month()))) == 0 {
			t = advanceCronMonth(t)
			continue
		}
		if !s.matchesDay(t) {
			t = advanceCronDay(t)
			continue
		}
		if (s.hours & (1 << uint(t.Hour()))) == 0 {
			t = advanceCronHour(t)
			continue
		}
		if (s.minutes & (1 << uint(t.Minute()))) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

// NextTriggerAfter parses expr and computes the next trigger time strictly after `after`.
func NextTriggerAfter(expr string, after time.Time) (time.Time, error) {
	sched, err := ParseCronExpr(expr)
	if err != nil {
		return time.Time{}, err
	}
	next := sched.Next(after)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q has no trigger within 8 years", expr)
	}
	return next, nil
}
