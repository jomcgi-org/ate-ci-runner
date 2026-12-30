package tagrefresh

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// cronSearchYears bounds Prev. February 29 can be 8 years apart, around a year such as 2100.
const cronSearchYears = 8

// cronSchedule is a parsed five-field cron expression. Each field is a bit set of its values.
type cronSchedule struct {
	minute, hour, dom, month, dow uint64
	// domAny and dowAny are true for a field that is not restricted ("*").
	domAny, dowAny bool
}

// parseCron parses "minute hour day-of-month month day-of-week". Each field is a comma-separated
// list of *, */n, a, a-b, and a-b/n. Sunday is 0 or 7. As in a Kubernetes CronJob, a day matches
// either day field if both are restricted, and */2 counts as restricted.
func parseCron(expr string) (*cronSchedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron schedule %q needs 5 fields (minute hour day-of-month month day-of-week), got %d", expr, len(fields))
	}
	s := &cronSchedule{}
	var ignored bool
	for i, f := range []struct {
		name     string
		min, max int
		bits     *uint64
		any      *bool
	}{
		{"minute", 0, 59, &s.minute, &ignored},
		{"hour", 0, 23, &s.hour, &ignored},
		{"day-of-month", 1, 31, &s.dom, &s.domAny},
		{"month", 1, 12, &s.month, &ignored},
		{"day-of-week", 0, 7, &s.dow, &s.dowAny},
	} {
		for item := range strings.SplitSeq(fields[i], ",") {
			bits, isAny, err := parseCronItem(item, f.min, f.max)
			if err != nil {
				return nil, fmt.Errorf("cron schedule %q: %s field: %w", expr, f.name, err)
			}
			*f.bits |= bits
			*f.any = *f.any || isAny
		}
	}
	if s.dow&(1<<7) != 0 {
		s.dow |= 1 // Sunday
	}
	// The range before this date includes February 29.
	if _, ok := s.Prev(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)); !ok {
		return nil, fmt.Errorf("cron schedule %q never fires", expr)
	}
	return s, nil
}

func parseCronItem(item string, lo, hi int) (uint64, bool, error) {
	rng, stepText, hasStep := strings.Cut(item, "/")
	step := 1
	if hasStep {
		var err error
		if step, err = parseCronNumber(stepText, 1, hi); err != nil {
			return 0, false, fmt.Errorf("step in %q: %w", item, err)
		}
	}
	first, last := lo, hi
	if rng != "*" {
		from, to, isRange := strings.Cut(rng, "-")
		if hasStep && !isRange {
			return 0, false, fmt.Errorf("step in %q needs * or a range", item)
		}
		var err error
		if first, err = parseCronNumber(from, lo, hi); err != nil {
			return 0, false, err
		}
		last = first
		if isRange {
			if last, err = parseCronNumber(to, lo, hi); err != nil {
				return 0, false, err
			}
		}
		if first > last {
			return 0, false, fmt.Errorf("range %q ends before it starts", rng)
		}
	}
	var bits uint64
	for v := first; v <= last; v += step {
		bits |= 1 << v
	}
	return bits, rng == "*" && step == 1, nil
}

func parseCronNumber(text string, lo, hi int) (int, error) {
	n, err := strconv.ParseUint(text, 10, 8)
	if errors.Is(err, strconv.ErrSyntax) {
		return 0, fmt.Errorf("%q is not a number", text)
	}
	if err != nil || int(n) < lo || int(n) > hi {
		return 0, fmt.Errorf("%s is not in %d-%d", text, lo, hi)
	}
	return int(n), nil
}

func (s *cronSchedule) dayMatches(t time.Time) bool {
	dom := s.dom&(1<<t.Day()) != 0
	dow := s.dow&(1<<t.Weekday()) != 0
	if s.domAny || s.dowAny {
		return dom && dow
	}
	return dom || dow
}

// Prev returns the last minute at or before t, in the location of t, at which the schedule fires.
// It returns false if there is none in the last cronSearchYears years.
//
// It steps through real time, so a local time that a clock change skips never fires, and one that
// a clock change repeats fires twice.
func (s *cronSchedule) Prev(t time.Time) (time.Time, bool) {
	cur := t.Add(-time.Duration(t.Second())*time.Second - time.Duration(t.Nanosecond()))
	for oldest := t.Year() - cronSearchYears; cur.Year() >= oldest; {
		switch {
		case s.month&(1<<cur.Month()) == 0:
			cur = endOfPreviousDay(cur, 1)
		case !s.dayMatches(cur):
			cur = endOfPreviousDay(cur, cur.Day())
		case s.hour&(1<<cur.Hour()) == 0 || s.minute&(1<<cur.Minute()) == 0:
			cur = cur.Add(-time.Minute)
		default:
			return cur, true
		}
	}
	return time.Time{}, false
}

// endOfPreviousDay returns the last minute before the given day in the month of t.
func endOfPreviousDay(t time.Time, day int) time.Time {
	end := time.Date(t.Year(), t.Month(), day-1, 23, 59, 0, 0, t.Location())
	// A clock change at midnight can repeat the last hour of a day.
	if again := end.Add(time.Hour); again.Day() == end.Day() {
		end = again
	}
	if !end.Before(t) {
		return t.Add(-time.Minute)
	}
	return end
}
