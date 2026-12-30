package tagrefresh

import (
	"strings"
	"testing"
	"time"
)

func TestCronPrev(t *testing.T) {
	const layout = "2006-01-02 15:04:05 -0700"
	for _, tc := range []struct {
		expr, zone, at, want string
	}{
		{"0 3 * * 0", "UTC", "2026-12-30 12:00:00 +0000", "2026-12-27 03:00:00 +0000"},
		{"0 3 * * 7", "UTC", "2026-12-30 12:00:00 +0000", "2026-12-27 03:00:00 +0000"},
		{"0 3 * * 5-7", "UTC", "2026-12-26 12:00:00 +0000", "2026-12-26 03:00:00 +0000"},
		// A slot includes its own minute.
		{"0 3 * * 0", "UTC", "2026-12-27 03:00:00 +0000", "2026-12-27 03:00:00 +0000"},
		{"0 3 * * 0", "UTC", "2026-12-27 03:00:59 +0000", "2026-12-27 03:00:00 +0000"},
		{"0 3 * * 0", "UTC", "2026-12-27 02:59:59 +0000", "2026-12-20 03:00:00 +0000"},
		{"* * * * *", "UTC", "2026-12-30 12:34:56 +0000", "2026-12-30 12:34:00 +0000"},
		{"*/20 * * * *", "UTC", "2027-01-01 00:19:00 +0000", "2027-01-01 00:00:00 +0000"},
		{"10-40/15,59 1,3-4 * * *", "UTC", "2026-12-30 04:20:00 +0000", "2026-12-30 04:10:00 +0000"},
		{"10-40/15,59 1,3-4 * * *", "UTC", "2026-12-30 03:00:00 +0000", "2026-12-30 01:59:00 +0000"},
		{"30 23 31 * *", "UTC", "2026-12-01 00:00:00 +0000", "2026-10-31 23:30:00 +0000"},
		{"0 0 29 2 *", "UTC", "2026-12-30 12:00:00 +0000", "2024-02-29 00:00:00 +0000"},
		{"0 0 29 2 *", "UTC", "2104-02-28 12:00:00 +0000", "2096-02-29 00:00:00 +0000"},
		// Either day field matches if both are restricted: Monday 28 or the 25th.
		{"0 3 25 * 1", "UTC", "2026-12-30 12:00:00 +0000", "2026-12-28 03:00:00 +0000"},
		{"0 3 25 * 1", "UTC", "2026-12-27 12:00:00 +0000", "2026-12-25 03:00:00 +0000"},
		{"0 3 */1 * 1", "UTC", "2026-12-27 12:00:00 +0000", "2026-12-21 03:00:00 +0000"},
		{"0 3 */01 * 1", "UTC", "2026-12-27 12:00:00 +0000", "2026-12-21 03:00:00 +0000"},
		// Time zones and clock changes.
		{"0 3 * * *", "America/New_York", "2026-12-30 07:59:00 +0000", "2026-12-29 03:00:00 -0500"},
		{"0 3 * * *", "Asia/Kolkata", "2026-12-29 21:30:00 +0000", "2026-12-30 03:00:00 +0530"},
		{"30 2 * * *", "America/New_York", "2026-03-08 12:00:00 -0400", "2026-03-07 02:30:00 -0500"}, // skipped
		{"30 1 * * *", "America/New_York", "2026-11-01 01:10:00 -0500", "2026-11-01 01:30:00 -0400"},
		{"30 1 * * *", "America/New_York", "2026-11-01 12:00:00 -0500", "2026-11-01 01:30:00 -0500"},
		{"30 23 * * 6", "America/Sao_Paulo", "2018-02-18 12:00:00 -0300", "2018-02-17 23:30:00 -0300"},
	} {
		loc, err := time.LoadLocation(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		at, err := time.Parse(layout, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		s, err := parseCron(tc.expr)
		if err != nil {
			t.Errorf("parseCron(%q): %v", tc.expr, err)
			continue
		}
		if got, ok := s.Prev(at.In(loc)); !ok || got.Format(layout) != tc.want {
			t.Errorf("%q before %s in %s = %s, %t; want %s", tc.expr, tc.at, tc.zone, got.Format(layout), ok, tc.want)
		}
	}
}

func TestParseCronRejectsInvalid(t *testing.T) {
	for expr, want := range map[string]string{
		"":                "needs 5 fields",
		"0 3 * *":         "needs 5 fields",
		"0 0 3 * * 0":     "needs 5 fields",
		"@weekly":         "needs 5 fields",
		"60 3 * * *":      "minute field: 60 is not in 0-59",
		"0 24 * * *":      "hour field",
		"0 3 0 * *":       "day-of-month field",
		"0 3 32 * *":      "day-of-month field",
		"0 3 * 13 *":      "month field",
		"0 3 * 0 *":       "month field",
		"0 3 * * 8":       "day-of-week field",
		"0 3 * * SUN":     `"SUN" is not a number`,
		"-1 3 * * *":      "is not a number",
		"+1 3 * * *":      "is not a number",
		"999999 3 * * *":  "is not in 0-59",
		"0 5-3 * * *":     "ends before it starts",
		"0 3- * * *":      "is not a number",
		"0 1-2-3 * * *":   "is not a number",
		"1,,2 3 * * *":    "is not a number",
		"*/0 3 * * *":     "step",
		"*/90 * * * *":    "step",
		"*/x 3 * * *":     "step",
		"*/2/2 3 * * *":   "step",
		"5/10 3 * * *":    "needs * or a range",
		"0 3 30 2 *":      "never fires",
		"0 3 31 2,4,11 *": "never fires",
	} {
		if _, err := parseCron(expr); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("parseCron(%q) = %v, want an error with %q", expr, err, want)
		}
	}
}
