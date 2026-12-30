package tagrefresh

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

func TestTagNameWithOrigin(t *testing.T) {
	const rev = "abcdef0123456789"
	now, origin := time.Unix(1797978000, 0), time.Unix(1797900000, 0)
	for _, tc := range []struct {
		prefix     string
		gen        int
		origin     time.Time
		want       string
		wantOrigin int64
	}{
		{"ci-t-", 1, origin, "ci-t-1-abcdef012345-1797978000", now.Unix()},
		{"ci-t-", 2, origin, "ci-t-2-abcdef012345-1797978000-btqf8io", origin.Unix()},
		{"ci-t-", 2, time.Time{}, "ci-t-2-abcdef012345-1797978000", 0},
		// 63 characters fit, 64 do not.
		{strings.Repeat("a", 30), 9, origin, strings.Repeat("a", 30) + "9-abcdef012345-1797978000-btqf8io", origin.Unix()},
		{strings.Repeat("a", 30), 10, origin, strings.Repeat("a", 30) + "10-abcdef012345-1797978000", 0},
	} {
		name, err := FormatTagNameWithOrigin(tc.prefix, tc.gen, rev, now, tc.origin)
		if err != nil || name != tc.want {
			t.Errorf("FormatTagNameWithOrigin(%q, %d) = %q, %v; want %q", tc.prefix, tc.gen, name, err, tc.want)
		}
		if len(name) > maxTagNameLen || !dnsLabelRe.MatchString(name) {
			t.Errorf("%q is not a DNS-1123 label", name)
		}
		gen, rev12, ts, originTS, ok := ParseTagNameWithOrigin(tc.prefix, name)
		if !ok || gen != tc.gen || rev12 != rev[:12] || ts != now.Unix() || originTS != tc.wantOrigin {
			t.Errorf("ParseTagNameWithOrigin(%q) = %d, %q, %d, %d, %t", name, gen, rev12, ts, originTS, ok)
		}
		if g, r, u, ok := ParseTagName(tc.prefix, name); !ok || g != gen || r != rev12 || u != ts {
			t.Errorf("ParseTagName(%q) = %d, %q, %d, %t", name, g, r, u, ok)
		}
	}
	for _, name := range []string{
		"ci-t-2-abcdef012345-1797978000-tqf8io", "ci-t-2-abcdef012345-1797978000-b", "ci-t-2-abcdef012345-1797978000-b0",
		"ci-t-2-abcdef012345-1797978000-b!", "ci-t-2-abcdef012345-1797978000-btqf8io-1", "ci-t-2-abcdef012345",
	} {
		if _, _, _, ok := ParseTagName("ci-t-", name); ok {
			t.Errorf("ParseTagName accepted %q", name)
		}
	}
	if _, err := FormatTagNameWithOrigin("stg-", 2, rev, now, origin); err == nil {
		t.Error("the reserved staging prefix was accepted")
	}
}

func TestChainOriginTime(t *testing.T) {
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	hour := func(n int) time.Time { return base.Add(time.Duration(n) * time.Hour) }
	// tag is created 10 minutes after the time in its name. An originHour below 0 leaves it out.
	tag := func(gen, h, originHour int) *ateapi.Tag {
		var origin time.Time
		if originHour >= 0 {
			origin = hour(originHour)
		}
		name, err := FormatTagNameWithOrigin("ci-t-", gen, "abcdef012345", hour(h), origin)
		if err != nil {
			t.Fatal(err)
		}
		return &ateapi.Tag{Metadata: &ateapi.ResourceMetadata{Name: name, CreateTime: timestamppb.New(hour(h).Add(10 * time.Minute))}}
	}
	for name, tc := range map[string]struct {
		tags []*ateapi.Tag
		want time.Time
	}{
		"none":                           {nil, time.Time{}},
		"generation 1":                   {[]*ateapi.Tag{tag(1, 5, -1), tag(4, 4, 1)}, hour(5)},
		"origin in name":                 {[]*ateapi.Tag{tag(3, 9, 2)}, hour(2)},
		"legacy chain to generation 1":   {[]*ateapi.Tag{tag(3, 9, -1), tag(2, 8, -1), tag(1, 7, -1)}, hour(7)},
		"legacy chain without its start": {[]*ateapi.Tag{tag(3, 9, -1), tag(2, 8, -1), tag(9, 7, 0)}, hour(8).Add(10 * time.Minute)},
		"origin in an older tag":         {[]*ateapi.Tag{tag(3, 9, -1), tag(2, 8, 2)}, hour(2)},
	} {
		if got := chainOriginTime(tc.tags, "ci-t-"); !got.Equal(tc.want) {
			t.Errorf("%s: origin = %v, want %v", name, got, tc.want)
		}
	}
}

// rebaseHarness runs a reconciler with a fake clock that also sets the create time of tags.
type rebaseHarness struct {
	t    *testing.T
	fake *fakeControl
	rec  *Reconciler
	now  time.Time
	rev  int
}

func newRebaseHarness(t *testing.T, start time.Time, change func(*Config)) *rebaseHarness {
	t.Helper()
	h := &rebaseHarness{t: t, fake: newFakeControl(), now: start}
	h.fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", start)}
	h.fake.createTagLostFn = func(tag *ateapi.Tag) error {
		tag.Metadata.CreateTime = timestamppb.New(h.now)
		return nil
	}
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true,"runner_started":false}`)
	}))
	t.Cleanup(router.Close)
	cfg := DefaultConfig()
	cfg.GitURL = "https://github.com/example/repo.git"
	cfg.KeepTags = 1
	cfg.MaxBaseAge = 0
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true
	change(&cfg)
	rec, err := New(cfg, startFakeControl(t, h.fake), router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec.nowFn = func() time.Time { return h.now }
	rec.resolveRevision = func(context.Context) (string, error) { return fmt.Sprintf("%012x", h.rev), nil }
	h.rec = rec
	return h
}

// run reconciles at the given time and checks the generation of the new tag; 0 means skipped.
func (h *rebaseHarness) run(at time.Time, wantGen int) Result {
	h.t.Helper()
	h.now = at
	res, err := h.rec.Run(h.t.Context())
	if err != nil {
		h.t.Fatalf("Run at %v: %v", at, err)
	}
	if res.Skipped != (wantGen == 0) || (wantGen > 0 && (res.Generation != wantGen || res.Rebased != (wantGen == 1))) {
		h.t.Fatalf("Run at %v = %+v, want generation %d", at, res, wantGen)
	}
	return res
}

func TestMaxBaseAgeWithOneKeptTag(t *testing.T) {
	start := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	h := newRebaseHarness(t, start, func(c *Config) { c.MaxBaseAge = 24 * time.Hour })
	for i := range 4 {
		h.rev++
		at := start.Add(time.Duration(i) * 7 * time.Hour)
		h.run(at, i+1)
		h.run(at.Add(time.Minute), 0) // prunes the parent tag, which the maintenance actor used
		if len(h.fake.tags) != 1 {
			t.Fatalf("%d tags left, want 1", len(h.fake.tags))
		}
	}
	h.rev++
	h.run(start.Add(24*time.Hour), 1)
}

func TestRebaseSchedule(t *testing.T) {
	// Sunday 03:00 in New York is 08:00 UTC.
	slot := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)
	h := newRebaseHarness(t, slot, func(c *Config) {
		c.RebaseSchedule, c.RebaseTimezone = "0 3 * * 0", "America/New_York"
		c.SkipWhenBusy, c.RunnerActorPrefix = true, "ci-runner-"
	})
	setBusy := func(busy bool) {
		delete(h.fake.actors, "ci-runner-1")
		if busy {
			h.fake.actors["ci-runner-1"] = &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-1"}}
		}
	}

	h.rev = 1
	h.run(slot.Add(-48*time.Hour), 1)
	h.rev = 2
	h.run(slot.Add(-time.Hour), 2)
	h.run(slot.Add(-time.Minute), 0) // unchanged revision, not due yet

	// Due with an unchanged revision, but the pool is busy: the slot stays due.
	setBusy(true)
	if res := h.run(slot, 0); !strings.Contains(res.SkipReason, "busy") {
		t.Fatalf("skip reason = %q", res.SkipReason)
	}
	setBusy(false)
	h.run(slot.Add(10*time.Minute), 1)
	h.run(slot.Add(15*time.Minute), 0)
	h.rev = 3
	h.run(slot.Add(20*time.Minute), 2)
	h.run(slot.Add(25*time.Minute), 0)
	h.run(slot.Add(7*24*time.Hour), 1)
}

func TestRebaseScheduleValidation(t *testing.T) {
	for _, tc := range []struct{ schedule, zone, want string }{
		{"", "", ""},
		{"0 3 * * 0", "", ""},
		{"0 3 * * 0", "Europe/London", ""},
		{"0 3 * *", "", "--rebase-schedule"},
		{"", "Mars/Olympus", "--rebase-timezone"},
	} {
		cfg := DefaultConfig()
		cfg.Revision = "abcdef0123456789"
		cfg.AllowInsecure = true
		cfg.RebaseSchedule, cfg.RebaseTimezone = tc.schedule, tc.zone
		_, err := New(cfg, nil, "http://unused", nil, nil)
		if (err == nil) != (tc.want == "") || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("New(%q, %q) = %v, want %q", tc.schedule, tc.zone, err, tc.want)
		}
	}
}
