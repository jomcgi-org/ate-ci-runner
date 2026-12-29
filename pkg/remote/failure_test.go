package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func (f *fakeRuntime) counts() (actors, starts, peak int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.actors), len(f.starts), f.peak
}

// TestLostStartResponseNeverRunsTwice loses the answer after the agent accepted the command.
func TestLostStartResponseNeverRunsTwice(t *testing.T) {
	for name, lost := range map[string]error{
		"bad gateway":      &substrate.HTTPStatusError{StatusCode: http.StatusBadGateway, Message: "upstream reset"},
		"unavailable":      &substrate.HTTPStatusError{StatusCode: http.StatusServiceUnavailable},
		"gateway timeout":  &substrate.HTTPStatusError{StatusCode: http.StatusGatewayTimeout},
		"connection reset": errors.New("read: connection reset by peer"),
		"EOF":              io.ErrUnexpectedEOF,
		"no exec_id":       errors.New("agent returned no exec_id"),
		"timeout":          context.DeadlineExceeded,
	} {
		for _, resume := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/resume=%v", name, resume), func(t *testing.T) {
				h := newHarness(t, nil)
				h.exec("s1", echo("1"))
				if resume {
					h.advance(5 * time.Minute)
					h.c.Reap(t.Context())
					h.waitState("s1", StateSuspended)
				}
				h.rt.take()
				h.rt.set(func() { h.rt.onStarted = func(context.Context) error { return lost } })
				frames := h.exec("s1", echo("deploy"))
				last := frames[len(frames)-1]
				if *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "may have run") || !strings.Contains(last.Error, lost.Error()) {
					t.Errorf("last = %+v", last)
				}
				if _, starts, _ := h.rt.counts(); starts != 2 {
					t.Errorf("the agent got %d commands, want the first one and one deploy", starts)
				}
				// The command may still run, so its actor must go, and no other one may start.
				if h.state("s1") != "" {
					t.Errorf("state = %q, want no session", h.state("s1"))
				}
				if resume {
					h.wantCalls("resume a1", "delete a1")
				} else {
					h.wantCalls("delete a1")
				}
				h.rt.set(func() { h.rt.onStarted = nil })
				if frames := h.exec("s1", echo("next")); *frames[len(frames)-1].Code != 0 {
					t.Errorf("the next command failed: %+v", frames)
				}
			})
		}
	}
}

func TestStartIsRepeatedOnlyWithProof(t *testing.T) {
	for _, tc := range []struct {
		err     error
		wantNew bool
	}{
		{fmt.Errorf("start exec: %w: dial tcp: connection refused", substrate.ErrNotAccepted), true},
		{&substrate.HTTPStatusError{StatusCode: http.StatusNotFound, Message: "no such actor"}, true},
		{&substrate.HTTPStatusError{StatusCode: http.StatusConflict, Message: "another exec is running"}, false},
		{&substrate.HTTPStatusError{StatusCode: http.StatusForbidden, Message: "not allowed"}, false},
	} {
		h := newHarness(t, nil)
		h.exec("s1", echo("1"))
		h.rt.set(func() { h.rt.startErrs = []error{tc.err} })
		frames := h.exec("s1", echo("2"))
		last := frames[len(frames)-1]
		if _, starts, _ := h.rt.counts(); (starts == 2) != tc.wantNew || (*last.Code == 0) != tc.wantNew {
			t.Errorf("%v: starts = %d, last = %+v", tc.err, starts, last)
		}
		if strings.Contains(last.Error, "may have run") {
			t.Errorf("%v: a refusal is reported as an unknown outcome: %s", tc.err, last.Error)
		}
	}
}

func TestFailedDeletionKeepsSlot(t *testing.T) {
	const active = `ate_ci_runner_actors_active{atespace="space",pool="pool",pool_namespace="ns",scale_set="remote"} `
	gone := &substrate.HTTPStatusError{StatusCode: http.StatusNotFound, Message: "gone"}
	fresh := echo("2")
	fresh.ForceFresh = true
	for name, tc := range map[string]struct {
		id        string
		meta      execapi.Meta
		startErrs []error
	}{
		"requested replacement":                      {"s1", fresh, nil},
		"replacement of a lost actor":                {"s1", echo("2"), []error{gone}},
		"suspension and deletion of an idle session": {"s2", echo("2"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
			h.exec("s1", echo("1"))
			h.rt.set(func() {
				h.rt.deleteErr = errors.New("control plane is down")
				h.rt.onSuspend = func(context.Context) error { return errors.New("checkpoint failed") }
				h.rt.startErrs = tc.startErrs
			})
			frames := h.exec(tc.id, tc.meta)
			if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "control plane is down") {
				t.Errorf("last = %+v", last)
			}
			// The old actor still holds the only slot, also after a sweep that fails again.
			for range 2 {
				resp := h.post(t.Context(), "s3", echo("3"))
				resp.Body.Close()
				if resp.StatusCode != http.StatusTooManyRequests {
					t.Errorf("exec with an undeleted actor = %d, want 429", resp.StatusCode)
				}
				if !strings.Contains(h.metrics(), active+"1\n") {
					t.Error("the undeleted actor is missing in the metrics")
				}
				h.c.Reap(t.Context())
			}
			h.rt.set(func() { h.rt.deleteErr, h.rt.onSuspend = nil, nil })
			h.c.Reap(t.Context())
			if !strings.Contains(h.metrics(), active+"0\n") {
				t.Error("the slot was not released")
			}
			if frames := h.exec("s3", echo("3")); *frames[len(frames)-1].Code != 0 {
				t.Errorf("frames = %+v", frames)
			}
			if actors, _, peak := h.rt.counts(); actors != 1 || peak != 1 {
				t.Errorf("actors = %d, peak = %d, want 1", actors, peak)
			}
		})
	}
}

func TestFailedVictimKeepsSuspendedSession(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.exec("s1", echo("1"))
	h.exec("s2", echo("2"))
	h.rt.set(func() {
		h.rt.deleteErr = errors.New("control plane is down")
		h.rt.onSuspend = func(context.Context) error { return errors.New("checkpoint failed") }
	})
	frames := h.exec("s1", echo("3"))
	if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra {
		t.Errorf("last = %+v", last)
	}
	if _, _, peak := h.rt.counts(); h.state("s1") != StateSuspended || peak != 1 {
		t.Errorf("state = %q, peak = %d", h.state("s1"), peak)
	}
	h.rt.set(func() { h.rt.deleteErr, h.rt.onSuspend = nil, nil })
	h.c.Reap(t.Context())
	h.rt.take()
	h.exec("s1", echo("4"))
	h.wantCalls("resume a1")
}

// slowHandler delays every log call, and does not synchronize goroutines.
type slowHandler struct{ slog.Handler }

func (slowHandler) Enabled(context.Context, slog.Level) bool { return true }
func (slowHandler) Handle(context.Context, slog.Record) error {
	time.Sleep(5 * time.Millisecond)
	return nil
}

// TestConcurrentSuspendAndRefresh is for the race detector: as soon as a session is suspended,
// a request with force_fresh replaces its actor. The slow logger gives the request time to do that
// before the suspending goroutine takes the lock again.
func TestConcurrentSuspendAndRefresh(t *testing.T) {
	h := newHarness(t, nil)
	h.c.logger = slog.New(slowHandler{slog.DiscardHandler})
	fresh := echo("x")
	fresh.ForceFresh = true
	for range 20 {
		h.exec("s1", echo("1"))
		h.advance(5 * time.Minute)
		suspending := make(chan struct{})
		h.rt.set(func() {
			h.rt.onSuspend = func(context.Context) error {
				close(suspending)
				time.Sleep(time.Millisecond) // lets the request reach the session
				return nil
			}
		})
		var wg sync.WaitGroup
		wg.Go(func() { h.c.Reap(context.Background()) })
		<-suspending
		wg.Go(func() { h.exec("s1", fresh) })
		wg.Wait()
	}
}

// TestShutdownWaitsForRequests stops the controller while a request is stuck in each kind of
// slow operation. No request may still own a session when the actors are deleted.
func TestShutdownWaitsForRequests(t *testing.T) {
	// block waits for the shutdown, and then takes a while to return.
	block := func(entered chan struct{}) func(context.Context) error {
		return func(ctx context.Context) error {
			close(entered)
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Second):
				t.Error("the shutdown did not end the operation")
			}
			time.Sleep(100 * time.Millisecond)
			return errors.New("interrupted")
		}
	}
	for name, start := range map[string]func(h *harness, entered chan struct{}){
		"start": func(h *harness, entered chan struct{}) {
			h.rt.set(func() { h.rt.onStarted = block(entered) })
			go func() { _, _ = http.DefaultClient.Do(h.request("s1", echo("1"))) }()
		},
		"suspend": func(h *harness, entered chan struct{}) {
			h.exec("s1", echo("1"))
			h.rt.set(func() { h.rt.onSuspend = block(entered) })
			go func() { _, _ = http.DefaultClient.Do(h.request("s2", echo("2"))) }()
		},
		"upload": func(h *harness, entered chan struct{}) {
			pr, pw := io.Pipe()
			h.t.Cleanup(func() { _ = pw.Close() })
			req := h.request("s1", echo("1"))
			head, _ := io.ReadAll(io.LimitReader(req.Body, 100))
			req.Body, req.ContentLength = pr, -1
			go func() { _, _ = http.DefaultClient.Do(req) }()
			go func() {
				_, _ = pw.Write(head)
				for len(h.c.uploads) == 0 {
					time.Sleep(time.Millisecond)
				}
				close(entered)
			}()
		},
		"stalled client": func(h *harness, entered chan struct{}) {
			var polls atomic.Int32
			chunk := []execapi.Chunk{{Stream: execapi.StreamOut, Data: bytes.Repeat([]byte("x"), 1<<20)}}
			h.rt.set(func() {
				h.rt.onPoll = func(context.Context, time.Duration) (substrate.ExecLogsResponse, error) {
					if polls.Add(1) == 1 {
						close(entered)
					}
					return substrate.ExecLogsResponse{Chunks: chunk}, nil
				}
			})
			resp := h.post(context.Background(), "s1", echo("1"))
			h.t.Cleanup(func() { resp.Body.Close() })
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(c *Config) { c.MaxActive, c.shutdownTimeout = 1, 20*time.Millisecond })
			h.srv.Close()
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			h.srv.URL = "http://" + lis.Addr().String()
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			served := make(chan error, 1)
			go func() { served <- h.c.serve(ctx, lis) }()
			entered := make(chan struct{})
			start(h, entered)
			<-entered
			if name == "stalled client" {
				time.Sleep(200 * time.Millisecond) // until the socket buffers are full
			}
			stop()
			select {
			case err := <-served:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("the shutdown hangs")
			}
			h.rt.take()
			if actors, _, _ := h.rt.counts(); actors != 0 || len(h.c.sessions) != 0 || len(h.c.deleting) != 0 {
				t.Errorf("actors = %d, sessions = %v, deleting = %v", actors, h.c.sessions, h.c.deleting)
			}
			if h.c.beginRequest() {
				t.Error("a request can start after the shutdown")
			}
			time.Sleep(150 * time.Millisecond)
			if calls := h.rt.take(); len(calls) != 0 {
				t.Errorf("a request still ran after the shutdown: %q", calls)
			}
		})
	}
}

// TestLogRecoveryHasOneDeadline checks that the time limit covers all retries together.
func TestLogRecoveryHasOneDeadline(t *testing.T) {
	const limit = 600 * time.Millisecond
	reset := errors.New("connection reset")
	run := func(t *testing.T, poll func(ctx context.Context, attempt int) (substrate.ExecLogsResponse, error)) (execapi.Frame, time.Duration, int) {
		h := newHarness(t, func(c *Config) { c.pollFailureTimeout = limit })
		attempts := 0
		var failedAt time.Time
		h.rt.onPoll = func(ctx context.Context, wait time.Duration) (substrate.ExecLogsResponse, error) {
			attempts++
			if attempts == 1 {
				failedAt = time.Now()
				return substrate.ExecLogsResponse{}, reset
			}
			if wait != 0 {
				t.Errorf("attempt %d waits %s for output", attempts, wait)
			}
			return poll(ctx, attempts)
		}
		frames := h.exec("s1", echo("1"))
		return frames[len(frames)-1], time.Since(failedAt), attempts
	}
	t.Run("retries without an answer", func(t *testing.T) {
		last, took, attempts := run(t, func(ctx context.Context, _ int) (substrate.ExecLogsResponse, error) {
			select {
			case <-ctx.Done():
				return substrate.ExecLogsResponse{}, ctx.Err()
			case <-time.After(20 * time.Second):
				return substrate.ExecLogsResponse{}, errors.New("no deadline")
			}
		})
		if *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "lost the session runner") || !strings.Contains(last.Error, reset.Error()) {
			t.Errorf("last = %+v", last)
		}
		if took > limit+2*time.Second || attempts != 2 {
			t.Errorf("gave up after %s and %d attempts, want %s", took, attempts, limit)
		}
	})
	t.Run("retries that fail at once", func(t *testing.T) {
		last, took, _ := run(t, func(context.Context, int) (substrate.ExecLogsResponse, error) {
			return substrate.ExecLogsResponse{}, reset
		})
		if *last.Code != execapi.ExitInfra || took > limit+2*time.Second {
			t.Errorf("last = %+v after %s", last, took)
		}
	})
	t.Run("recovers", func(t *testing.T) {
		last, _, _ := run(t, func(_ context.Context, attempt int) (substrate.ExecLogsResponse, error) {
			if attempt == 2 {
				return substrate.ExecLogsResponse{}, reset
			}
			return substrate.ExecLogsResponse{Done: true}, nil
		})
		if *last.Code != 0 {
			t.Errorf("last = %+v", last)
		}
	})
}
