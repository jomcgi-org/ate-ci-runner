package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

type stubRuntime struct {
	spawned []string
	deleted []string
}

func (s *stubRuntime) ActiveSeed(context.Context) (substrate.SeedRef, error) {
	return substrate.SeedRef{TemplateName: "seed-gs-1"}, nil
}
func (s *stubRuntime) SpawnRunner(_ context.Context, name string, _ substrate.SeedRef, _ provider.Bootstrap) (substrate.SpawnResult, error) {
	s.spawned = append(s.spawned, name)
	return substrate.SpawnResult{UID: "uid-" + name, Duration: 100 * time.Millisecond}, nil
}
func (s *stubRuntime) DeleteRunner(_ context.Context, name, _ string) error {
	s.deleted = append(s.deleted, name)
	return nil
}
func (s *stubRuntime) ListActiveRunners(context.Context) (map[string]substrate.ActorInfo, []substrate.ActorInfo, int, error) {
	return map[string]substrate.ActorInfo{}, nil, 0, nil
}

func signReq(req *http.Request, secret, ts, deliveryID string, body []byte) {
	req.Header.Set("X-Timestamp", ts)
	req.Header.Set("X-Delivery-Id", deliveryID)
	req.Header.Set("X-Signature-256", ComputeSignature(secret, req.Method, req.URL.Path, ts, deliveryID, body))
}

func TestWebhookVersionedHMACReplayAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hmac-secret"), []byte("hmac-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	prov, err := New(Config{ListenAddr: ":0", SecretDir: dir}, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	rt := &stubRuntime{}
	ctrl := controller.New(controller.Config{
		MaxRunners:  1,
		ActorPrefix: "wh-",
	}, prov, rt, nil, nil)
	h := prov.Handler(ctrl)

	payload := []byte(`{"job_id":"job-1","command":["/usr/bin/env","true"]}`)
	nowTS := strconv.FormatInt(time.Now().Unix(), 10)

	// 1. Unauthenticated rejected with 401
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(payload)))
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}

	// 2. Valid v1 HMAC spawns runner (202)
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(payload))
	signReq(req, "hmac-key", nowTS, "delivery-1", payload)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		RunnerName string `json:"runner_name"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if resp.RunnerName == "" || len(rt.spawned) != 1 {
		t.Fatalf("expected spawned runner, resp=%+v spawned=%v", resp, rt.spawned)
	}

	// 3. Replay of same delivery ID rejected with 409 Conflict (H3)
	replayReq := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(payload))
	signReq(replayReq, "hmac-key", nowTS, "delivery-1", payload)
	rrReplay := httptest.NewRecorder()
	h.ServeHTTP(rrReplay, replayReq)
	if rrReplay.Code != http.StatusConflict {
		t.Fatalf("expected 409 on replay, got %d", rrReplay.Code)
	}

	// 4. Stale timestamp (>5m old) rejected with 401 (H3)
	staleTS := strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10)
	staleReq := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(payload))
	signReq(staleReq, "hmac-key", staleTS, "delivery-stale", payload)
	rrStale := httptest.NewRecorder()
	h.ServeHTTP(rrStale, staleReq)
	if rrStale.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on stale timestamp, got %d", rrStale.Code)
	}

	// 5. Oversized body returns 413 (H9)
	bigBody := bytes.Repeat([]byte("a"), maxJobBodyBytes+10)
	bigReq := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(bigBody))
	bigReq.Header.Set("Authorization", "Bearer secret-token")
	rrBig := httptest.NewRecorder()
	h.ServeHTTP(rrBig, bigReq)
	if rrBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on oversized body, got %d", rrBig.Code)
	}

	// 6. Second concurrent job hits maxRunners=1 -> 429 Too Many Requests
	req2 := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(payload))
	req2.Header.Set("Authorization", "Bearer secret-token")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 at capacity, got %d: %s", rr2.Code, rr2.Body.String())
	}

	// 7. Malformed JSON on /complete rejected with 400 (M8)
	badComp := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+resp.RunnerName+"/complete", bytes.NewBufferString("{bad"))
	badComp.Header.Set("Authorization", "Bearer secret-token")
	rrBad := httptest.NewRecorder()
	h.ServeHTTP(rrBad, badComp)
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on malformed complete JSON, got %d", rrBad.Code)
	}

	// 8. Valid complete deletes actor and frees capacity
	compReq := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+resp.RunnerName+"/complete", bytes.NewBufferString(`{"result":"succeeded"}`))
	compReq.Header.Set("Authorization", "Bearer secret-token")
	rr3 := httptest.NewRecorder()
	h.ServeHTTP(rr3, compReq)
	if rr3.Code != http.StatusOK {
		t.Fatalf("expected 200 on complete, got %d: %s", rr3.Code, rr3.Body.String())
	}
	if len(rt.deleted) != 1 || rt.deleted[0] != resp.RunnerName {
		t.Fatalf("expected actor %s deleted, got %v", resp.RunnerName, rt.deleted)
	}
}
