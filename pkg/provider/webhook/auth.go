package webhook

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	hmacFreshnessWindow = 5 * time.Minute
	maxReplayEntries    = 4096
)

// AuthResult is the outcome of Authenticator.Authorize.
type AuthResult int

// Authorization outcomes.
const (
	AuthOK AuthResult = iota
	AuthUnauthorized
	// AuthReplay means that the signature is valid but its X-Delivery-Id was used before.
	AuthReplay
)

// Authenticator checks requests against an Auth and rejects replayed HMAC deliveries.
type Authenticator struct {
	auth Auth
	now  func() time.Time

	mu      sync.Mutex
	seenIDs map[string]time.Time
}

// NewAuthenticator returns an Authenticator for auth. An empty Auth rejects every request.
func NewAuthenticator(auth Auth) *Authenticator {
	return &Authenticator{auth: auth, now: time.Now, seenIDs: make(map[string]time.Time)}
}

func (a *Authenticator) checkBearer(r *http.Request) bool {
	if a.auth.BearerToken == "" {
		return false
	}
	tok, ok := strings.CutPrefix(strings.TrimSpace(r.Header.Get("Authorization")), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(tok), []byte(a.auth.BearerToken)) == 1
}

type hmacHeaders struct{ signature, timestamp, deliveryID string }

// freshHMACHeaders returns the signing headers if they are complete and recent.
func (a *Authenticator) freshHMACHeaders(r *http.Request) (hmacHeaders, bool) {
	h := hmacHeaders{
		signature:  strings.TrimSpace(r.Header.Get("X-Signature-256")),
		timestamp:  strings.TrimSpace(r.Header.Get("X-Timestamp")),
		deliveryID: strings.TrimSpace(r.Header.Get("X-Delivery-Id")),
	}
	if a.auth.HMACSecret == "" || h.signature == "" || h.timestamp == "" || h.deliveryID == "" || len(h.deliveryID) > 128 {
		return h, false
	}
	ts, ok := parseTimestamp(h.timestamp)
	if !ok {
		return h, false
	}
	now := a.now()
	return h, now.Sub(ts) <= hmacFreshnessWindow && ts.Sub(now) <= hmacFreshnessWindow
}

// Precheck reports whether r can still pass Authorize. Call it before reading a body, so that
// a request without usable credentials costs nothing.
func (a *Authenticator) Precheck(r *http.Request) bool {
	if a.checkBearer(r) {
		return true
	}
	_, ok := a.freshHMACHeaders(r)
	return ok
}

// Authorize checks the bearer token or the v1 HMAC signature over the SHA-256 digest of the body.
func (a *Authenticator) Authorize(r *http.Request, bodySum [sha256.Size]byte) AuthResult {
	if a.checkBearer(r) {
		return AuthOK
	}
	h, ok := a.freshHMACHeaders(r)
	if !ok {
		return AuthUnauthorized
	}
	expected := computeSignature(a.auth.HMACSecret, r.Method, r.URL.Path, h.timestamp, h.deliveryID, bodySum)
	if subtle.ConstantTimeCompare([]byte(h.signature), []byte(expected)) != 1 {
		return AuthUnauthorized
	}
	if !a.recordDeliveryID(h.deliveryID, a.now()) {
		return AuthReplay
	}
	return AuthOK
}

func parseTimestamp(raw string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	if sec, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return time.Unix(sec, 0).UTC(), true
	}
	return time.Time{}, false
}

func (a *Authenticator) recordDeliveryID(id string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	cutoff := now.Add(-hmacFreshnessWindow)
	if len(a.seenIDs) >= maxReplayEntries {
		for k, seenAt := range a.seenIDs {
			if seenAt.Before(cutoff) {
				delete(a.seenIDs, k)
			}
		}
	}
	if seenAt, exists := a.seenIDs[id]; exists && !seenAt.Before(cutoff) {
		return false
	}
	a.seenIDs[id] = now
	return true
}
