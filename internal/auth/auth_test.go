package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testSecret = "test-secret-that-is-at-least-32-bytes-long"
	testIss    = "ironwork"
	testAud    = "ironwork-api"
)

func newTestVerifier(t *testing.T) *Verifier {
	t.Helper()
	v, err := NewVerifier(testSecret, testIss, testAud)
	require.NoError(t, err)
	return v
}

func mint(t *testing.T, scopes []string, ttl time.Duration) string {
	t.Helper()
	tok, err := Issue(testSecret, testIss, testAud, "alice", scopes, ttl, time.Now())
	require.NoError(t, err)
	return tok
}

// call runs a request through Require(scope) and returns the status code.
func call(t *testing.T, v *Verifier, scope, authHeader string) int {
	t.Helper()
	h := v.Require(scope)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, ok := FromContext(r.Context())
		require.True(t, ok)
		assert.Equal(t, "alice", c.Subject)
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func TestValidTokenWithScopeIsAdmitted(t *testing.T) {
	v := newTestVerifier(t)
	tok := mint(t, []string{ScopeJobsRead, ScopeJobsWrite}, time.Hour)
	assert.Equal(t, http.StatusNoContent, call(t, v, ScopeJobsWrite, "Bearer "+tok))
}

func TestMissingTokenIs401(t *testing.T) {
	v := newTestVerifier(t)
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, ""))
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Basic dXNlcjpwYXNz"))
}

func TestInsufficientScopeIs403(t *testing.T) {
	v := newTestVerifier(t)
	tok := mint(t, []string{ScopeJobsRead}, time.Hour)
	assert.Equal(t, http.StatusForbidden, call(t, v, ScopeClusterAdmin, "Bearer "+tok))
}

func TestExpiredTokenIsRejected(t *testing.T) {
	v := newTestVerifier(t)
	tok, err := Issue(testSecret, testIss, testAud, "alice", []string{ScopeJobsRead}, time.Minute,
		time.Now().Add(-2*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+tok))
}

func TestWrongSecretIsRejected(t *testing.T) {
	v := newTestVerifier(t)
	tok, err := Issue("a-completely-different-secret-of-32-bytes!", testIss, testAud, "alice",
		[]string{ScopeJobsRead}, time.Hour, time.Now())
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+tok))
}

func TestWrongIssuerOrAudienceIsRejected(t *testing.T) {
	v := newTestVerifier(t)
	badIss, err := Issue(testSecret, "someone-else", testAud, "alice", []string{ScopeJobsRead}, time.Hour, time.Now())
	require.NoError(t, err)
	badAud, err := Issue(testSecret, testIss, "other-api", "alice", []string{ScopeJobsRead}, time.Hour, time.Now())
	require.NoError(t, err)

	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+badIss))
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+badAud))
}

func TestAlgNoneIsRejected(t *testing.T) {
	v := newTestVerifier(t)
	claims := Claims{Scope: ScopeJobsRead, RegisteredClaims: jwt.RegisteredClaims{
		Issuer: testIss, Subject: "alice", Audience: jwt.ClaimStrings{testAud},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+tok))
}

func TestTokenWithoutExpiryIsRejected(t *testing.T) {
	v := newTestVerifier(t)
	claims := Claims{Scope: ScopeJobsRead, RegisteredClaims: jwt.RegisteredClaims{
		Issuer: testIss, Subject: "alice", Audience: jwt.ClaimStrings{testAud},
	}}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(testSecret))
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, call(t, v, ScopeJobsRead, "Bearer "+tok))
}

func TestShortSecretIsRefused(t *testing.T) {
	_, err := NewVerifier("too-short", testIss, testAud)
	assert.Error(t, err)
}
