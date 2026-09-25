// Package auth authenticates REST callers at the gateway with JSON Web Tokens.
// Tokens are HS256-signed with a shared secret; verification pins the
// algorithm (rejecting "none" and algorithm-confusion attempts) and requires a
// matching issuer and audience plus an unexpired "exp". Authorization is
// scope-based: each protected route names the scope a token must carry.
//
// Service-to-service traffic is secured separately by mutual TLS; this package
// only guards the public REST edge.
package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Scopes a token may carry.
const (
	ScopeJobsRead  = "jobs:read"
	ScopeJobsWrite = "jobs:write"
	// ScopeClusterAdmin guards fault-injection controls (partition/heal).
	ScopeClusterAdmin = "cluster:admin"
)

// minSecretLen is the smallest HS256 secret accepted (256 bits).
const minSecretLen = 32

// leeway tolerates small clock skew between issuer and gateway.
const leeway = 30 * time.Second

// Claims is the token payload: registered claims plus space-separated scopes
// (the OAuth 2.0 "scope" convention).
type Claims struct {
	Scope string `json:"scope"`
	jwt.RegisteredClaims
}

// HasScope reports whether the token grants scope.
func (c *Claims) HasScope(scope string) bool {
	for _, s := range strings.Fields(c.Scope) {
		if s == scope {
			return true
		}
	}
	return false
}

// Verifier validates bearer tokens.
type Verifier struct {
	secret   []byte
	issuer   string
	audience string
	now      func() time.Time
}

// NewVerifier builds a verifier. The secret must be at least 32 bytes.
func NewVerifier(secret, issuer, audience string) (*Verifier, error) {
	if len(secret) < minSecretLen {
		return nil, fmt.Errorf("auth: JWT secret must be at least %d bytes (IRONWORK_JWT_SECRET)", minSecretLen)
	}
	if issuer == "" || audience == "" {
		return nil, errors.New("auth: issuer and audience are required")
	}
	return &Verifier{secret: []byte(secret), issuer: issuer, audience: audience, now: time.Now}, nil
}

// Verify parses and validates a raw token string.
func (v *Verifier) Verify(raw string) (*Claims, error) {
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(v.issuer),
		jwt.WithAudience(v.audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(leeway),
		jwt.WithTimeFunc(v.now),
	)
	claims := &Claims{}
	if _, err := parser.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) {
		return v.secret, nil
	}); err != nil {
		return nil, err
	}
	if claims.Subject == "" {
		return nil, errors.New("token has no subject")
	}
	return claims, nil
}

// Issue mints a token. Used by the dev token CLI and tests; production tokens
// would come from an identity provider sharing the same secret or key.
func Issue(secret, issuer, audience, subject string, scopes []string, ttl time.Duration, now time.Time) (string, error) {
	if len(secret) < minSecretLen {
		return "", fmt.Errorf("auth: JWT secret must be at least %d bytes", minSecretLen)
	}
	claims := Claims{
		Scope: strings.Join(scopes, " "),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   subject,
			Audience:  jwt.ClaimStrings{audience},
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
}

type ctxKey struct{}

// FromContext returns the authenticated caller's claims, if any.
func FromContext(ctx context.Context) (*Claims, bool) {
	c, ok := ctx.Value(ctxKey{}).(*Claims)
	return c, ok
}

// Require returns middleware that admits only requests bearing a valid token
// with the given scope: 401 for a missing or invalid token, 403 for a valid
// token lacking the scope.
func (v *Verifier) Require(scope string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, ok := bearerToken(r)
			if !ok {
				deny(w, http.StatusUnauthorized, `Bearer realm="ironwork"`,
					"missing bearer token (send Authorization: Bearer <jwt>)")
				return
			}
			claims, err := v.Verify(raw)
			if err != nil {
				deny(w, http.StatusUnauthorized, `Bearer realm="ironwork", error="invalid_token"`,
					"invalid token: "+err.Error())
				return
			}
			if !claims.HasScope(scope) {
				deny(w, http.StatusForbidden,
					fmt.Sprintf(`Bearer realm="ironwork", error="insufficient_scope", scope=%q`, scope),
					"token lacks required scope "+scope)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, claims)))
		})
	}
}

func bearerToken(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	scheme, token, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		return "", false
	}
	return strings.TrimSpace(token), true
}

func deny(w http.ResponseWriter, code int, challenge, msg string) {
	w.Header().Set("WWW-Authenticate", challenge)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
