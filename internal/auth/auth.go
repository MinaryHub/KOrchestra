package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// Guard enforces optional department-scoped Bearer token authentication.
// When no tokens are configured, Guard is disabled (local dev mode) and allows all requests.
type Guard struct {
	tokens map[string]string // deptCode (UPPER) -> secret token
}

// NewGuard creates a Guard from a map of deptCode -> token.
func NewGuard(tokens map[string]string) *Guard {
	norm := make(map[string]string, len(tokens))
	for k, v := range tokens {
		k = strings.ToUpper(strings.TrimSpace(k))
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			norm[k] = v
		}
	}
	return &Guard{tokens: norm}
}

// ParseTokenSpec parses "PM=secret1,DESIGN=secret2,ELEC=secret3" into a token map.
func ParseTokenSpec(spec string) (map[string]string, error) {
	out := make(map[string]string)
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return out, nil
	}
	for _, pair := range strings.Split(spec, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("invalid auth token entry %q (expected DEPT=token)", pair)
		}
		out[strings.ToUpper(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	return out, nil
}

// LoadTokenFile reads a JSON object {"PM": "...", "DESIGN": "..."} from disk.
func LoadTokenFile(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw map[string]string
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		out[strings.ToUpper(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	return out, nil
}

// GenerateDefaultTokens creates random 24-byte hex tokens for all standard departments.
func GenerateDefaultTokens() map[string]string {
	depts := []string{"PM", "DESIGN", "CAE", "ELEC", "PROG", "SIM", "DOCS"}
	out := make(map[string]string, len(depts))
	for _, d := range depts {
		buf := make([]byte, 16)
		_, _ = rand.Read(buf)
		out[d] = "ko_" + strings.ToLower(d) + "_" + hex.EncodeToString(buf)
	}
	return out
}

// Enabled reports whether token authentication is active.
func (g *Guard) Enabled() bool {
	return g != nil && len(g.tokens) > 0
}

// ExtractToken reads the token from Authorization: Bearer <tok> or ?token=<tok> (for SSE EventSource).
func ExtractToken(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if strings.HasPrefix(strings.ToLower(h), "bearer ") {
			return strings.TrimSpace(h[7:])
		}
	}
	if q := strings.TrimSpace(r.URL.Query().Get("token")); q != "" {
		return q
	}
	return ""
}

// Identify returns the department code associated with a request's token.
// When auth is disabled, it returns ("PM", true).
func (g *Guard) Identify(r *http.Request) (string, bool) {
	if !g.Enabled() {
		return "PM", true
	}
	tok := ExtractToken(r)
	if tok == "" {
		return "", false
	}
	for dept, expected := range g.tokens {
		if len(tok) == len(expected) && subtle.ConstantTimeCompare([]byte(tok), []byte(expected)) == 1 {
			return dept, true
		}
	}
	return "", false
}

// Authorize checks if the request is permitted for requiredDept (empty = any authenticated dept).
// "PM" acts as supervisor/admin scope across all departments.
// Returns (deptCode, httpStatus, errorMessage). httpStatus == 0 means authorized.
func (g *Guard) Authorize(r *http.Request, requiredDept string) (string, int, string) {
	if !g.Enabled() {
		if requiredDept != "" {
			return strings.ToUpper(requiredDept), 0, ""
		}
		return "PM", 0, ""
	}
	dept, ok := g.Identify(r)
	if !ok {
		return "", http.StatusUnauthorized, "missing or invalid Bearer token"
	}
	req := strings.ToUpper(strings.TrimSpace(requiredDept))
	if req != "" && dept != req && dept != "PM" {
		return dept, http.StatusForbidden, fmt.Sprintf("token for dept %s cannot access dept %s", dept, req)
	}
	return dept, 0, ""
}
