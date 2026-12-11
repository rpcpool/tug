package githubapp

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	block := &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}
	return string(pem.EncodeToMemory(block))
}

func loadTestCredentials(t *testing.T, raw string) (*Provider, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	return LoadCredentials(path)
}

func testProvider(t *testing.T) *Provider {
	t.Helper()
	p, err := loadTestCredentials(t, fmt.Sprintf(`{"app_id":"42","installation_id":89,"private_key":%q,"repositories":["Example/Repo","example/another"]}`, testKey(t)))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadCredentials(t *testing.T) {
	p := testProvider(t)
	if !p.Allows("EXAMPLE/repo") || p.Allows("other/repo") || p.Allows("Example/Repo.git") || p.Allows("example/../repo") {
		t.Fatal("GitHub App repository allowlist was not enforced")
	}

	key := testKey(t)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(p.key)
	if err != nil {
		t.Fatal(err)
	}
	encoded := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	if _, err := loadTestCredentials(t, fmt.Sprintf(`{"app_id":42,"installation_id":"89","private_key":%q,"repositories":["example/repo"]}`, encoded)); err != nil {
		t.Fatalf("load PKCS#8 credentials: %v", err)
	}
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"unknown key", fmt.Sprintf(`{"app_id":42,"installation_id":89,"private_key":%q,"repositories":["example/repo"],"host":"example.invalid"}`, key)},
		{"duplicate key", fmt.Sprintf(`{"app_id":42,"app_id":43,"installation_id":89,"private_key":%q,"repositories":["example/repo"]}`, key)},
		{"bad ID", fmt.Sprintf(`{"app_id":"sensitive-input","installation_id":89,"private_key":%q,"repositories":["example/repo"]}`, key)},
		{"wide repository", fmt.Sprintf(`{"app_id":42,"installation_id":89,"private_key":%q,"repositories":["example/*"]}`, key)},
		{"non-ASCII alias", fmt.Sprintf(`{"app_id":42,"installation_id":89,"private_key":%q,"repositories":["example/Key"]}`, key)},
		{"duplicate repository", fmt.Sprintf(`{"app_id":42,"installation_id":89,"private_key":%q,"repositories":["example/repo","EXAMPLE/repo"]}`, key)},
		{"invalid key", `{"app_id":42,"installation_id":89,"private_key":"sensitive-input","repositories":["example/repo"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := loadTestCredentials(t, tc.raw); err == nil || strings.Contains(err.Error(), "sensitive-input") || strings.Contains(err.Error(), "PRIVATE KEY") {
				t.Fatalf("expected a sanitized configuration error, got %v", err)
			}
		})
	}
}

func setTestAPI(t *testing.T, p *Provider, h http.HandlerFunc) {
	t.Helper()
	server := httptest.NewTLSServer(h)
	t.Cleanup(server.Close)
	p.baseURL = server.URL
	p.client.Transport = server.Client().Transport
}

func verifyJWT(t *testing.T, authorization string, key *rsa.PublicKey, now time.Time) {
	t.Helper()
	raw, ok := strings.CutPrefix(authorization, "Bearer ")
	segments := strings.Split(raw, ".")
	if !ok || len(segments) != 3 {
		t.Error("GitHub API did not get a bearer JWT")
		return
	}
	decode := base64.RawURLEncoding.DecodeString
	header, headerErr := decode(segments[0])
	payload, payloadErr := decode(segments[1])
	signature, signErr := decode(segments[2])
	digest := sha256.Sum256([]byte(strings.Join(segments[:2], ".")))
	if headerErr != nil || payloadErr != nil || signErr != nil ||
		string(header) != `{"alg":"RS256","typ":"JWT"}` ||
		rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil {
		t.Error("GitHub App JWT did not have a valid RS256 signature")
		return
	}
	var claims struct {
		Issuer  string `json:"iss"`
		Issued  int64  `json:"iat"`
		Expires int64  `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil ||
		claims.Issuer != "42" || claims.Issued != now.Add(-time.Minute).Unix() || claims.Expires != now.Add(5*time.Minute).Unix() {
		t.Errorf("unexpected GitHub App JWT claims: %+v", claims)
	}
}

func TestRepositoryScopeCacheAndRefresh(t *testing.T) {
	p := testProvider(t)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	issues := 0
	lookups := 0
	setTestAPI(t, p, func(w http.ResponseWriter, r *http.Request) {
		verifyJWT(t, r.Header.Get("Authorization"), &p.key.PublicKey, now)
		if r.Header.Get("Accept") != "application/vnd.github+json" {
			t.Error("missing GitHub API media type")
		}
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/installation"):
			lookups++
			if r.URL.Path != "/repos/example/repo/installation" && r.URL.Path != "/repos/example/another/installation" {
				t.Errorf("unexpected installation lookup %s", r.URL.Path)
			}
			io.WriteString(w, `{"id":89,"account":{"login":"Example"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/89/access_tokens":
			var request tokenRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Repositories) != 1 ||
				!reflect.DeepEqual(request.Permissions, map[string]string{"contents": "read"}) {
				t.Errorf("unexpected GitHub API repository or permission scope: %+v (%v)", request, err)
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			issues++
			w.WriteHeader(http.StatusCreated)
			if request.Repositories[0] == "another" {
				fmt.Fprintf(w, `{"token":"synthetic-%d","expires_at":%q}`, issues, now.Add(time.Hour).Format(time.RFC3339))
				return
			}
			fmt.Fprintf(w, `{"token":"synthetic-%d","expires_at":%q,"permissions":{"contents":"read","metadata":"read"},"repositories":[{"full_name":%q}]}`,
				issues, now.Add(time.Hour).Format(time.RFC3339), "example/"+request.Repositories[0])
		default:
			t.Errorf("unexpected GitHub API request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "invalid request", http.StatusBadRequest)
		}
	})

	checkToken := func(repo, expected string) {
		t.Helper()
		token, err := p.Token(t.Context(), repo)
		if token != expected || err != nil {
			t.Fatalf("token for %s did not match expected test value: %v", repo, err)
		}
	}
	checkToken("EXAMPLE/Repo", "synthetic-1")
	checkToken("example/repo", "synthetic-1")
	checkToken("example/another", "synthetic-2")
	now = now.Add(time.Hour - refreshBefore)
	checkToken("example/repo", "synthetic-3")

	if _, err := p.Token(t.Context(), "other/repo"); err == nil {
		t.Fatal("non-allowlisted repository got a token")
	}
	if lookups != 3 || issues != 3 {
		t.Fatalf("expected three scoped exchanges, got %d lookups and %d issuances", lookups, issues)
	}
}

func TestRejectsUnexpectedInstallationAndScope(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	key := testKey(t)
	for _, tc := range []struct {
		name     string
		lookup   string
		response string
		status   int
	}{
		{name: "different installation", lookup: `{"id":91,"account":{"login":"example"}}`},
		{name: "different owner", lookup: `{"id":89,"account":{"login":"other"}}`},
		{name: "source redirect", status: http.StatusMovedPermanently, response: "sensitive-response"},
		{name: "token API error", status: http.StatusForbidden, response: "sensitive-response"},
		{name: "broad permissions", response: `{"token":"sensitive-response","expires_at":"2026-01-01T00:59:00Z","permissions":{"contents":"write"},"repositories":[{"full_name":"example/repo"}]}`},
		{name: "broad repositories", response: `{"token":"sensitive-response","expires_at":"2026-01-01T00:59:00Z","permissions":{"contents":"read"},"repositories":[{"full_name":"example/repo"},{"full_name":"example/another"}]}`},
		{name: "expired token", response: `{"token":"sensitive-response","expires_at":"2025-12-31T23:59:00Z","permissions":{"contents":"read"},"repositories":[{"full_name":"example/repo"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := loadTestCredentials(t, fmt.Sprintf(`{"app_id":42,"installation_id":89,"private_key":%q,"repositories":["example/repo"]}`, key))
			if err != nil {
				t.Fatal(err)
			}
			p.now = func() time.Time { return now }
			setTestAPI(t, p, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == http.StatusMovedPermanently {
					if r.URL.Path == "/redirected" {
						t.Error("GitHub App request followed a redirect")
						http.Error(w, "followed redirect", http.StatusInternalServerError)
						return
					}
					http.Redirect(w, r, "/redirected", tc.status)
					return
				}
				if r.Method == http.MethodGet {
					if tc.lookup != "" {
						io.WriteString(w, tc.lookup)
					} else {
						io.WriteString(w, `{"id":89,"account":{"login":"example"}}`)
					}
					return
				}
				if tc.lookup != "" {
					t.Error("token requested after an installation mismatch")
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				} else {
					w.WriteHeader(http.StatusCreated)
				}
				io.WriteString(w, tc.response)
			})

			if token, err := p.Token(t.Context(), "example/repo"); token != "" || err == nil || strings.Contains(err.Error(), "sensitive-response") {
				t.Fatalf("expected token exchange to fail with a sanitized error, got %v", err)
			}
		})
	}
}

func TestAllowsCanceledWait(t *testing.T) {
	p := testProvider(t)
	repository := p.repositories["example/repo"]
	repository.gate <- struct{}{}
	defer func() { <-repository.gate }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Token(ctx, "example/repo"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled GitHub App token wait, got %v", err)
	}
}
