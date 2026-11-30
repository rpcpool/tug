package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
	"github.com/rpcpool/triton/internal/webui"
)

func TestProjectRoleGatesDirectDeploymentRequests(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "policy.hcl")
	project := `{
  sources = ["git"]
  kinds = ["Job"]
  destination {
    region = "*"
    namespace = "default"
  }
  role "operator" { actions = ["view", "rollout"] }
  role_binding "operator" { groups = ["shop-team"] }
  public_read = true
}
`
	if err := os.WriteFile(path, []byte("project \"shop\" "+project+"project \"private\" "+strings.ReplaceAll(project, "shop-team", "private-team")), 0o600); err != nil {
		t.Fatal(err)
	}
	policy, err := spec.LoadProjects(path)
	if err != nil {
		t.Fatal(err)
	}
	apps := reconciler.NewStaticAppProvider(
		spec.Application{Name: "shop-web", Project: "shop", Source: spec.Source{RepoURL: "git"}},
		spec.Application{Name: "private-web", Project: "private", Source: spec.Source{RepoURL: "git"}},
	)
	st := store.NewMemoryStore()
	for _, status := range []store.ApplicationStatus{
		{Namespace: "default", Application: "shop-web", Project: "shop", PendingSync: &store.SyncOperation{
			Actor: "user@example.test", Authorization: &store.OperationAuthorization{Subject: "secret-subject", Groups: []string{"secret-group"}},
		}},
		{Namespace: "default", Application: "private-web", Project: "private"},
	} {
		if err := st.PutStatus(ctx, status); err != nil {
			t.Fatal(err)
		}
	}
	auth, login := newDeploymentTestOIDC(t, []string{"shop-team"})
	rec := &reconciler.ApplicationReconciler{Apps: apps, Projects: policy, Store: st}
	audit := store.NewMemoryAuditStore()
	deploy := &deploymentHTTP{rec: rec, audit: audit}
	deploy.enqueue = func(key operator.Key) {
		if key.Name != "shop-web" {
			t.Errorf("queued unexpected application %q", key.Name)
		}
	}
	deploy.configureAccess(true)
	handler := deploy.withCatalog(statusHTTPHandler(nil, st, auth, deploy))
	cookie := login(handler)
	req := httptest.NewRequest(http.MethodGet, "/applications", nil)
	req.AddCookie(cookie)
	csrf := auth.CSRFToken(req)
	if csrf == "" {
		t.Fatal("expected a session token")
	}
	request := func(method, path string, form url.Values) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		r.AddCookie(cookie)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	for _, test := range []struct {
		name, action string
		status       int
	}{
		{"shop-web", "sync", http.StatusNotFound},
		{"shop-web", "rollback", http.StatusNotFound},
		{"shop-web", "track", http.StatusNotFound},
		{"shop-web", "retain", http.StatusNotFound},
		{"shop-web", "delete", http.StatusNotFound},
		{"private-web", "pause", http.StatusNotFound},
		{"shop-web", "pause", http.StatusSeeOther},
	} {
		form := url.Values{"namespace": {"default"}, "name": {test.name}, "action": {test.action}, "csrf_token": {csrf}}
		if w := request(http.MethodPost, "/application/operation", form); w.Code != test.status {
			t.Errorf("%s %s returned %d, want %d: %s", test.action, test.name, w.Code, test.status, w.Body)
		}
	}
	for _, endpoint := range []string{"/application/plan?namespace=default&name=shop-web", "/application/plan?namespace=default&name=shop-web&action=rollback"} {
		if w := request(http.MethodGet, endpoint, nil); w.Code != http.StatusNotFound {
			t.Errorf("ungranted plan returned %d: %s", w.Code, w.Body)
		}
	}
	if w := request(http.MethodGet, "/audit", nil); w.Code != http.StatusForbidden {
		t.Errorf("ungranted audit returned %d: %s", w.Code, w.Body)
	}
	if w := request(http.MethodGet, "/api/v1/applications", nil); w.Code != http.StatusOK ||
		!strings.Contains(w.Body.String(), "shop-web") || strings.Contains(w.Body.String(), "private-web") ||
		strings.Contains(w.Body.String(), "secret-subject") || strings.Contains(w.Body.String(), "secret-group") {
		t.Fatalf("unexpected project status response %d: %s", w.Code, w.Body)
	}
	events, err := audit.ListAudit(ctx, time.Time{}, 30, nil)
	if err != nil || len(events) == 0 || events[0].Actor != "verified-subject" {
		t.Fatalf("expected OIDC subject in audit events: %+v %v", events, err)
	}
}

func newDeploymentTestOIDC(t *testing.T, groups []string) (*webui.OIDC, func(http.Handler) *http.Cookie) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make(chan string, 1)
	var issuer *httptest.Server
	issuer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var response any
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			response = map[string]any{
				"issuer": issuer.URL, "jwks_uri": issuer.URL + "/jwks", "authorization_endpoint": issuer.URL + "/authorize",
				"token_endpoint": issuer.URL + "/token", "id_token_signing_alg_values_supported": []string{"RS256"},
			}
		case "/jwks":
			response = map[string]any{"keys": []map[string]string{{
				"kty": "RSA", "alg": "RS256", "kid": "test", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": "AQAB",
			}}}
		case "/token":
			claims, _ := json.Marshal(map[string]any{
				"iss": issuer.URL, "aud": "tug", "sub": "verified-subject", "nonce": <-nonce,
				"exp": time.Now().Add(time.Hour).Unix(), "groups": groups,
			})
			header := []byte(`{"alg":"RS256","kid":"test"}`)
			signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(claims)
			digest := sha256.Sum256([]byte(signingInput))
			signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
			if err != nil {
				t.Error(err)
				http.Error(w, "token signing failed", http.StatusInternalServerError)
				return
			}
			response = map[string]string{"access_token": "test-token", "token_type": "Bearer",
				"id_token": signingInput + "." + base64.RawURLEncoding.EncodeToString(signature)}
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	t.Cleanup(issuer.Close)
	auth, err := webui.NewOIDC(t.Context(), webui.OIDCConfig{
		IssuerURL: issuer.URL, BaseURL: "http://localhost", ClientID: "tug", ClientSecret: "test-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	return auth, func(handler http.Handler) *http.Cookie {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/auth/login", nil))
		redirect, err := w.Result().Location()
		if err != nil || len(w.Result().Cookies()) != 1 {
			t.Fatalf("login failed: %d %s", w.Code, w.Body)
		}
		loginCookie := w.Result().Cookies()[0]
		nonce <- redirect.Query().Get("nonce")
		r := httptest.NewRequest(http.MethodGet, "/auth/callback?code=test-code&state="+url.QueryEscape(redirect.Query().Get("state")), nil)
		r.AddCookie(loginCookie)
		w = httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		for _, cookie := range w.Result().Cookies() {
			if cookie.MaxAge > 0 && cookie.Name != loginCookie.Name {
				return cookie
			}
		}
		t.Fatalf("callback failed: %d %s", w.Code, w.Body)
		return nil
	}
}
