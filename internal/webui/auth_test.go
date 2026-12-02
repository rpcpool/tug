package webui

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/store"
	"golang.org/x/oauth2"
)

func TestOIDCBrowserSession(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name                string
		modify              func(map[string]any)
		tamper              bool
		status              int
		offersProfile       bool
		explicitScopes      []string
		wantName, wantEmail string
	}{
		{name: "default with profile", status: http.StatusSeeOther, offersProfile: true,
			modify: func(claims map[string]any) {
				claims["name"] = " Alice <Example> "
				claims["preferred_username"] = "alice"
			},
			wantName: "Alice <Example>", wantEmail: "member@example.org"},
		{name: "explicit scopes", status: http.StatusSeeOther, offersProfile: true, explicitScopes: []string{"email"},
			wantName: "member@example.org"},
		{name: "preferred username", status: http.StatusSeeOther, offersProfile: true,
			modify:   func(claims map[string]any) { claims["name"] = " "; claims["preferred_username"] = "alice" },
			wantName: "alice", wantEmail: "member@example.org"},
		{name: "provider without profile", status: http.StatusSeeOther, wantName: "member@example.org"},
		{name: "unverified email", status: http.StatusSeeOther,
			modify: func(claims map[string]any) { claims["email_verified"] = false }, wantName: "Signed-in account"},
		{name: "wrong nonce", modify: func(claims map[string]any) { claims["nonce"] = "wrong" }, status: http.StatusUnauthorized},
		{name: "wrong audience", modify: func(claims map[string]any) { claims["aud"] = "different" }, status: http.StatusUnauthorized},
		{name: "expired token", modify: func(claims map[string]any) { claims["exp"] = time.Now().Add(-time.Minute).Unix() }, status: http.StatusUnauthorized},
		{name: "invalid signature", tamper: true, status: http.StatusUnauthorized},
		{name: "wrong authorized party", modify: func(claims map[string]any) {
			claims["aud"] = []string{"tug", "different"}
			claims["azp"] = "different"
		}, status: http.StatusUnauthorized},
		{name: "wrong group", modify: func(claims map[string]any) { claims["groups"] = []string{"guests"} }, status: http.StatusForbidden},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			codes := make(chan url.Values, 1)
			var provider *httptest.Server
			provider = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/.well-known/openid-configuration":
					metadata := map[string]any{
						"issuer": provider.URL, "jwks_uri": provider.URL + "/jwks",
						"authorization_endpoint": provider.URL + "/authorize", "token_endpoint": provider.URL + "/token",
						"id_token_signing_alg_values_supported": []string{"RS256"},
					}
					if tc.offersProfile {
						metadata["scopes_supported"] = []string{"openid", "email", "groups", "profile"}
					}
					writeOIDCJSON(w, metadata)
				case "/jwks":
					writeOIDCJSON(w, map[string]any{"keys": []map[string]string{{
						"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "test",
						"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": "AQAB",
					}}})
				case "/token":
					var authorize url.Values
					select {
					case authorize = <-codes:
					default:
						t.Error("unexpected token exchange")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					_ = r.ParseForm()
					id, secret, _ := r.BasicAuth()
					if id != "tug" || secret != "secret" || r.Form.Get("code") != "example-code" ||
						r.Form.Get("redirect_uri") != "https://tug.example.org/auth/callback" ||
						oauth2.S256ChallengeFromVerifier(r.Form.Get("code_verifier")) != authorize.Get("code_challenge") {
						t.Error("token request did not use the expected client, callback, code, and PKCE verifier")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					now := time.Now()
					claims := map[string]any{
						"iss": provider.URL, "sub": "stable-subject", "aud": "tug", "nonce": authorize.Get("nonce"),
						"iat": now.Unix(), "exp": now.Add(2 * time.Hour).Unix(),
						"email": "member@example.org", "email_verified": true, "groups": []string{"operators"},
					}
					if tc.modify != nil {
						tc.modify(claims)
					}
					idToken := signOIDCTestToken(t, key, claims)
					if tc.tamper {
						i := strings.LastIndexByte(idToken, '.') + 1
						replacement := "A"
						if idToken[i] == 'A' {
							replacement = "B"
						}
						idToken = idToken[:i] + replacement + idToken[i+1:]
					}
					writeOIDCJSON(w, map[string]any{
						"access_token": "access-token", "token_type": "Bearer",
						"id_token": idToken,
					})
				default:
					http.NotFound(w, r)
				}
			}))
			defer provider.Close()

			cfg := OIDCConfig{
				IssuerURL: provider.URL, BaseURL: "https://tug.example.org",
				ClientID: "tug", ClientSecret: "secret", AllowedGroups: []string{"operators"},
				Scopes: tc.explicitScopes,
			}
			discoveryCtx, cancelDiscovery := context.WithCancel(t.Context())
			auth, err := NewOIDC(discoveryCtx, cfg)
			cancelDiscovery()
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			auth.Register(mux)
			dashboard := &dashboard{status: store.NewMemoryStore(), auth: auth}
			mux.Handle("GET /applications", auth.Protect(http.HandlerFunc(dashboard.serve)))
			mux.Handle("GET /{$}", auth.Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, auth.Identity(r))
			})))
			mux.Handle("GET /api", auth.ProtectAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !slices.Equal(auth.Groups(r), []string{"operators"}) {
					t.Error("verified groups missing from OIDC session")
				}
				w.WriteHeader(http.StatusNoContent)
			})))
			mux.Handle("GET /subject", auth.ProtectAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, auth.Subject(r))
			})))

			w := oidcRequest(mux, http.MethodGet, "/api", nil, "", nil)
			if w.Code != http.StatusUnauthorized || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("unauthenticated API response: %d %v", w.Code, w.Header())
			}
			w = oidcRequest(mux, http.MethodGet, "/", nil, "", map[string]string{"HX-Request": "true"})
			if w.Code != http.StatusOK || w.Header().Get("HX-Redirect") != loginPath {
				t.Fatalf("unauthenticated HTMX response: %d %v", w.Code, w.Header())
			}
			w = oidcRequest(mux, http.MethodGet, "/", nil, "", nil)
			if w.Code != http.StatusSeeOther || w.Header().Get("Location") != loginPath {
				t.Fatalf("unauthenticated page response: %d %v", w.Code, w.Header())
			}

			w = oidcRequest(mux, http.MethodGet, loginPath, nil, "", nil)
			location, err := w.Result().Location()
			if err != nil || w.Code != http.StatusSeeOther {
				t.Fatalf("login response: %d %s", w.Code, w.Body)
			}
			authorize := location.Query()
			wantScopes := []string{"openid", "email", "groups"}
			if tc.explicitScopes != nil {
				wantScopes = append([]string{"openid"}, tc.explicitScopes...)
			} else if tc.offersProfile {
				wantScopes = append(wantScopes, "profile")
			}
			if authorize.Get("code_challenge_method") != "S256" ||
				authorize.Get("state") == "" || authorize.Get("nonce") == "" || !slices.Equal(strings.Fields(authorize.Get("scope")), wantScopes) {
				t.Fatalf("authorization request: %v", location)
			}
			login := findOIDCCookie(t, w, "__Host-tug_oidc_login")
			if login.MaxAge != int(loginLifetime/time.Second) {
				t.Fatalf("login cookie expiry: %d", login.MaxAge)
			}

			w = oidcRequest(mux, http.MethodGet, callbackPath+"?state=wrong&code=example-code", login, "", nil)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("wrong state response: %d %s", w.Code, w.Body)
			}
			callback := callbackPath + "?state=" + url.QueryEscape(authorize.Get("state")) + "&code=example-code"
			w = oidcRequest(mux, http.MethodGet, callback, nil, "", nil)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("callback without login cookie: %d %s", w.Code, w.Body)
			}
			codes <- authorize
			w = oidcRequest(mux, http.MethodGet, callback, login, "", nil)
			if w.Code != tc.status {
				t.Fatalf("callback response: got %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			replay := oidcRequest(mux, http.MethodGet, callback, login, "", nil)
			if replay.Code != http.StatusBadRequest {
				t.Fatalf("callback replay response: %d", replay.Code)
			}
			if tc.status != http.StatusSeeOther {
				return
			}

			session := findOIDCCookie(t, w, "__Host-tug_oidc_session")
			if session.MaxAge <= 0 || session.MaxAge > int(sessionLifetime/time.Second) {
				t.Fatalf("session cookie expiry: %d", session.MaxAge)
			}
			page := oidcRequest(mux, http.MethodGet, "/", session, "", nil)
			wantIdentity := "member@example.org"
			if tc.wantName == "Signed-in account" {
				wantIdentity = "stable-subject"
			}
			if page.Code != http.StatusOK || page.Body.String() != wantIdentity {
				t.Fatalf("signed-in page: %d %s", page.Code, page.Body)
			}
			page = oidcRequest(mux, http.MethodGet, "/applications", session, "", nil)
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.AddCookie(session)
			csrf := auth.CSRFToken(req)
			body := page.Body.String()
			if page.Code != http.StatusOK || !strings.Contains(body, `popovertarget="account-panel"`) ||
				!strings.Contains(body, `id="account-name">`+html.EscapeString(tc.wantName)+`</strong>`) ||
				!strings.Contains(body, `method="post" action="/auth/logout"`) || csrf == "" ||
				!strings.Contains(body, `name="csrf_token" value="`+csrf+`"`) || strings.Contains(body, "stable-subject") ||
				strings.Contains(body, "<p>member@example.org</p>") != (tc.wantEmail != "") {
				t.Fatalf("account menu: %d %s", page.Code, body)
			}
			if tc.wantName == "Signed-in account" && strings.Contains(body, "member@example.org") {
				t.Fatal("account menu displayed unverified email")
			}
			subject := oidcRequest(mux, http.MethodGet, "/subject", session, "", nil)
			if subject.Code != http.StatusOK || subject.Body.String() != "stable-subject" {
				t.Fatalf("signed-in subject: %d %s", subject.Code, subject.Body)
			}
			api := oidcRequest(mux, http.MethodGet, "/api", session, "", nil)
			if api.Code != http.StatusNoContent {
				t.Fatalf("signed-in API response: %d", api.Code)
			}

			formHeaders := map[string]string{"Content-Type": "application/x-www-form-urlencoded"}
			w = oidcRequest(mux, http.MethodGet, logoutPath, session, "", nil)
			if w.Code != http.StatusMethodNotAllowed {
				t.Fatalf("GET logout response: %d", w.Code)
			}
			w = oidcRequest(mux, http.MethodPost, logoutPath, session, "csrf_token=bad", formHeaders)
			if w.Code != http.StatusForbidden {
				t.Fatalf("invalid logout response: %d", w.Code)
			}
			w = oidcRequest(mux, http.MethodPost, logoutPath+"?csrf_token="+url.QueryEscape(csrf), session, "", formHeaders)
			if w.Code != http.StatusForbidden {
				t.Fatalf("logout with token in URL instead of form: %d", w.Code)
			}
			form := url.Values{"csrf_token": {csrf}}
			w = oidcRequest(mux, http.MethodPost, logoutPath, session, form.Encode(), formHeaders)
			if w.Code != http.StatusSeeOther || w.Header().Get("Location") != signedOutPath {
				t.Fatalf("logout response: %d %v", w.Code, w.Header())
			}
			api = oidcRequest(mux, http.MethodGet, "/api", session, "", nil)
			if api.Code != http.StatusUnauthorized {
				t.Fatalf("session still usable after logout: %d", api.Code)
			}
		})
	}
}

func TestOIDCRejectsInsecurePublicOrigin(t *testing.T) {
	for _, origin := range []string{"http://tug.example.org", "https://tug.example.org/base", "https://user:pass@tug.example.org", "https://tug.example.org?query=1"} {
		_, err := NewOIDC(t.Context(), OIDCConfig{BaseURL: origin})
		if err == nil || !strings.Contains(err.Error(), "base URL") {
			t.Fatalf("expected invalid public origin %q, got %v", origin, err)
		}
	}
}

func writeOIDCJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func signOIDCTestToken(t *testing.T, key *rsa.PrivateKey, claims map[string]any) string {
	t.Helper()
	encodedClaims, err := json.Marshal(claims)
	if err != nil {
		t.Error(err)
		return ""
	}
	header := []byte(`{"alg":"RS256","kid":"test"}`)
	signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(encodedClaims)
	digest := sha256.Sum256([]byte(signingInput))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Error(err)
		return ""
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func oidcRequest(mux http.Handler, method, path string, cookie *http.Cookie, form string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(form))
	if cookie != nil {
		r.AddCookie(cookie)
	}
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

func findOIDCCookie(t *testing.T, w *httptest.ResponseRecorder, name string) *http.Cookie {
	t.Helper()
	for _, c := range w.Result().Cookies() {
		if c.Name == name {
			if !c.HttpOnly || !c.Secure || c.Domain != "" || c.SameSite != http.SameSiteLaxMode || c.Path != "/" {
				t.Fatalf("insecure cookie: %+v", c)
			}
			return c
		}
	}
	t.Fatalf("cookie %s not found", name)
	return nil
}
