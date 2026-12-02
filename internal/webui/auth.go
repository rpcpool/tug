package webui

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	loginPath     = "/auth/login"
	callbackPath  = "/auth/callback"
	logoutPath    = "/auth/logout"
	signedOutPath = "/auth/signed-out"

	loginLifetime    = 10 * time.Minute
	sessionLifetime  = time.Hour
	maxPendingLogins = 1024
	maxSessions      = 4096
)

// OIDCConfig describes the provider, client, and public origin of the web UI.
type OIDCConfig struct {
	IssuerURL     string
	ClientID      string
	ClientSecret  string
	BaseURL       string
	AllowedGroups []string
	Scopes        []string
	RequestGroups bool
}

type pendingLogin struct {
	state, nonce, verifier string
	expires                time.Time
}

type session struct {
	subject        string
	identity, csrf string
	name, email    string
	groups         []string
	expires        time.Time
}

// OIDC manages browser login and in-memory sessions for a single controller.
type OIDC struct {
	oauth      oauth2.Config
	verifier   *oidc.IDTokenVerifier
	httpClient *http.Client
	secure     bool
	groups     []string

	mu       sync.Mutex
	pending  map[string]pendingLogin
	sessions map[string]session
}

// NewOIDC discovers the provider and validates the public callback origin.
func NewOIDC(ctx context.Context, cfg OIDCConfig) (*OIDC, error) {
	baseURL, err := parseOIDCURL(cfg.BaseURL)
	if err != nil || (baseURL.Path != "" && baseURL.Path != "/") || baseURL.RawQuery != "" || baseURL.ForceQuery {
		return nil, errors.New("OIDC base URL must be an HTTPS origin or a loopback HTTP origin")
	}
	issuer, err := parseOIDCURL(cfg.IssuerURL)
	if err != nil || issuer.RawQuery != "" || issuer.ForceQuery {
		return nil, errors.New("OIDC issuer URL must use HTTPS or loopback HTTP")
	}
	if strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, errors.New("OIDC client ID and client secret are required")
	}

	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), cfg.IssuerURL)
	if err != nil {
		return nil, fmt.Errorf("OIDC discovery: %w", err)
	}
	var metadata struct {
		JWKSURL         string   `json:"jwks_uri"`
		ScopesSupported []string `json:"scopes_supported"`
	}
	if err := provider.Claims(&metadata); err != nil {
		return nil, fmt.Errorf("OIDC provider metadata: %w", err)
	}
	endpoint := provider.Endpoint()
	for name, rawURL := range map[string]string{
		"authorization endpoint": endpoint.AuthURL,
		"token endpoint":         endpoint.TokenURL,
		"JWKS URI":               metadata.JWKSURL,
	} {
		target, err := parseOIDCURL(rawURL)
		if err != nil || issuer.Scheme == "https" && target.Scheme != "https" {
			return nil, fmt.Errorf("invalid OIDC %s", name)
		}
	}
	scopes := slices.Clone(cfg.Scopes)
	if scopes == nil {
		scopes = []string{oidc.ScopeOpenID, "email"}
		if cfg.RequestGroups || len(cfg.AllowedGroups) > 0 {
			scopes = append(scopes, "groups")
		}
		if slices.Contains(metadata.ScopesSupported, "profile") {
			scopes = append(scopes, "profile")
		}
	} else if !slices.Contains(scopes, oidc.ScopeOpenID) {
		scopes = append([]string{oidc.ScopeOpenID}, scopes...)
	}
	baseURL.Path = callbackPath
	baseURL.RawPath = ""
	return &OIDC{
		oauth: oauth2.Config{
			ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret,
			RedirectURL: baseURL.String(), Endpoint: endpoint, Scopes: scopes,
		},
		verifier:   provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
		httpClient: client,
		secure:     baseURL.Scheme == "https",
		groups:     slices.Clone(cfg.AllowedGroups),
		pending:    make(map[string]pendingLogin),
		sessions:   make(map[string]session),
	}, nil
}

func parseOIDCURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("invalid OIDC URL")
	}
	if u.Scheme == "https" {
		return u, nil
	}
	if u.Scheme == "http" {
		addr, _ := netip.ParseAddr(u.Hostname())
		if strings.EqualFold(u.Hostname(), "localhost") || addr.IsLoopback() {
			return u, nil
		}
	}
	return nil, errors.New("OIDC URL must use HTTPS or loopback HTTP")
}

// Register adds the sign-in, callback, and local sign-out endpoints.
func (o *OIDC) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET "+loginPath, o.login)
	mux.HandleFunc("GET "+callbackPath, o.callback)
	mux.HandleFunc("POST "+logoutPath, o.logout)
	mux.HandleFunc("GET "+signedOutPath, signedOut)
}

// Protect requires a valid browser session and redirects to sign-in as needed.
func (o *OIDC) Protect(next http.Handler) http.Handler {
	return o.protect(next, false)
}

// ProtectAPI requires a valid browser session and returns 401 when it is absent.
func (o *OIDC) ProtectAPI(next http.Handler) http.Handler {
	return o.protect(next, true)
}

func (o *OIDC) protect(next http.Handler, isAPI bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if _, _, ok := o.session(r); ok {
			next.ServeHTTP(w, r)
			return
		}
		if isAPI {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprintln(w, `{"error":"authentication required"}`)
			return
		}
		if r.Header.Get("HX-Request") == "true" {
			w.Header().Set("HX-Redirect", loginPath)
			return
		}
		http.Redirect(w, r, loginPath, http.StatusSeeOther)
	})
}

// Identity returns the signed-in user's verified email or OIDC subject.
func (o *OIDC) Identity(r *http.Request) string {
	_, s, _ := o.session(r)
	return s.identity
}

// Subject returns the verified, stable OIDC subject for the signed-in user.
func (o *OIDC) Subject(r *http.Request) string {
	_, s, _ := o.session(r)
	return s.subject
}

// Groups returns the verified group claims for the signed-in browser session.
func (o *OIDC) Groups(r *http.Request) []string {
	if o == nil {
		return nil
	}
	_, s, _ := o.session(r)
	return slices.Clone(s.groups)
}

// CSRFToken returns the token required in the local sign-out form.
func (o *OIDC) CSRFToken(r *http.Request) string {
	_, s, _ := o.session(r)
	return s.csrf
}

func (o *OIDC) login(w http.ResponseWriter, r *http.Request) {
	authHeaders(w)
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if _, _, ok := o.session(r); ok {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	cookieID := rand.Text()
	now := time.Now()
	pending := pendingLogin{
		state: rand.Text(), nonce: rand.Text(), verifier: oauth2.GenerateVerifier(),
		expires: now.Add(loginLifetime),
	}
	o.mu.Lock()
	if old, err := r.Cookie(o.cookieName("login")); err == nil {
		delete(o.pending, old.Value)
	}
	for id, p := range o.pending {
		if !p.expires.After(now) {
			delete(o.pending, id)
		}
	}
	if len(o.pending) >= maxPendingLogins {
		o.mu.Unlock()
		http.Error(w, "too many pending sign-ins", http.StatusServiceUnavailable)
		return
	}
	o.pending[cookieID] = pending
	o.mu.Unlock()

	o.setCookie(w, "login", cookieID, int(loginLifetime/time.Second))
	url := o.oauth.AuthCodeURL(pending.state, oidc.Nonce(pending.nonce), oauth2.S256ChallengeOption(pending.verifier))
	http.Redirect(w, r, url, http.StatusSeeOther)
}

func (o *OIDC) callback(w http.ResponseWriter, r *http.Request) {
	authHeaders(w)
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	cookie, err := r.Cookie(o.cookieName("login"))
	if err != nil {
		http.Error(w, "invalid sign-in", http.StatusBadRequest)
		return
	}
	o.mu.Lock()
	pending, ok := o.pending[cookie.Value]
	query := r.URL.Query()
	stateValid := ok && time.Now().Before(pending.expires) && subtle.ConstantTimeCompare([]byte(pending.state), []byte(query.Get("state"))) == 1
	if stateValid {
		delete(o.pending, cookie.Value)
	}
	o.mu.Unlock()
	if !stateValid {
		http.Error(w, "invalid sign-in", http.StatusBadRequest)
		return
	}
	o.setCookie(w, "login", "", -1)
	if query.Get("error") != "" || query.Get("code") == "" {
		http.Error(w, "sign-in was not completed", http.StatusBadRequest)
		return
	}

	ctx := oidc.ClientContext(r.Context(), o.httpClient)
	token, err := o.oauth.Exchange(ctx, query.Get("code"), oauth2.VerifierOption(pending.verifier))
	if err != nil {
		http.Error(w, "sign-in token exchange failed", http.StatusBadGateway)
		return
	}
	rawID, _ := token.Extra("id_token").(string)
	id, err := o.verifier.Verify(ctx, rawID)
	if err != nil || id.Subject == "" || subtle.ConstantTimeCompare([]byte(pending.nonce), []byte(id.Nonce)) != 1 {
		http.Error(w, "invalid identity token", http.StatusUnauthorized)
		return
	}
	if id.AccessTokenHash != "" && id.VerifyAccessToken(token.AccessToken) != nil {
		http.Error(w, "invalid identity token", http.StatusUnauthorized)
		return
	}
	var claims struct {
		AuthorizedParty string   `json:"azp"`
		Name            string   `json:"name"`
		PreferredName   string   `json:"preferred_username"`
		Email           string   `json:"email"`
		EmailVerified   bool     `json:"email_verified"`
		Groups          []string `json:"groups"`
	}
	if err := id.Claims(&claims); err != nil ||
		((len(id.Audience) > 1 || claims.AuthorizedParty != "") && claims.AuthorizedParty != o.oauth.ClientID) {
		http.Error(w, "invalid identity token", http.StatusUnauthorized)
		return
	}
	if len(o.groups) > 0 && !slices.ContainsFunc(o.groups, func(group string) bool {
		return slices.Contains(claims.Groups, group)
	}) {
		http.Error(w, "sign-in is restricted to configured groups", http.StatusForbidden)
		return
	}
	s := session{subject: id.Subject, identity: id.Subject, groups: claims.Groups, expires: id.Expiry}
	if claims.EmailVerified && claims.Email != "" {
		s.identity = claims.Email
		s.email = strings.TrimSpace(claims.Email)
	}
	s.name = strings.TrimSpace(claims.Name)
	if s.name == "" {
		s.name = strings.TrimSpace(claims.PreferredName)
	}
	o.createSession(w, r, s)
}

func (o *OIDC) createSession(w http.ResponseWriter, r *http.Request, s session) {
	now := time.Now()
	if s.expires.After(now.Add(sessionLifetime)) {
		s.expires = now.Add(sessionLifetime)
	}
	maxAge := int(s.expires.Sub(now) / time.Second)
	if maxAge <= 0 {
		http.Error(w, "identity token has expired", http.StatusUnauthorized)
		return
	}
	key := rand.Text()
	o.mu.Lock()
	if old, err := r.Cookie(o.cookieName("session")); err == nil {
		delete(o.sessions, old.Value)
	}
	for id, s := range o.sessions {
		if !s.expires.After(now) {
			delete(o.sessions, id)
		}
	}
	if len(o.sessions) >= maxSessions {
		o.mu.Unlock()
		http.Error(w, "too many active sessions", http.StatusServiceUnavailable)
		return
	}
	s.csrf = rand.Text()
	o.sessions[key] = s
	o.mu.Unlock()

	o.setCookie(w, "session", key, maxAge)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (o *OIDC) logout(w http.ResponseWriter, r *http.Request) {
	authHeaders(w)
	key, s, ok := o.session(r)
	if !ok {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	if err := r.ParseForm(); err != nil ||
		subtle.ConstantTimeCompare([]byte(s.csrf), []byte(r.PostForm.Get("csrf_token"))) != 1 {
		http.Error(w, "invalid sign-out token", http.StatusForbidden)
		return
	}
	o.mu.Lock()
	delete(o.sessions, key)
	o.mu.Unlock()
	o.setCookie(w, "session", "", -1)
	http.Redirect(w, r, signedOutPath, http.StatusSeeOther)
}

func signedOut(w http.ResponseWriter, _ *http.Request) {
	authHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, `<!doctype html><html lang="en"><meta charset="utf-8"><title>Signed out · Tug</title><main><h1>Signed out</h1><a href="/auth/login">Sign in</a></main></html>`)
}

func (o *OIDC) session(r *http.Request) (string, session, bool) {
	c, err := r.Cookie(o.cookieName("session"))
	if err != nil {
		return "", session{}, false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s, ok := o.sessions[c.Value]
	if !ok || !s.expires.After(time.Now()) {
		delete(o.sessions, c.Value)
		return "", session{}, false
	}
	return c.Value, s, true
}

func (o *OIDC) cookieName(purpose string) string {
	name := "tug_oidc_" + purpose
	if o.secure {
		return "__Host-" + name
	}
	return name
}

func (o *OIDC) setCookie(w http.ResponseWriter, purpose, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: o.cookieName(purpose), Value: value, Path: "/", MaxAge: maxAge,
		Secure: o.secure, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	})
}

func authHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
}
