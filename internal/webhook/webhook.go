// Package webhook implements Git forge push webhook receivers (GitHub, Forgejo,
// Gitea, GitLab, and generic JSON push payloads) and integrates with
// internal/operator as an event Source to trigger immediate Application
// reconciliations upon Git push events.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
)

const maxWebhookPayloadBytes = 5 << 20 // 5 MiB

// Response is the JSON payload returned by WebhookSource.ServeHTTP.
type Response struct {
	Status              string   `json:"status"`
	MatchedApplications []string `json:"matched_applications,omitempty"`
	Enqueued            int      `json:"enqueued"`
}

// pushPayload models the common subset of GitHub, Forgejo/Gitea, GitLab, and
// generic push webhook JSON payloads.
type pushPayload struct {
	Ref         string         `json:"ref"`
	After       string         `json:"after"`
	CheckoutSHA string         `json:"checkout_sha"`
	Deleted     bool           `json:"deleted"`
	Repository  repoPayload    `json:"repository"`
	Project     projectPayload `json:"project"`
}

type repoPayload struct {
	CloneURL   string `json:"clone_url"`
	SSHURL     string `json:"ssh_url"`
	HTMLURL    string `json:"html_url"`
	GitHTTPURL string `json:"git_http_url"`
	GitSSHURL  string `json:"git_ssh_url"`
	Homepage   string `json:"homepage"`
	URL        string `json:"url"`
	FullName   string `json:"full_name"`
	DefaultBr  string `json:"default_branch"`
}

type projectPayload struct {
	GitHTTPURL    string `json:"git_http_url"`
	GitSSHURL     string `json:"git_ssh_url"`
	WebURL        string `json:"web_url"`
	HTTPURL       string `json:"http_url"`
	SSHURL        string `json:"ssh_url"`
	PathWithNS    string `json:"path_with_namespace"`
	DefaultBranch string `json:"default_branch"`
}

// WebhookSource is both an http.Handler for Git push webhooks and an
// operator.Source that enqueues matching Application keys immediately into a
// controller WorkQueue.
type WebhookSource struct {
	AppsProvider func(ctx context.Context) ([]spec.Application, error)
	Secret       string
	Logger       *slog.Logger

	mu     sync.Mutex
	queues []operator.WorkQueue
	ch     chan operator.Key
}

// NewWebhookSource creates a WebhookSource backed by appsFn and optional secret.
func NewWebhookSource(appsFn func(ctx context.Context) ([]spec.Application, error), secret string, logger *slog.Logger) *WebhookSource {
	if logger == nil {
		logger = slog.Default()
	}
	return &WebhookSource{
		AppsProvider: appsFn,
		Secret:       secret,
		Logger:       logger,
		ch:           make(chan operator.Key, 256),
	}
}

// Start implements operator.Source so WebhookSource can be passed directly to
// ControllerBuilder.Watches(webhookSource).
func (ws *WebhookSource) Start(ctx context.Context, queue operator.WorkQueue) error {
	ws.mu.Lock()
	ws.queues = append(ws.queues, queue)
	// Drain any buffered keys that arrived before Start was called.
	for {
		select {
		case k := <-ws.ch:
			for _, q := range ws.queues {
				q.Add(k)
			}
		default:
			goto drained
		}
	}
drained:
	ws.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			return nil
		case k := <-ws.ch:
			ws.mu.Lock()
			for _, q := range ws.queues {
				q.Add(k)
			}
			ws.mu.Unlock()
		}
	}
}

func (ws *WebhookSource) enqueue(key operator.Key) {
	ws.mu.Lock()
	if len(ws.queues) > 0 {
		for _, q := range ws.queues {
			q.Add(key)
		}
		ws.mu.Unlock()
		return
	}
	ws.mu.Unlock()

	select {
	case ws.ch <- key:
	default:
	}
}

// ServeHTTP handles incoming Git webhook HTTP POST requests.
func (ws *WebhookSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxWebhookPayloadBytes))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	if ws.Secret != "" {
		if !verifyWebhookSignature(r.Header, body, ws.Secret) {
			http.Error(w, "unauthorized: invalid or missing webhook signature", http.StatusUnauthorized)
			return
		}
	}

	event := detectEventType(r.Header)
	if event == "ping" {
		writeJSON(w, http.StatusOK, Response{Status: "pong"})
		return
	}
	if event != "" && event != "push" {
		writeJSON(w, http.StatusOK, Response{Status: "ignored"})
		return
	}

	var payload pushPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, fmt.Sprintf("invalid JSON payload: %v", err), http.StatusBadRequest)
		return
	}

	// Ignore branch deletions where after is all zeroes or deleted=true.
	if payload.Deleted || isZeroSHA(payload.After) {
		writeJSON(w, http.StatusOK, Response{
			Status:              "ok",
			MatchedApplications: []string{},
			Enqueued:            0,
		})
		return
	}

	if ws.AppsProvider == nil {
		writeJSON(w, http.StatusOK, Response{
			Status:              "ok",
			MatchedApplications: []string{},
			Enqueued:            0,
		})
		return
	}

	apps, err := ws.AppsProvider(r.Context())
	if err != nil {
		if ws.Logger != nil {
			ws.Logger.Error("webhook handler failed to list applications", "error", err)
		}
		http.Error(w, fmt.Sprintf("failed to list applications: %v", err), http.StatusInternalServerError)
		return
	}

	candidateRepoNorms := payloadRepoCandidates(payload)
	defaultBranch := payload.Repository.DefaultBr
	if defaultBranch == "" {
		defaultBranch = payload.Project.DefaultBranch
	}

	matched := make([]string, 0)
	for _, app := range apps {
		app.ApplyDefaults()
		if !matchesRepository(app.Source.RepoURL, candidateRepoNorms) {
			continue
		}
		if !MatchesTargetRevision(payload.Ref, app.Source.TargetRevision, defaultBranch, payload.After, payload.CheckoutSHA) {
			continue
		}
		key := operator.Key{
			Kind:      reconciler.KindApplication,
			Namespace: app.Namespace,
			Name:      app.Name,
		}
		ws.enqueue(key)
		matched = append(matched, app.KeyName())
	}

	if ws.Logger != nil && len(matched) > 0 {
		ws.Logger.Info("webhook triggered application reconciliation",
			"ref", payload.Ref,
			"matched_applications", matched,
			"enqueued", len(matched),
		)
	}

	writeJSON(w, http.StatusOK, Response{
		Status:              "ok",
		MatchedApplications: matched,
		Enqueued:            len(matched),
	})
}

func detectEventType(h http.Header) string {
	for _, hdr := range []string{"X-GitHub-Event", "X-Forgejo-Event", "X-Gitea-Event"} {
		if v := strings.TrimSpace(h.Get(hdr)); v != "" {
			switch strings.ToLower(v) {
			case "ping":
				return "ping"
			case "push":
				return "push"
			default:
				return strings.ToLower(v)
			}
		}
	}
	if v := strings.TrimSpace(h.Get("X-Gitlab-Event")); v != "" {
		lower := strings.ToLower(v)
		if lower == "push hook" || lower == "tag push hook" || lower == "push" {
			return "push"
		}
		return lower
	}
	return ""
}

func verifyWebhookSignature(h http.Header, body []byte, secret string) bool {
	// 1. GitHub / Forgejo / Gitea HMAC-SHA256 headers:
	// - X-Hub-Signature-256: sha256=<hex>
	// - X-Forgejo-Signature: <hex> or sha256=<hex>
	// - X-Gitea-Signature: <hex> or sha256=<hex>
	for _, hdr := range []string{"X-Hub-Signature-256", "X-Forgejo-Signature", "X-Gitea-Signature"} {
		if sig := strings.TrimSpace(h.Get(hdr)); sig != "" {
			return verifyHMACSHA256(body, secret, sig)
		}
	}

	// 2. GitLab token header: X-Gitlab-Token
	if tok := h.Get("X-Gitlab-Token"); tok != "" {
		return subtle.ConstantTimeCompare([]byte(tok), []byte(secret)) == 1
	}

	return false
}

func verifyHMACSHA256(body []byte, secret, signatureHeader string) bool {
	sigHex := strings.TrimPrefix(strings.TrimSpace(signatureHeader), "sha256=")
	sigBytes, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	expected := mac.Sum(nil)
	return hmac.Equal(sigBytes, expected)
}

func payloadRepoCandidates(p pushPayload) []string {
	rawURLs := []string{
		p.Repository.CloneURL,
		p.Repository.SSHURL,
		p.Repository.HTMLURL,
		p.Repository.GitHTTPURL,
		p.Repository.GitSSHURL,
		p.Repository.Homepage,
		p.Repository.URL,
		p.Project.GitHTTPURL,
		p.Project.GitSSHURL,
		p.Project.WebURL,
		p.Project.HTTPURL,
		p.Project.SSHURL,
	}

	seen := make(map[string]struct{})
	var norms []string
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			norms = append(norms, v)
		}
	}

	for _, u := range rawURLs {
		norm := NormalizeRepoURL(u)
		add(norm)
		// Also extract owner/repo suffix from host/owner/repo if full_name wasn't explicitly set
		if parts := strings.SplitN(norm, "/", 2); len(parts) == 2 && strings.Contains(parts[0], ".") && parts[1] != "" {
			add(parts[1])
		}
	}

	for _, fn := range []string{p.Repository.FullName, p.Project.PathWithNS} {
		fn = strings.Trim(strings.ToLower(strings.TrimSpace(fn)), "/")
		fn = strings.TrimSuffix(fn, ".git")
		add(fn)
	}

	return norms
}

func matchesRepository(appRepoURL string, payloadNorms []string) bool {
	appNorm := NormalizeRepoURL(appRepoURL)
	if appNorm == "" {
		return false
	}
	var appPathOnly string
	if parts := strings.SplitN(appNorm, "/", 2); len(parts) == 2 && strings.Contains(parts[0], ".") {
		appPathOnly = parts[1]
	}

	for _, cand := range payloadNorms {
		if cand == appNorm {
			return true
		}
		// If payload only provided full_name (e.g. "owner/repo" without host), match against appPathOnly
		if !strings.Contains(cand, ".") && appPathOnly != "" && cand == appPathOnly {
			return true
		}
	}
	return false
}

// NormalizeRepoURL canonicalizes a Git repository URL (HTTPS, HTTP, SSH, git@,
// or file/path) into a lowercase "host/owner/repo" (or normalized path) string
// with credentials, port numbers, leading slashes, and trailing ".git" removed.
func NormalizeRepoURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}

	// Remove trailing slashes and trailing .git before/after parsing.
	s = strings.TrimRight(s, "/")

	// Handle SCP-style SSH URLs: [user@]host:owner/repo[.git]
	if !strings.Contains(s, "://") {
		if colonIdx := strings.Index(s, ":"); colonIdx > 0 && !strings.Contains(s[:colonIdx], "/") {
			hostPart := s[:colonIdx]
			pathPart := s[colonIdx+1:]
			if atIdx := strings.LastIndex(hostPart, "@"); atIdx >= 0 {
				hostPart = hostPart[atIdx+1:]
			}
			hostPart = stripPort(strings.ToLower(strings.TrimSpace(hostPart)))
			pathPart = cleanRepoPath(pathPart)
			if hostPart != "" && pathPart != "" {
				return hostPart + "/" + pathPart
			}
		}
	}

	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err == nil && u.Host != "" {
			host := stripPort(strings.ToLower(u.Host))
			p := cleanRepoPath(u.Path)
			if host != "" && p != "" {
				return host + "/" + p
			}
			return host
		}
	}

	return cleanRepoPath(s)
}

func stripPort(host string) string {
	if colonIdx := strings.Index(host, ":"); colonIdx >= 0 {
		return host[:colonIdx]
	}
	return host
}

func cleanRepoPath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.Trim(p, "/")
	p = strings.ToLower(p)
	p = strings.TrimSuffix(p, ".git")
	p = strings.Trim(p, "/")
	return p
}

// MatchesTargetRevision checks whether a webhook push ref (e.g.
// "refs/heads/main", "refs/tags/v1.0.0") matches an Application's
// Source.TargetRevision.
func MatchesTargetRevision(webhookRef, targetRevision, defaultBranch, afterSHA, checkoutSHA string) bool {
	target := strings.TrimSpace(targetRevision)
	if target == "" {
		target = "HEAD"
	}
	ref := strings.TrimSpace(webhookRef)

	// If webhook payload has no ref, match when target is HEAD/default.
	if ref == "" {
		return strings.EqualFold(target, "HEAD")
	}

	shortBranch := strings.TrimPrefix(ref, "refs/heads/")
	shortTag := strings.TrimPrefix(ref, "refs/tags/")
	isTag := strings.HasPrefix(ref, "refs/tags/")
	isBranch := strings.HasPrefix(ref, "refs/heads/") || !isTag

	if strings.EqualFold(target, "HEAD") {
		if isTag {
			return false
		}
		if defaultBranch != "" {
			return shortBranch == defaultBranch
		}
		return shortBranch == "main" || shortBranch == "master"
	}

	// Exact ref match (e.g. targetRevision == "refs/heads/main" or "refs/tags/v1.0.0")
	if ref == target {
		return true
	}

	// Branch match (e.g. targetRevision == "main" and ref == "refs/heads/main")
	if isBranch && shortBranch == target {
		return true
	}

	// Tag match (e.g. targetRevision == "v1.0.0" and ref == "refs/tags/v1.0.0")
	if isTag && shortTag == target {
		return true
	}

	// Commit SHA match if targetRevision is pinned to a commit SHA
	for _, sha := range []string{afterSHA, checkoutSHA} {
		sha = strings.TrimSpace(sha)
		if sha != "" && !isZeroSHA(sha) && (strings.EqualFold(sha, target) || (len(target) >= 7 && strings.HasPrefix(strings.ToLower(sha), strings.ToLower(target)))) {
			return true
		}
	}

	return false
}

func isZeroSHA(sha string) bool {
	s := strings.TrimSpace(sha)
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
