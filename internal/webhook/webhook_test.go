package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
)

func signHMACSHA256(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestNormalizeRepoURL(t *testing.T) {
	tests := []struct {
		name string
		a    string
		b    string
		want string
	}{
		{
			name: "https with .git vs ssh git@",
			a:    "https://GitHub.com/Org/Payments-Repo.git",
			b:    "git@github.com:org/payments-repo.git",
			want: "github.com/org/payments-repo",
		},
		{
			name: "ssh:// scheme with port vs https without .git",
			a:    "ssh://git@git.example.org:2222/team/service.git",
			b:    "https://git.example.org/team/service/",
			want: "git.example.org/team/service",
		},
		{
			name: "http with credentials vs clean https",
			a:    "https://token:x-oauth-basic@forge.example.com/infra/nomad-jobs.git",
			b:    "https://forge.example.com/infra/nomad-jobs",
			want: "forge.example.com/infra/nomad-jobs",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			na := NormalizeRepoURL(tc.a)
			nb := NormalizeRepoURL(tc.b)
			if na != tc.want {
				t.Fatalf("NormalizeRepoURL(%q) = %q, want %q", tc.a, na, tc.want)
			}
			if nb != tc.want {
				t.Fatalf("NormalizeRepoURL(%q) = %q, want %q", tc.b, nb, tc.want)
			}
		})
	}
}

func TestGitHubPushWebhookAndSignatureVerification(t *testing.T) {
	apps := []spec.Application{
		{
			Name:      "payments",
			Namespace: "default",
			Source: spec.Source{
				RepoURL:        "git@github.com:acme/payments.git",
				TargetRevision: "main",
			},
		},
		{
			Name:      "payments-staging",
			Namespace: "staging",
			Source: spec.Source{
				RepoURL:        "https://github.com/acme/payments",
				TargetRevision: "develop",
			},
		},
	}

	secret := "top-secret-hmac-key"
	ws := NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, secret, nil)

	payload := []byte(`{
		"ref": "refs/heads/main",
		"after": "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678",
		"repository": {
			"full_name": "acme/payments",
			"clone_url": "https://github.com/acme/payments.git",
			"ssh_url": "git@github.com:acme/payments.git",
			"html_url": "https://github.com/acme/payments",
			"default_branch": "main"
		}
	}`)

	// 1. Valid signature
	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-Hub-Signature-256", "sha256="+signHMACSHA256(payload, secret))
	rec := httptest.NewRecorder()

	ws.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != "ok" || resp.Enqueued != 1 || len(resp.MatchedApplications) != 1 || resp.MatchedApplications[0] != "default/payments" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// 2. Invalid signature -> 401 Unauthorized
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	badReq.Header.Set("X-GitHub-Event", "push")
	badReq.Header.Set("X-Hub-Signature-256", "sha256="+signHMACSHA256(payload, "wrong-secret"))
	badRec := httptest.NewRecorder()

	ws.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized for invalid signature, got %d", badRec.Code)
	}

	// 3. Missing signature when secret is configured -> 401 Unauthorized
	noSigReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	noSigReq.Header.Set("X-GitHub-Event", "push")
	noSigRec := httptest.NewRecorder()

	ws.ServeHTTP(noSigRec, noSigReq)
	if noSigRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized for missing signature, got %d", noSigRec.Code)
	}
}

func TestForgejoAndGiteaPushWebhooks(t *testing.T) {
	apps := []spec.Application{
		{
			Name:      "ingress",
			Namespace: "infra",
			Source: spec.Source{
				RepoURL:        "ssh://git@git.example.com/infra/ingress.git",
				TargetRevision: "HEAD",
			},
		},
	}

	secret := "forgejo-secret"
	ws := NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, secret, nil)

	payload := []byte(`{
		"ref": "refs/heads/main",
		"after": "1111222233334444555566667777888899990000",
		"repository": {
			"full_name": "infra/ingress",
			"clone_url": "https://git.example.com/infra/ingress.git",
			"ssh_url": "git@git.example.com:infra/ingress.git",
			"html_url": "https://git.example.com/infra/ingress",
			"default_branch": "main"
		}
	}`)

	for _, tc := range []struct {
		name      string
		eventHdr  string
		sigHdr    string
		sigPrefix string
	}{
		{
			name:      "Forgejo raw hex signature",
			eventHdr:  "X-Forgejo-Event",
			sigHdr:    "X-Forgejo-Signature",
			sigPrefix: "",
		},
		{
			name:      "Gitea raw hex signature",
			eventHdr:  "X-Gitea-Event",
			sigHdr:    "X-Gitea-Signature",
			sigPrefix: "",
		},
		{
			name:      "Forgejo with X-Hub-Signature-256",
			eventHdr:  "X-Forgejo-Event",
			sigHdr:    "X-Hub-Signature-256",
			sigPrefix: "sha256=",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
			req.Header.Set(tc.eventHdr, "push")
			req.Header.Set(tc.sigHdr, tc.sigPrefix+signHMACSHA256(payload, secret))
			rec := httptest.NewRecorder()

			ws.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
			}
			var resp Response
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Enqueued != 1 || len(resp.MatchedApplications) != 1 || resp.MatchedApplications[0] != "infra/ingress" {
				t.Fatalf("unexpected response: %+v", resp)
			}
		})
	}
}

func TestGitLabPushWebhookAndTokenVerification(t *testing.T) {
	apps := []spec.Application{
		{
			Name:      "analytics",
			Namespace: "default",
			Source: spec.Source{
				RepoURL:        "git@gitlab.example.com:data/analytics.git",
				TargetRevision: "v1.2.0",
			},
		},
	}

	secret := "gitlab-secret-token"
	ws := NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, secret, nil)

	payload := []byte(`{
		"object_kind": "tag_push",
		"ref": "refs/tags/v1.2.0",
		"checkout_sha": "abcdef1234567890abcdef1234567890abcdef12",
		"project": {
			"path_with_namespace": "data/analytics",
			"git_http_url": "https://gitlab.example.com/data/analytics.git",
			"git_ssh_url": "git@gitlab.example.com:data/analytics.git",
			"web_url": "https://gitlab.example.com/data/analytics",
			"default_branch": "main"
		}
	}`)

	// Valid GitLab token
	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	req.Header.Set("X-Gitlab-Event", "Push Hook")
	req.Header.Set("X-Gitlab-Token", secret)
	rec := httptest.NewRecorder()

	ws.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Enqueued != 1 || len(resp.MatchedApplications) != 1 || resp.MatchedApplications[0] != "default/analytics" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// Invalid GitLab token
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	badReq.Header.Set("X-Gitlab-Event", "Push Hook")
	badReq.Header.Set("X-Gitlab-Token", "wrong-token")
	badRec := httptest.NewRecorder()

	ws.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d", badRec.Code)
	}
}

func TestPingEvents(t *testing.T) {
	ws := NewWebhookSource(nil, "", nil)

	for _, hdr := range []string{"X-GitHub-Event", "X-Forgejo-Event", "X-Gitea-Event"} {
		t.Run(hdr, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader([]byte(`{"zen":"keep it logically awesome"}`)))
			req.Header.Set(hdr, "ping")
			rec := httptest.NewRecorder()

			ws.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 OK for %s: ping, got %d", hdr, rec.Code)
			}
			var resp Response
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Status != "pong" {
				t.Fatalf("expected status=pong, got %+v", resp)
			}
		})
	}
}

func TestBranchFilteringAndGenericFallback(t *testing.T) {
	apps := []spec.Application{
		{
			Name:      "prod-api",
			Namespace: "prod",
			Source: spec.Source{
				RepoURL:        "https://github.com/org/api.git",
				TargetRevision: "main",
			},
		},
		{
			Name:      "head-api",
			Namespace: "default",
			Source: spec.Source{
				RepoURL:        "git@github.com:org/api.git",
				TargetRevision: "HEAD",
			},
		},
		{
			Name:      "release-api",
			Namespace: "prod",
			Source: spec.Source{
				RepoURL:        "https://github.com/org/api",
				TargetRevision: "release/v2",
			},
		},
	}

	ws := NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, "", nil)

	// Push to unrelated feature branch -> 0 matches
	featurePayload := []byte(`{
		"ref": "refs/heads/feature/login",
		"after": "abcdef1234567890",
		"repository": {
			"full_name": "org/api"
		}
	}`)
	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(featurePayload))
	rec1 := httptest.NewRecorder()
	ws.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec1.Code)
	}
	var resp1 Response
	_ = json.Unmarshal(rec1.Body.Bytes(), &resp1)
	if resp1.Enqueued != 0 || len(resp1.MatchedApplications) != 0 {
		t.Fatalf("expected 0 matches for feature branch push, got %+v", resp1)
	}

	// Generic payload with only full_name and refs/heads/main -> matches both prod-api (main) and head-api (HEAD)
	mainPayload := []byte(`{
		"ref": "refs/heads/main",
		"after": "abcdef1234567890",
		"repository": {
			"full_name": "org/api"
		}
	}`)
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(mainPayload))
	rec2 := httptest.NewRecorder()
	ws.ServeHTTP(rec2, req2)
	var resp2 Response
	_ = json.Unmarshal(rec2.Body.Bytes(), &resp2)
	if resp2.Enqueued != 2 {
		t.Fatalf("expected 2 matches for main branch push, got %+v", resp2)
	}
}

func TestEndToEndOperatorSourceQueueing(t *testing.T) {
	apps := []spec.Application{
		{
			Name:      "orders",
			Namespace: "commerce",
			Source: spec.Source{
				RepoURL:        "git@github.com:example/orders.git",
				TargetRevision: "main",
			},
		},
	}

	ws := NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, "", nil)

	mgr, err := operator.NewManager(operator.ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	reconciledCh := make(chan operator.Key, 4)
	rec := operator.ReconcileFunc(func(_ context.Context, req operator.Request) (operator.Result, error) {
		reconciledCh <- req.Key
		return operator.Result{}, nil
	})

	if err := operator.NewControllerBuilder(mgr).
		Named("webhook-test-controller").
		For(reconciler.KindApplication).
		Watches(ws).
		WithConcurrency(1).
		Complete(rec); err != nil {
		t.Fatalf("ControllerBuilder.Complete: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- mgr.Start(ctx)
	}()

	payload := []byte(`{
		"ref": "refs/heads/main",
		"after": "9876543210fedcba9876543210fedcba98765432",
		"repository": {
			"clone_url": "https://github.com/example/orders.git"
		}
	}`)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/git", bytes.NewReader(payload))
	req.Header.Set("X-GitHub-Event", "push")
	respRec := httptest.NewRecorder()
	ws.ServeHTTP(respRec, req)

	if respRec.Code != http.StatusOK {
		t.Fatalf("webhook POST failed with %d: %s", respRec.Code, respRec.Body.String())
	}

	select {
	case gotKey := <-reconciledCh:
		wantKey := operator.Key{
			Kind:      reconciler.KindApplication,
			Namespace: "commerce",
			Name:      "orders",
		}
		if gotKey != wantKey {
			t.Fatalf("reconciled key = %+v, want %+v", gotKey, wantKey)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for webhook to trigger controller reconciliation")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("manager exited with error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for manager shutdown")
	}
}
