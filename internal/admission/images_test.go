package admission

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
)

func signedImageRule() ImageRule {
	return ImageRule{
		Match:                 Match{Project: "demo", Namespace: "apps", Job: "service", Group: "main"},
		ImagePrefix:           "registry.example.com/team/",
		CertificateIdentity:   "https://example.com/workflows/release@main",
		CertificateOIDCIssuer: "https://issuer.example.com",
	}
}

func TestImageRuleValidation(t *testing.T) {
	for _, prefix := range []string{
		"registry.example.com/",
		"registry.example.com/team/subteam/",
		"registry:5000/team/",
		"localhost/team/",
		"[2001:db8::1]:5000/team/",
	} {
		rule := signedImageRule()
		rule.ImagePrefix = prefix
		if err := rule.validate(); err != nil {
			t.Errorf("valid prefix %q rejected: %v", prefix, err)
		}
	}
	for _, prefix := range []string{
		"", "team/", "registry.example.com/team", "registry.example.com/team//",
		"https://registry.example.com/team/", "registry.example.com:/team/",
		"registry.example.com:65536/team/", "registry.example.com/../",
		"registry.example.com/team:tag/", "registry.example.com/Team/", "registry.example.com/team?option/",
	} {
		rule := signedImageRule()
		rule.ImagePrefix = prefix
		if err := rule.validate(); err == nil {
			t.Errorf("invalid prefix %q accepted", prefix)
		}
	}
	rule := signedImageRule()
	rule.CertificateIdentity = ""
	if err := rule.validate(); err == nil {
		t.Error("missing identity accepted")
	}
	for _, issuer := range []string{"", "http://issuer.example.com", "https://user@issuer.example.com", "https://issuer.example.com?q=x"} {
		rule = signedImageRule()
		rule.CertificateOIDCIssuer = issuer
		if err := rule.validate(); err == nil {
			t.Errorf("invalid issuer %q accepted", issuer)
		}
	}
}

func TestVerifyImages(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "cosign")
	t.Setenv("NOMAD_TOKEN", "backend-token")
	t.Setenv("DOCKER_CONFIG", "registry-config")
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule, rule}, cosignPath: binary}
	image := rule.ImagePrefix + "sub-team/app@sha256:" + strings.Repeat("a", 64)
	jobID := "service"
	job := &api.Job{ID: &jobID, TaskGroups: []*api.TaskGroup{
		{Name: new("main"), Tasks: []*api.Task{
			{Driver: "docker", Config: map[string]any{"image": image}},
			{Driver: "podman", Config: map[string]any{"image": image}},
			{Driver: "exec", Config: map[string]any{"image": rule.ImagePrefix + "app:latest"}},
		}},
		{Name: new("extra"), Tasks: []*api.Task{
			{Driver: "docker", Config: map[string]any{"image": rule.ImagePrefix + "app:latest"}},
		}},
	}}
	want := []string{
		"verify", "--certificate-identity=" + rule.CertificateIdentity,
		"--certificate-oidc-issuer=" + rule.CertificateOIDCIssuer, "--", image,
	}
	calls := 0
	run := func(ctx context.Context, path string, args, env []string) error {
		calls++
		if path != binary || !slices.Equal(args, want) {
			t.Errorf("Cosign command = %q %q, want %q %q", path, args, binary, want)
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > imageVerificationTimeout || ctx.Err() != nil {
			t.Error("Cosign received no active verification deadline")
		}
		if slices.ContainsFunc(env, func(value string) bool { return strings.HasPrefix(value, "NOMAD_TOKEN=") }) {
			t.Error("Cosign inherited NOMAD_TOKEN")
		}
		if !slices.Contains(env, "DOCKER_CONFIG=registry-config") {
			t.Error("Cosign did not receive the configured registry config")
		}
		return nil
	}
	if err := config.verifyImages(t.Context(), Context{Project: "other", Namespace: "apps"}, job, run); err != nil {
		t.Fatal(err)
	}
	if err := config.verifyImages(t.Context(), Context{Project: "demo", Namespace: "other"}, job, run); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("Cosign invoked %d times for unmatched jobs", calls)
	}
	if err := config.verifyImages(t.Context(), Context{Project: "demo", Namespace: "apps"}, job, run); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("Cosign invoked %d times for one distinct verification", calls)
	}
}

func TestVerifyImagesChecksConnectProxiesAndGateways(t *testing.T) {
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}, cosignPath: "cosign"}
	target := Context{Project: "demo", Namespace: "apps"}
	image := rule.ImagePrefix + "envoy@sha256:" + strings.Repeat("a", 64)
	tests := []struct {
		name         string
		connect      string
		task         *api.Task
		errorMessage string
		expectCheck  bool
	}{
		{
			name:         "default proxy image",
			connect:      `{"SidecarService":{}}`,
			errorMessage: "requires a literal digest-pinned image",
		},
		{
			name:    "default Podman proxy image",
			connect: `{"SidecarService":{}}`,
			task: &api.Task{Driver: "podman", Config: map[string]any{
				"image": image,
			}},
			errorMessage: "requires a literal digest-pinned image",
		},
		{
			name:         "proxy with a dynamic image",
			connect:      `{"SidecarService":{},"SidecarTask":{"Config":{"image":"${meta.connect.sidecar_image}"}}}`,
			errorMessage: "requires a literal digest-pinned image",
		},
		{
			name:         "proxy with tag override",
			connect:      fmt.Sprintf(`{"SidecarService":{},"SidecarTask":{"Config":{"image":%q}}}`, rule.ImagePrefix+"envoy:latest"),
			errorMessage: "must be pinned",
		},
		{
			name:        "proxy with pinned digest and implicit driver",
			connect:     fmt.Sprintf(`{"SidecarService":{},"SidecarTask":{"Config":{"image":%q}}}`, image),
			expectCheck: true,
		},
		{
			name:        "ingress gateway with pinned digest and Podman override",
			connect:     fmt.Sprintf(`{"Gateway":{"Ingress":{}},"SidecarTask":{"Driver":"podman","Config":{"image":%q}}}`, image),
			expectCheck: true,
		},
		{
			name:         "default terminating gateway image",
			connect:      `{"Gateway":{"Terminating":{}}}`,
			errorMessage: "requires a literal digest-pinned image",
		},
		{
			name:         "mesh gateway with image from unapproved repo",
			connect:      fmt.Sprintf(`{"Gateway":{"Mesh":{}},"SidecarTask":{"Config":{"image":%q}}}`, "other.example.com/envoy@sha256:"+strings.Repeat("a", 64)),
			errorMessage: "must match a configured Cosign image prefix",
		},
		{
			name:         "gateway with predeclared proxy task",
			connect:      `{"Gateway":{"Ingress":{}},"SidecarTask":{"Driver":"exec"}}`,
			task:         &api.Task{Kind: "connect-ingress:web", Driver: "docker", Config: map[string]any{"image": image}},
			errorMessage: "with predeclared proxy or gateway tasks",
		},
		{
			name:    "Connect native does not inject a container",
			connect: `{"Native":true}`,
		},
		{
			name:    "proxy with non-container driver override",
			connect: `{"SidecarService":{},"SidecarTask":{"Driver":"exec"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := tt.task
			if task == nil {
				task = &api.Task{Driver: "exec"}
			}
			service := &api.Service{Name: "web"}
			if err := json.Unmarshal([]byte(tt.connect), &service.Connect); err != nil {
				t.Fatal(err)
			}
			job := &api.Job{ID: new("service"), TaskGroups: []*api.TaskGroup{{
				Name:     new("main"),
				Services: []*api.Service{service},
				Tasks:    []*api.Task{task},
			}}}
			calls := 0
			run := func(_ context.Context, _ string, args, _ []string) error {
				calls++
				want := []string{
					"verify", "--certificate-identity=" + rule.CertificateIdentity,
					"--certificate-oidc-issuer=" + rule.CertificateOIDCIssuer, "--", image,
				}
				if !slices.Equal(args, want) {
					t.Errorf("unexpected Cosign args %q, want %q", args, want)
				}
				return nil
			}
			if want := tt.expectCheck || tt.errorMessage != ""; config.ChecksJobImages(target, job) != want {
				t.Errorf("ChecksJobImages = %v, want %v", !want, want)
			}
			err := config.verifyImages(t.Context(), target, job, run)
			if tt.errorMessage == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.errorMessage) {
				t.Fatalf("got %v, expected %q", err, tt.errorMessage)
			}
			wantCalls := 0
			if tt.expectCheck {
				wantCalls = 1
			}
			if calls != wantCalls {
				t.Errorf("Cosign invoked %d times, want %d", calls, wantCalls)
			}
			outside := Context{Project: "other", Namespace: "apps"}
			if config.ChecksJobImages(outside, job) {
				t.Error("applied image checks to an unrelated project")
			}
			if err := config.verifyImages(t.Context(), outside, job, run); err != nil || calls != wantCalls {
				t.Errorf("verification touched an unrelated project: %v", err)
			}
		})
	}
}

func TestVerifyImagesRejectsUnapprovedRepositoriesInSelectedGroup(t *testing.T) {
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}}
	target := Context{Project: "demo", Namespace: "apps"}
	digest := "@sha256:" + strings.Repeat("a", 64)
	for _, image := range []any{
		"registry.example.com/team-external/app" + digest,
		"other.example.com/team/app" + digest,
		"team/app" + digest,
		"",
		nil,
		123,
	} {
		task := &api.Task{Driver: "docker", Config: map[string]any{"image": image}}
		job := &api.Job{ID: new("service"), TaskGroups: []*api.TaskGroup{{Name: new("main"), Tasks: []*api.Task{task}}}}
		err := config.VerifyImages(t.Context(), target, job)
		if err == nil || !strings.Contains(err.Error(), "must match a configured Cosign image prefix") {
			t.Errorf("image %q returned %v, expected repository rejection", image, err)
		}
	}
}

func TestVerifyImagesRejectsUnpinnedAndFailedSignatures(t *testing.T) {
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}, cosignPath: "cosign"}
	target := Context{Project: "demo", Namespace: "apps"}
	run := func(context.Context, string, []string, []string) error {
		return errors.New("registry-credential")
	}
	for _, tc := range []struct {
		image, message string
	}{
		{"app:latest", "must be pinned"},
		{"app@sha256:abc", "must be pinned"},
		{"app@sha256:" + strings.Repeat("A", 64), "must be pinned"},
		{"app:latest@sha256:" + strings.Repeat("a", 64), "must be pinned"},
		{"app@sha256:" + strings.Repeat("a", 64) + "?token=private", "must be pinned"},
		{"app@sha256:" + strings.Repeat("a", 64), "signature verification failed"},
	} {
		task := &api.Task{Driver: "docker", Config: map[string]any{"image": rule.ImagePrefix + tc.image}}
		job := &api.Job{ID: new("service"), TaskGroups: []*api.TaskGroup{{Name: new("main"), Tasks: []*api.Task{task}}}}
		err := config.verifyImages(t.Context(), target, job, run)
		if err == nil || !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), "registry-credential") {
			t.Errorf("image %q returned %v, expected %q", tc.image, err, tc.message)
		}
	}
}

func TestVerifyImagesHonorsContext(t *testing.T) {
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}, cosignPath: "cosign"}
	image := rule.ImagePrefix + "app@sha256:" + strings.Repeat("a", 64)
	task := &api.Task{Driver: "podman", Config: map[string]any{"image": image}}
	job := &api.Job{ID: new("service"), TaskGroups: []*api.TaskGroup{{Name: new("main"), Tasks: []*api.Task{task}}}}
	target := Context{Project: "demo", Namespace: "apps"}
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		run := func(ctx context.Context, _ string, _, _ []string) error {
			return ctx.Err()
		}
		if err := config.verifyImages(ctx, target, job, run); err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Fatalf("expected timed out verification, got %v", err)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		run := func(ctx context.Context, _ string, _, _ []string) error {
			cancel()
			return ctx.Err()
		}
		if err := config.verifyImages(ctx, target, job, run); err == nil || !strings.Contains(err.Error(), "was canceled") {
			t.Fatalf("expected canceled verification, got %v", err)
		}
	})
}

func TestConfigureCosignFindsExecutable(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	binary := filepath.Join(dir, "cosign")
	if err := os.WriteFile(binary, nil, 0700); err != nil {
		t.Fatal(err)
	}
	config := Config{images: []ImageRule{signedImageRule()}}
	if err := config.ConfigureCosign(); err != nil {
		t.Fatal(err)
	}
	if config.cosignPath != binary {
		t.Fatalf("configured Cosign path = %q, want %q", config.cosignPath, binary)
	}
}

func TestConfigureCosignRequiresExecutableWithImageRules(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	var config Config
	if err := config.ConfigureCosign(); err != nil {
		t.Fatal(err)
	}
	config.images = []ImageRule{signedImageRule()}
	if err := config.ConfigureCosign(); err == nil {
		t.Fatal("configuration accepted with missing Cosign executable")
	}
}
