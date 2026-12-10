package admission

import (
	"context"
	"os"
	"path/filepath"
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
	dir := t.TempDir()
	binary := filepath.Join(dir, "cosign")
	err := os.WriteFile(binary, []byte("#!/bin/sh\n[ -z \"$NOMAD_TOKEN\" ] || exit 1\nprintf '%s\\n' \"$@\" >> \"${0%/*}/args\"\n"), 0700)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	t.Setenv("NOMAD_TOKEN", "backend-token")
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule, rule}}
	if err := config.ConfigureCosign(); err != nil {
		t.Fatal(err)
	}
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
	if err := config.VerifyImages(t.Context(), Context{Project: "other", Namespace: "apps"}, job); err != nil {
		t.Fatal(err)
	}
	if err := config.VerifyImages(t.Context(), Context{Project: "demo", Namespace: "other"}, job); err != nil {
		t.Fatal(err)
	}
	if err := config.VerifyImages(t.Context(), Context{Project: "demo", Namespace: "apps"}, job); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "args"))
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		"verify", "--certificate-identity=" + rule.CertificateIdentity,
		"--certificate-oidc-issuer=" + rule.CertificateOIDCIssuer, "--", image, "",
	}, "\n")
	if string(got) != want {
		t.Fatalf("unexpected Cosign args %q, want %q", got, want)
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
	dir := t.TempDir()
	binary := filepath.Join(dir, "cosign")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\necho registry-credential >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}, cosignPath: binary}
	target := Context{Project: "demo", Namespace: "apps"}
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
		err := config.VerifyImages(t.Context(), target, job)
		if err == nil || !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), "registry-credential") {
			t.Errorf("image %q returned %v, expected %q", tc.image, err, tc.message)
		}
	}
}

func TestVerifyImagesHonorsDeadline(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "cosign")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nexec /bin/sleep 60\n"), 0700); err != nil {
		t.Fatal(err)
	}
	rule := signedImageRule()
	config := Config{images: []ImageRule{rule}, cosignPath: binary}
	image := rule.ImagePrefix + "app@sha256:" + strings.Repeat("a", 64)
	task := &api.Task{Driver: "podman", Config: map[string]any{"image": image}}
	job := &api.Job{ID: new("service"), TaskGroups: []*api.TaskGroup{{Name: new("main"), Tasks: []*api.Task{task}}}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := config.VerifyImages(ctx, Context{Project: "demo", Namespace: "apps"}, job); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timed out verification, got %v", err)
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
