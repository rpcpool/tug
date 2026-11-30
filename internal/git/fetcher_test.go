package git_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/spec"
)

func runGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.org",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.org",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestCLIFetcherAndPollerSource(t *testing.T) {
	ctx := context.Background()
	originDir := t.TempDir()
	cacheDir := t.TempDir()

	runGitTest(t, originDir, "init")
	manifestsSubdir := filepath.Join(originDir, "deploy")
	if err := os.MkdirAll(manifestsSubdir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(manifestsSubdir, "app.nomad.hcl"), []byte(`job "demo" {}`), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, originDir, "add", ".")
	runGitTest(t, originDir, "commit", "-m", "initial commit")
	sha1 := runGitTest(t, originDir, "rev-parse", "HEAD")

	fetcher, err := git.NewCLIFetcher(cacheDir)
	if err != nil {
		t.Fatalf("NewCLIFetcher: %v", err)
	}

	src := spec.Source{
		RepoURL:        originDir,
		Path:           "deploy",
		TargetRevision: "HEAD",
		PollInterval:   "10ms",
	}

	res1, err := fetcher.Fetch(ctx, src)
	if err != nil {
		t.Fatalf("Fetch 1: %v", err)
	}
	defer res1.Release()
	if res1.Revision != sha1 {
		t.Fatalf("expected revision %s, got %s", sha1, res1.Revision)
	}

	// Commit a change in origin and verify Fetch picks up the new commit SHA.
	if err := os.WriteFile(filepath.Join(manifestsSubdir, "app.nomad.hcl"), []byte(`job "demo" { region = "global" }`), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, originDir, "add", ".")
	runGitTest(t, originDir, "commit", "-m", "second commit")
	sha2 := runGitTest(t, originDir, "rev-parse", "HEAD")

	// While a reader has the first checkout, another fetch cannot modify
	// its manifests, and can cancel waiting for the checkout.
	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelWait()
	if _, err := fetcher.Fetch(waitCtx, src); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("concurrent fetch returned %v, want context deadline", err)
	}
	if contents, err := os.ReadFile(filepath.Join(res1.ManifestDir, "app.nomad.hcl")); err != nil || string(contents) != `job "demo" {}` {
		t.Fatalf("leased manifest changed: %q, %v", contents, err)
	}
	res1.Release()
	res1.Release()
	res2, err := fetcher.Fetch(ctx, src)
	if err != nil {
		t.Fatalf("Fetch 2: %v", err)
	}
	if res2.Revision != sha2 || sha1 == sha2 {
		t.Fatalf("expected updated revision %s, got %s", sha2, res2.Revision)
	}
	res2.Release()

	// Verify PollerSource enqueues the Application when polled.
	poller := git.NewPollerSource(fetcher, func(_ context.Context) ([]spec.Application, error) {
		return []spec.Application{
			{
				Name:      "demo-app",
				Namespace: "default",
				Source:    src,
			},
		}, nil
	}, 15*time.Millisecond)

	q := operator.NewWorkQueue(nil)
	defer q.ShutDown()

	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = poller.Start(pollCtx, q)
	}()

	key, shutdown := q.Get()
	if shutdown || key.Name != "demo-app" {
		t.Fatalf("expected PollerSource to enqueue demo-app, got %+v", key)
	}
	q.Done(key)
}
