package git_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/spec"
)

func commitFile(t *testing.T, worktree *gogit.Worktree, contents string) plumbing.Hash {
	t.Helper()
	if err := worktree.Filesystem.MkdirAll("deploy", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(worktree.Filesystem.Root(), "deploy/app.nomad.hcl"), []byte(contents), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("deploy/app.nomad.hcl"); err != nil {
		t.Fatal(err)
	}
	hash, err := worktree.Commit("update manifest", &gogit.CommitOptions{Author: testGitAuthor()})
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

func testGitAuthor() *object.Signature {
	return &object.Signature{Name: "Test", Email: "test@example.org", When: time.Now()}
}

func TestRepositoryFetcherAndPollerSource(t *testing.T) {
	ctx := context.Background()
	originDir := t.TempDir()
	cacheDir := t.TempDir()
	t.Setenv("PATH", "")

	origin, err := gogit.PlainInit(originDir, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := origin.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	sha1 := commitFile(t, worktree, `job "demo" {}`).String()

	fetcher, err := git.NewRepositoryFetcher(cacheDir, git.SSHConfig{})
	if err != nil {
		t.Fatalf("NewRepositoryFetcher: %v", err)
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
	sha2 := commitFile(t, worktree, `job "demo" { region = "global" }`).String()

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

func TestRepositoryFetcherBareRefsAndLocalDirectory(t *testing.T) {
	t.Setenv("PATH", "")
	ctx := t.Context()
	root := t.TempDir()
	repo, err := gogit.PlainInit(filepath.Join(root, "source"), false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	first := commitFile(t, worktree, "first")
	second := commitFile(t, worktree, "second")
	tag, err := repo.CreateTag("release", first, &gogit.CreateTagOptions{Tagger: testGitAuthor(), Message: "release"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateTag("nested", tag.Hash(), &gogit.CreateTagOptions{Tagger: testGitAuthor(), Message: "nested"}); err != nil {
		t.Fatal(err)
	}
	bareDir := filepath.Join(root, "bare repo.git")
	bare, err := gogit.PlainCloneContext(ctx, bareDir, true, &gogit.CloneOptions{URL: worktree.Filesystem.Root()})
	if err != nil {
		t.Fatal(err)
	}
	branch := plumbing.NewBranchReferenceName("next")
	if err := bare.Storer.SetReference(plumbing.NewHashReference(branch, first)); err != nil {
		t.Fatal(err)
	}
	fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{})
	if err != nil {
		t.Fatal(err)
	}
	bareURL := (&url.URL{Scheme: "file", Path: bareDir}).String()
	fetch := func(url, rev, path string) (*git.CheckoutResult, error) {
		return fetcher.Fetch(ctx, spec.Source{RepoURL: url, TargetRevision: rev, Path: path})
	}
	check := func(url, rev, path, want string) {
		t.Helper()
		result, err := fetch(url, rev, path)
		if err != nil {
			t.Fatal(err)
		}
		defer result.Release()
		if result.Revision != want {
			t.Fatalf("revision %q: got %s, want %s", rev, result.Revision, want)
		}
	}
	check(bareURL, "HEAD", "deploy", second.String())
	check(bareURL, "nested", "deploy", first.String())
	check(bareURL, "next", "deploy", first.String())
	check(bareURL, second.String(), "deploy", second.String())
	check(worktree.Filesystem.Root()+"/deploy", "HEAD", ".", second.String())
	check(t.TempDir(), "HEAD", ".", "local")
	if err := bare.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, branch)); err != nil {
		t.Fatal(err)
	}
	check(bareURL, "HEAD", "deploy", first.String())
	if err := bare.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("master"))); err != nil {
		t.Fatal(err)
	}
	if err := bare.Storer.RemoveReference(branch); err != nil {
		t.Fatal(err)
	}
	if _, err := fetch(bareURL, "next", "."); err == nil {
		t.Fatal("fetched a branch after it was pruned")
	}
	if _, err := fetch(bareURL, "HEAD", "../"); err == nil {
		t.Fatal("accepted an escaping source path")
	}
	if err := bare.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("missing"))); err != nil {
		t.Fatal(err)
	}
	check(bareURL, "release", "deploy", first.String())
	if _, err := fetch(bareURL, "HEAD", "."); err == nil {
		t.Fatal("used an old default after remote HEAD disappeared")
	}
	if err := bare.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName("release"), second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fetch(bareURL, "release", "."); err == nil || !strings.Contains(err.Error(), "changed existing tag") {
		t.Fatalf("updated an existing tag: %v", err)
	}
}
