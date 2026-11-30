// Package git provides Git repository cloning, fetching, revision checkout,
// and polling for continuous delivery sources.
package git

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/spec"
)

// CheckoutResult contains the local filesystem path and resolved commit SHA for a Source.
type CheckoutResult struct {
	WorktreeDir string
	ManifestDir string
	Revision    string
	release     func()
}

// Release allows the worktree to be reused. Call it as soon as reads are done.
func (c *CheckoutResult) Release() {
	if c != nil && c.release != nil {
		c.release()
	}
}

// Fetcher resolves an Application's Source to a local directory and commit SHA.
// A successful result must be released after its files have been read.
type Fetcher interface {
	Fetch(ctx context.Context, src spec.Source) (*CheckoutResult, error)
}

// CLIFetcher uses the system `git` binary to clone, fetch, and check out
// target revisions into a local cache directory. It also supports direct local
// directories when RepoURL points to an existing local non-git path.
type CLIFetcher struct {
	cacheDir string
	mu       sync.Mutex
	locks    map[string]chan struct{}
}

// NewCLIFetcher creates a new CLIFetcher storing repository worktrees under cacheDir.
func NewCLIFetcher(cacheDir string) (*CLIFetcher, error) {
	if cacheDir == "" {
		cacheDir = filepath.Join(os.TempDir(), "tug-git-cache")
	}
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("create git cache dir %s: %w", cacheDir, err)
	}
	return &CLIFetcher{
		cacheDir: cacheDir,
		locks:    make(map[string]chan struct{}),
	}, nil
}

func (f *CLIFetcher) repoLock(key string) chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.locks[key]
	if !ok {
		m = make(chan struct{}, 1)
		f.locks[key] = m
	}
	return m
}

// Fetch clones or updates src.RepoURL, checks out src.TargetRevision, and returns
// the resolved commit SHA and sub-path. The cache stays at that revision until
// the caller releases its result.
func (f *CLIFetcher) Fetch(ctx context.Context, src spec.Source) (*CheckoutResult, error) {
	repoURL := strings.TrimSpace(src.RepoURL)
	targetRev := strings.TrimSpace(src.TargetRevision)
	if targetRev == "" {
		targetRev = "HEAD"
	}
	subPath := strings.TrimSpace(src.Path)
	if subPath == "" {
		subPath = "."
	}

	// If repoURL is a local directory that does not contain a .git repo (e.g., local dev / test),
	// support loading directly from disk.
	if info, err := os.Stat(repoURL); err == nil && info.IsDir() {
		if _, gitErr := os.Stat(filepath.Join(repoURL, ".git")); os.IsNotExist(gitErr) {
			if !isBareGitRepo(repoURL) {
				rev, err := resolveGitHEAD(ctx, repoURL)
				if err != nil {
					rev = "local"
				}
				manifestDir, err := sourcePath(repoURL, subPath)
				if err != nil {
					return nil, err
				}
				return &CheckoutResult{
					WorktreeDir: repoURL,
					ManifestDir: manifestDir,
					Revision:    rev,
				}, nil
			}
		}
	}

	hash := sha256.Sum256([]byte(repoURL))
	repoKey := hex.EncodeToString(hash[:12])
	lock := f.repoLock(repoKey)
	select {
	case lock <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	release := sync.OnceFunc(func() { <-lock })
	leased := false
	defer func() {
		if !leased {
			release()
		}
	}()

	worktree := filepath.Join(f.cacheDir, repoKey)
	gitDir := filepath.Join(worktree, ".git")

	if _, err := os.Stat(gitDir); os.IsNotExist(err) {
		_ = os.RemoveAll(worktree)
		if err := runGit(ctx, "", "clone", "--quiet", "--", repoURL, worktree); err != nil {
			return nil, fmt.Errorf("git clone %s: %w", repoURL, err)
		}
	} else {
		if err := runGit(ctx, worktree, "fetch", "--all", "--tags", "--prune", "--quiet"); err != nil {
			return nil, fmt.Errorf("git fetch %s: %w", repoURL, err)
		}
	}

	// Resolve target revision (try origin/<targetRev> first if it's a branch, then direct ref/tag/SHA).
	checkoutRef := targetRev
	if targetRev != "HEAD" {
		if err := runGit(ctx, worktree, "rev-parse", "--verify", "--quiet", "origin/"+targetRev+"^{commit}"); err == nil {
			checkoutRef = "origin/" + targetRev
		}
	} else {
		if err := runGit(ctx, worktree, "rev-parse", "--verify", "--quiet", "origin/HEAD^{commit}"); err == nil {
			checkoutRef = "origin/HEAD"
		}
	}

	rev := exec.CommandContext(ctx, "git", "rev-parse", "--verify", "--end-of-options", checkoutRef+"^{commit}")
	rev.Dir = worktree
	output, err := rev.Output()
	if err != nil {
		return nil, fmt.Errorf("resolve revision %q in %s: %w", targetRev, repoURL, err)
	}
	sha := strings.TrimSpace(string(output))
	if err := runGit(ctx, worktree, "checkout", "--detach", "--force", "--quiet", sha, "--"); err != nil {
		return nil, fmt.Errorf("git checkout %s in %s: %w", targetRev, repoURL, err)
	}

	manifestDir, err := sourcePath(worktree, subPath)
	if err != nil {
		return nil, fmt.Errorf("manifest path %q not found in repository %s at %s: %w", subPath, repoURL, sha, err)
	}

	leased = true
	return &CheckoutResult{
		WorktreeDir: worktree,
		ManifestDir: manifestDir,
		Revision:    sha,
		release:     release,
	}, nil
}

func sourcePath(root, source string) (string, error) {
	if !filepath.IsLocal(source) {
		return "", fmt.Errorf("source path %q must be relative to the checkout", source)
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(filepath.Join(realRoot, source))
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(realRoot, resolved)
	if err != nil || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("source path %q escapes the checkout", source)
	}
	return resolved, nil
}

func isBareGitRepo(dir string) bool {
	_, err1 := os.Stat(filepath.Join(dir, "HEAD"))
	_, err2 := os.Stat(filepath.Join(dir, "objects"))
	return err1 == nil && err2 == nil
}

func resolveGitHEAD(ctx context.Context, dir string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "rev-parse", "HEAD")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func runGit(ctx context.Context, dir string, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// PollerSource implements operator.Source by polling a list of Applications' Git
// repositories and enqueuing an Application Key whenever a new commit SHA appears
// or when an Application has not yet been polled.
type PollerSource struct {
	Fetcher      Fetcher
	AppsProvider func(ctx context.Context) ([]spec.Application, error)
	TickInterval time.Duration
	Logger       *slog.Logger

	mu        sync.Mutex
	lastKnown map[string]string
	lastPoll  map[string]time.Time
}

// NewPollerSource creates a Git PollerSource that checks Applications according to their PollInterval.
func NewPollerSource(fetcher Fetcher, appsFn func(ctx context.Context) ([]spec.Application, error), tick time.Duration) *PollerSource {
	if tick <= 0 {
		tick = 10 * time.Second
	}
	return &PollerSource{
		Fetcher:      fetcher,
		AppsProvider: appsFn,
		TickInterval: tick,
		lastKnown:    make(map[string]string),
		lastPoll:     make(map[string]time.Time),
	}
}

// Start runs the Git polling loop until ctx is cancelled.
func (p *PollerSource) Start(ctx context.Context, queue operator.WorkQueue) error {
	p.pollOnce(ctx, queue)

	ticker := time.NewTicker(p.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			p.pollOnce(ctx, queue)
		}
	}
}

func (p *PollerSource) pollOnce(ctx context.Context, queue operator.WorkQueue) {
	if p.AppsProvider == nil || p.Fetcher == nil {
		return
	}
	apps, err := p.AppsProvider(ctx)
	if err != nil {
		if p.Logger != nil {
			p.Logger.Warn("git poller failed to load applications", "error", err)
		}
		return
	}

	now := time.Now()
	for _, app := range apps {
		keyStr := app.KeyName()
		pollInterval := app.Source.ParsedPollInterval()

		p.mu.Lock()
		lastTime := p.lastPoll[keyStr]
		prevSHA := p.lastKnown[keyStr]
		p.mu.Unlock()

		if !lastTime.IsZero() && now.Sub(lastTime) < pollInterval {
			continue
		}

		res, err := p.Fetcher.Fetch(ctx, app.Source)
		res.Release()
		p.mu.Lock()
		p.lastPoll[keyStr] = now
		if err == nil && res != nil {
			if res.Revision != prevSHA {
				p.lastKnown[keyStr] = res.Revision
				p.mu.Unlock()
				queue.Add(operator.Key{
					Kind:      "Application",
					Namespace: app.Namespace,
					Name:      app.Name,
				})
				continue
			}
		}
		p.mu.Unlock()
	}
}
