// Package git provides Git repository cloning, fetching, revision checkout,
// and polling for continuous delivery sources.
package git

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/client"
	"github.com/go-git/go-git/v5/plumbing/transport/server"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"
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

// RepositoryFetcher fetches and checks out Git revisions into a local cache.
// It also supports direct local directories without a Git repository.
type RepositoryFetcher struct {
	cacheDir  string
	sshRepo   string
	sshAuth   transport.AuthMethod
	githubApp GitHubAppTokenProvider
	mu        sync.Mutex
	locks     map[string]chan struct{}
}

func init() {
	client.InstallProtocol("file", server.NewClient(localRepositoryLoader{}))
	client.InstallProtocol(githubAppProtocol, newGitHubAppTransport(nil))
	gitssh.DefaultSSHConfig = nil
}

type localRepositoryLoader struct{}

func (localRepositoryLoader) Load(endpoint *transport.Endpoint) (storer.Storer, error) {
	if endpoint.Host != "" && endpoint.Host != "localhost" {
		return nil, errors.New("file repository URL must be local")
	}
	repo, err := gogit.PlainOpen(endpoint.Path)
	if err != nil {
		return nil, err
	}
	return repo.Storer, nil
}

// NewRepositoryFetcher stores repository worktrees under cacheDir.
func NewRepositoryFetcher(cacheDir string, ssh SSHConfig) (*RepositoryFetcher, error) {
	return NewRepositoryFetcherWithGitHubApp(cacheDir, ssh, nil)
}

// NewRepositoryFetcherWithGitHubApp supports approved GitHub HTTPS repositories.
func NewRepositoryFetcherWithGitHubApp(cacheDir string, ssh SSHConfig, githubApp GitHubAppTokenProvider) (*RepositoryFetcher, error) {
	auth, err := ssh.auth()
	if err != nil {
		return nil, err
	}
	if cacheDir == "" {
		cacheDir = filepath.Join(os.TempDir(), "tug-git-cache")
	}
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("create git cache dir %s: %w", cacheDir, err)
	}
	return &RepositoryFetcher{
		cacheDir:  cacheDir,
		sshRepo:   ssh.RepositoryURL,
		sshAuth:   auth,
		githubApp: githubApp,
		locks:     make(map[string]chan struct{}),
	}, nil
}

func (f *RepositoryFetcher) repoLock(key string) chan struct{} {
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
func (f *RepositoryFetcher) Fetch(ctx context.Context, src spec.Source) (*CheckoutResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
				rev := localRevision(repoURL)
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
	endpoint, err := gitEndpoint(repoURL)
	if err != nil {
		return nil, err
	}
	var auth transport.AuthMethod
	if endpoint.Protocol == "ssh" {
		if f.sshAuth == nil || repoURL != f.sshRepo {
			return nil, errors.New("Git SSH source does not match the configured deploy key repository")
		}
		auth = f.sshAuth
	}

	remoteURL := repoURL
	name, githubURL := githubRepository(repoURL)
	githubApp := githubURL && f.githubApp != nil && f.githubApp.Allows(name)
	if githubApp {
		remoteURL = githubAppProtocol + "://github.com/" + name + ".git"
	}
	cacheHash := sha256.Sum256([]byte(remoteURL))
	repoKey := hex.EncodeToString(cacheHash[:12])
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

	if githubApp {
		if info, err := os.Lstat(f.cacheDir); err != nil || !info.IsDir() || info.Mode().Perm()&0o022 != 0 {
			return nil, errors.New("private Git requires a cache directory writable only by its owner")
		}
		if info, err := os.Lstat(worktree); !os.IsNotExist(err) && (err != nil || !info.IsDir() || info.Mode().Perm()&0o077 != 0) {
			return nil, errors.New("private Git checkout requires an owner-only cache directory")
		}
	}
	var repo *gogit.Repository
	if _, statErr := os.Lstat(gitDir); os.IsNotExist(statErr) {
		if err := os.RemoveAll(worktree); err != nil {
			return nil, fmt.Errorf("clear incomplete Git checkout: %w", err)
		}
		if githubApp {
			if err := os.Mkdir(worktree, 0o700); err != nil {
				return nil, fmt.Errorf("create private Git checkout: %w", err)
			}
		}
		repo, err = gogit.PlainInit(worktree, false)
	} else {
		repo, err = gogit.PlainOpen(worktree)
	}
	if err != nil {
		return nil, fmt.Errorf("open Git checkout: %w", err)
	}
	if githubApp {
		token, err := f.githubApp.Token(ctx, name)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil || token == "" {
			return nil, errors.New("could not obtain a GitHub App installation token for the repository")
		}
		auth = &githubAppAuth{path: "/" + name + ".git", token: token}
	}
	remote := gogit.NewRemote(repo.Storer, &config.RemoteConfig{Name: "origin", URLs: []string{remoteURL}})
	options := &gogit.FetchOptions{
		Auth: auth, Tags: gogit.NoTags, Prune: true,
		RefSpecs: []config.RefSpec{
			"+refs/heads/*:refs/remotes/origin/*", "+refs/tags/*:refs/tug/fetched-tags/*",
			"+HEAD:refs/remotes/origin/HEAD",
		},
	}
	err = remote.FetchContext(ctx, options)
	var missingDefault gogit.NoMatchingRefSpecError
	if targetRev != "HEAD" && errors.As(err, &missingDefault) {
		// A remote can advertise branches and tags without a default HEAD.
		options.RefSpecs = options.RefSpecs[:2]
		err = remote.FetchContext(ctx, options)
	}
	if err != nil && !errors.Is(err, gogit.NoErrAlreadyUpToDate) {
		if githubApp {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, errors.New("could not fetch the GitHub App repository")
		}
		return nil, fmt.Errorf("fetch Git repository: %w", err)
	}
	if err := updateTags(repo); err != nil {
		return nil, fmt.Errorf("update Git tags: %w", err)
	}
	hash, err := resolveRevision(repo, targetRev)
	if err != nil {
		return nil, fmt.Errorf("resolve Git revision %q: %w", targetRev, err)
	}
	checkout, err := repo.Worktree()
	if err != nil {
		return nil, fmt.Errorf("open Git worktree: %w", err)
	}
	if err := checkout.Checkout(&gogit.CheckoutOptions{Hash: *hash, Force: true}); err != nil {
		return nil, fmt.Errorf("check out Git revision %q: %w", targetRev, err)
	}

	manifestDir, err := sourcePath(worktree, subPath)
	if err != nil {
		return nil, fmt.Errorf("manifest path %q not found at %s: %w", subPath, hash, err)
	}

	leased = true
	return &CheckoutResult{
		WorktreeDir: worktree,
		ManifestDir: manifestDir,
		Revision:    hash.String(),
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

func localRevision(dir string) string {
	repo, err := gogit.PlainOpenWithOptions(dir, &gogit.PlainOpenOptions{DetectDotGit: true})
	if err != nil {
		return "local"
	}
	head, err := repo.Head()
	if err != nil {
		return "local"
	}
	return head.Hash().String()
}

func updateTags(repo *gogit.Repository) error {
	refs, err := repo.References()
	if err != nil {
		return err
	}
	var newTags []*plumbing.Reference
	err = refs.ForEach(func(ref *plumbing.Reference) error {
		name, fetched := strings.CutPrefix(ref.Name().String(), "refs/tug/fetched-tags/")
		if !fetched {
			return nil
		}
		tag := plumbing.NewTagReferenceName(name)
		current, err := repo.Reference(tag, false)
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			newTags = append(newTags, plumbing.NewHashReference(tag, ref.Hash()))
			return nil
		}
		if err != nil {
			return err
		}
		if current.Hash() != ref.Hash() {
			return fmt.Errorf("remote changed existing tag %q", name)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, tag := range newTags {
		if err := repo.Storer.SetReference(tag); err != nil {
			return err
		}
	}
	return nil
}

func resolveRevision(repo *gogit.Repository, revision string) (*plumbing.Hash, error) {
	if plumbing.IsHash(revision) {
		return peelCommit(repo, plumbing.NewHash(revision))
	}
	branch := strings.TrimPrefix(revision, "refs/heads/")
	if hash, err := repo.ResolveRevision(plumbing.Revision("refs/remotes/origin/" + branch)); err == nil || revision == "HEAD" {
		return hash, err
	}
	if tag, err := repo.Reference(plumbing.NewTagReferenceName(strings.TrimPrefix(revision, "refs/tags/")), true); err == nil {
		return peelCommit(repo, tag.Hash())
	}
	return repo.ResolveRevision(plumbing.Revision(revision))
}

func peelCommit(repo *gogit.Repository, hash plumbing.Hash) (*plumbing.Hash, error) {
	for {
		if _, err := repo.CommitObject(hash); err == nil {
			return &hash, nil
		}
		tag, err := repo.TagObject(hash)
		if err != nil {
			return nil, err
		}
		hash = tag.Target
	}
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
