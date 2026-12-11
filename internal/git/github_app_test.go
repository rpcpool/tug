package git

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/client"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/go-git/go-git/v5/plumbing/transport/server"
	"github.com/rpcpool/triton/internal/spec"
)

const stubGitHubToken = "installation-token-test-value"

type testGitHubTokens struct{ minted []string }

func (*testGitHubTokens) Allows(repo string) bool { return strings.EqualFold(repo, "Owner/Private") }

func (p *testGitHubTokens) Token(_ context.Context, repo string) (string, error) {
	p.minted = append(p.minted, repo)
	return stubGitHubToken, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGitHubRepositoryURL(t *testing.T) {
	for input, expected := range map[string]string{
		"https://github.com/Owner/Private.git":            "Owner/Private",
		"https://github.com/Owner/Private":                "Owner/Private",
		"http://github.com/Owner/Private":                 "",
		"https://github.com:443/Owner/Private":            "",
		"https://github.com.example.test/Owner/Private":   "",
		"https://github.com@elsewhere.test/Owner/Private": "",
		"https://github.com/Owner/Private/other":          "",
		"https://github.com/Owner/%50rivate":              "",
		"https://github.com/Owner/Private?":               "",
		"https://github.com/Owner/Private#":               "",
		"https://github.com/Owner/..":                     "",
		githubAppProtocol + "://github.com/Owner/Private": "",
	} {
		got, ok := githubRepository(input)
		if got != expected || ok != (expected != "") {
			t.Errorf("githubRepository(%q) = %q, %t, want %q", input, got, ok, expected)
		}
	}
}

func TestGitHubAppAuthOnlySendsCredentialsToMatchingSmartHTTPRead(t *testing.T) {
	auth := &githubAppAuth{path: "/Owner/Private.git", token: stubGitHubToken}
	for _, tc := range []struct {
		method, host, path string
		wantAuth           bool
	}{
		{"GET", "github.com", "/Owner/Private.git/info/refs?service=git-upload-pack", true},
		{"POST", "github.com", "/Owner/Private.git/git-upload-pack", true},
		{"GET", "github.com", "/Owner/Other.git/info/refs?service=git-upload-pack", false},
		{"GET", "elsewhere.test", "/Owner/Private.git/info/refs?service=git-upload-pack", false},
		{"GET", "github.com", "/Owner/Private.git/info/refs?service=git-receive-pack", false},
		{"POST", "github.com", "/Owner/Private.git/git-receive-pack", false},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, "https://"+tc.host+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		auth.SetAuth(req)
		user, _, authorized := req.BasicAuth()
		if authorized != tc.wantAuth || (authorized && user != "x-access-token") {
			t.Errorf("unexpected auth decision for %s %s: %t", tc.method, req.URL, authorized)
		}
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", auth, auth, auth), stubGitHubToken) {
		t.Fatal("auth formatting exposes the installation token")
	}
}

func TestGitHubAppFetchChecksOutPrivateRepository(t *testing.T) {
	const fixture = `job "example" {}`
	const repoPath = "/Owner/Private.git"
	origin := t.TempDir()
	repo, err := gogit.PlainInit(origin, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(origin, "example.nomad.hcl"), []byte(fixture), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("example.nomad.hcl"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("example", &gogit.CommitOptions{Author: &object.Signature{Name: "Test", Email: "test@example.org"}})
	if err != nil {
		t.Fatal(err)
	}
	session, err := server.NewServer(localRepositoryLoader{}).NewUploadPackSession(&transport.Endpoint{Path: origin}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	var routes []string
	httpClient := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		user, password, ok := req.BasicAuth()
		if !ok || user != "x-access-token" || password != stubGitHubToken || req.URL.User != nil || req.URL.Scheme != "https" || req.URL.Host != "github.com" {
			t.Fatal("unexpected private Git request credentials or origin")
		}
		route := req.Method + " " + req.URL.RequestURI()
		routes = append(routes, route)
		var body bytes.Buffer
		contentType := "application/x-git-upload-pack-result"
		switch route {
		case "GET " + repoPath + "/info/refs?service=git-upload-pack":
			refs, err := session.AdvertisedReferencesContext(req.Context())
			if err != nil {
				return nil, err
			}
			refs.Prefix = [][]byte{[]byte("# service=git-upload-pack"), pktline.Flush}
			if err := refs.Encode(&body); err != nil {
				return nil, err
			}
			contentType = "application/x-git-upload-pack-advertisement"
		case "POST " + repoPath + "/git-upload-pack":
			defer req.Body.Close()
			request := packp.NewUploadPackRequest()
			if err := request.UploadRequest.Decode(req.Body); err != nil {
				return nil, err
			}
			result, err := session.UploadPack(req.Context(), request)
			if err != nil {
				return nil, err
			}
			if err := result.Encode(&body); err != nil {
				return nil, err
			}
		default:
			t.Fatalf("unexpected Git protocol route %q", route)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(&body), Request: req}, nil
	})}
	oldTransport := client.Protocols[githubAppProtocol]
	client.InstallProtocol(githubAppProtocol, newGitHubAppTransport(httpClient))
	t.Cleanup(func() { client.InstallProtocol(githubAppProtocol, oldTransport) })

	provider := &testGitHubTokens{}
	fetcher, err := NewRepositoryFetcherWithGitHubApp(filepath.Join(t.TempDir(), "cache"), SSHConfig{}, provider)
	if err != nil {
		t.Fatal(err)
	}
	checkout, err := fetcher.Fetch(t.Context(), spec.Source{RepoURL: "https://github.com/Owner/Private.git"})
	if err != nil {
		t.Fatal(err)
	}
	defer checkout.Release()
	file, err := os.ReadFile(filepath.Join(checkout.ManifestDir, "example.nomad.hcl"))
	if err != nil || checkout.Revision != commit.String() || string(file) != fixture || !slices.Equal(provider.minted, []string{"Owner/Private"}) {
		t.Fatal("private Git fetch did not check out the expected manifest and revision")
	}
	if len(routes) != 2 {
		t.Fatalf("expected reference discovery and pack download, got %v", routes)
	}
}

func TestGitHubAppFetchRejectsRedirectsWithoutLeakingCredential(t *testing.T) {
	for _, redirected := range []string{
		"https://github.com/Owner/Different.git/info/refs",
		"https://elsewhere.test/Owner/Private.git/info/refs",
	} {
		t.Run(redirected, func(t *testing.T) {
			var protectedRequests, anonymousRequests int
			protectedHTTP := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				protectedRequests++
				if req.URL.Scheme != "https" || req.URL.Host != "github.com" || req.URL.Path != "/Owner/Private.git/info/refs" || req.URL.User != nil {
					t.Fatal("credential path reached an unexpected HTTPS destination")
				}
				user, password, ok := req.BasicAuth()
				if !ok || user != "x-access-token" || password != stubGitHubToken {
					t.Fatal("GitHub discovery did not use the installation token header")
				}
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{
					"Location": {redirected + "?sentinel=" + stubGitHubToken},
				}, Body: http.NoBody, Request: req}, nil
			})}
			anonymousHTTP := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				anonymousRequests++
				if req.Header.Get("Authorization") != "" {
					t.Fatal("anonymous Git request included authorization")
				}
				if anonymousRequests == 1 {
					location := (&url.URL{Scheme: "https", Host: "github.com", Path: "/Owner/Public.git/info/refs"}).String()
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {location}}, Body: http.NoBody, Request: req}, nil
				}
				return &http.Response{StatusCode: http.StatusUnauthorized, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("private")), Request: req}, nil
			})}
			oldProtected, oldHTTPS := client.Protocols[githubAppProtocol], client.Protocols["https"]
			client.InstallProtocol(githubAppProtocol, newGitHubAppTransport(protectedHTTP))
			client.InstallProtocol("https", githttp.NewClient(anonymousHTTP))
			t.Cleanup(func() {
				client.InstallProtocol(githubAppProtocol, oldProtected)
				client.InstallProtocol("https", oldHTTPS)
			})
			cache := t.TempDir()
			if err := os.Chmod(cache, 0o700); err != nil {
				t.Fatal(err)
			}
			provider := &testGitHubTokens{}
			fetcher, err := NewRepositoryFetcherWithGitHubApp(cache, SSHConfig{}, provider)
			if err != nil {
				t.Fatal(err)
			}
			source := spec.Source{RepoURL: "https://github.com/Owner/Private"}
			if _, err := fetcher.Fetch(t.Context(), source); err == nil || err.Error() != "could not fetch the GitHub App repository" {
				t.Fatal("expected a redacted GitHub App redirect failure")
			}
			if protectedRequests != 1 || anonymousRequests != 0 || !slices.Equal(provider.minted, []string{"Owner/Private"}) {
				t.Fatalf("unexpected protected fetch behavior: %d protected requests, %d anonymous requests, %d mints", protectedRequests, anonymousRequests, len(provider.minted))
			}
			if _, err := fetcher.Fetch(t.Context(), spec.Source{RepoURL: githubAppProtocol + "://github.com/Owner/Private.git"}); err == nil || !strings.Contains(err.Error(), "unsupported Git transport") {
				t.Fatal("a manifest could select the internal transport")
			}
			anonymous, err := NewRepositoryFetcher(cache, SSHConfig{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := anonymous.Fetch(t.Context(), source); err == nil || anonymousRequests != 2 {
				t.Fatal("anonymous fetch did not keep its ordinary redirect behavior")
			}
			configs, err := filepath.Glob(filepath.Join(cache, "*", ".git", "config"))
			if err != nil || len(configs) != 2 {
				t.Fatal("private and anonymous fetches did not use separate caches")
			}
			for _, path := range configs {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(data), stubGitHubToken) || strings.Contains(string(data), githubAppProtocol) {
					t.Fatal("cache configuration records private transport data")
				}
			}
		})
	}
}
