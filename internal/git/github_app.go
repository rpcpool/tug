package git

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/go-git/go-git/v5/plumbing/transport"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
)

// GitHubAppTokenProvider provides repository-scoped installation tokens.
type GitHubAppTokenProvider interface {
	Allows(repository string) bool
	Token(ctx context.Context, repository string) (string, error)
}

const githubAppProtocol = "tug-github-app"

var githubRepositoryName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]*/[a-zA-Z0-9_.-]+$`)

func githubRepository(raw string) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host != "github.com" || u.User != nil ||
		strings.ContainsAny(raw, "%?#") || !strings.HasPrefix(u.Path, "/") {
		return "", false
	}
	name := strings.TrimSuffix(strings.TrimPrefix(u.Path, "/"), ".git")
	_, repo, _ := strings.Cut(name, "/")
	if !githubRepositoryName.MatchString(name) || repo == "." || repo == ".." {
		return "", false
	}
	return name, true
}

type githubAppAuth struct {
	path  string
	token string
}

func (*githubAppAuth) Name() string       { return "github-app" }
func (a *githubAppAuth) String() string   { return a.Name() }
func (a *githubAppAuth) GoString() string { return a.Name() }

func (a *githubAppAuth) SetAuth(req *http.Request) {
	if req.URL.Scheme != "https" || req.URL.Host != "github.com" || req.URL.User != nil ||
		req.URL.RawPath != "" || req.URL.Fragment != "" {
		return
	}
	discovery := req.Method == http.MethodGet && req.URL.Path == a.path+"/info/refs" &&
		req.URL.RawQuery == "service=git-upload-pack"
	fetch := req.Method == http.MethodPost && req.URL.Path == a.path+"/git-upload-pack" && req.URL.RawQuery == ""
	if discovery || fetch {
		req.SetBasicAuth("x-access-token", a.token)
	}
}

type githubAppTransport struct{ https transport.Transport }

func newGitHubAppTransport(client *http.Client) githubAppTransport {
	return githubAppTransport{https: githttp.NewClientWithOptions(client, &githttp.ClientOptions{
		RedirectPolicy: githttp.NoFollowRedirects,
	})}
}

func (t githubAppTransport) NewUploadPackSession(endpoint *transport.Endpoint, auth transport.AuthMethod) (transport.UploadPackSession, error) {
	credential, ok := auth.(*githubAppAuth)
	if !ok || credential == nil || endpoint.Host != "github.com" || endpoint.Path != credential.path ||
		endpoint.Port != 0 || endpoint.User != "" || endpoint.Password != "" || endpoint.InsecureSkipTLS {
		return nil, errors.New("GitHub App transport requires the configured HTTPS repository")
	}
	secure := *endpoint
	secure.Protocol = "https"
	return t.https.NewUploadPackSession(&secure, credential)
}

func (githubAppTransport) NewReceivePackSession(*transport.Endpoint, transport.AuthMethod) (transport.ReceivePackSession, error) {
	return nil, errors.New("GitHub App transport only supports reading repositories")
}
