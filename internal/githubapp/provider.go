package githubapp

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const refreshBefore = time.Minute

type repositoryToken struct {
	gate    chan struct{}
	token   string
	expires time.Time
}

// Provider creates and caches read-only GitHub App tokens for allowed repositories.
type Provider struct {
	appID          string
	installationID int64
	key            *rsa.PrivateKey
	repositories   map[string]*repositoryToken
	baseURL        string
	client         *http.Client
	now            func() time.Time
}

// Allows reports whether a repository in owner/name form is configured.
func (p *Provider) Allows(repository string) bool {
	return p != nil && validRepository(repository) && p.repositories[strings.ToLower(repository)] != nil
}

// Token returns a current installation token scoped to this repository's contents.
func (p *Provider) Token(ctx context.Context, repository string) (string, error) {
	if !p.Allows(repository) {
		return "", errors.New("repository is outside the GitHub App allowlist")
	}
	repository = strings.ToLower(repository)

	cache := p.repositories[repository]
	select {
	case cache.gate <- struct{}{}:
		defer func() { <-cache.gate }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if cache.expires.After(p.now().Add(refreshBefore)) {
		return cache.token, nil
	}

	token, err := p.issue(ctx, repository)
	if err != nil {
		return "", err
	}
	cache.token, cache.expires = token.Token, token.ExpiresAt
	return token.Token, nil
}

type installation struct {
	ID      int64 `json:"id"`
	Account struct {
		Login string `json:"login"`
	} `json:"account"`
}

type tokenRequest struct {
	Repositories []string          `json:"repositories"`
	Permissions  map[string]string `json:"permissions"`
}

type tokenResponse struct {
	Token        string            `json:"token"`
	ExpiresAt    time.Time         `json:"expires_at"`
	Permissions  map[string]string `json:"permissions"`
	Repositories []struct {
		FullName string `json:"full_name"`
	} `json:"repositories"`
}

func (p *Provider) issue(ctx context.Context, repository string) (tokenResponse, error) {
	jwt, err := p.appJWT(p.now())
	if err != nil {
		return tokenResponse{}, err
	}
	owner, name, _ := strings.Cut(repository, "/")
	var current installation
	if err := p.request(ctx, http.MethodGet, "/repos/"+repository+"/installation", jwt, nil, http.StatusOK, &current); err != nil {
		return tokenResponse{}, fmt.Errorf("look up GitHub App repository installation: %w", err)
	}
	if current.ID != p.installationID || !strings.EqualFold(current.Account.Login, owner) {
		return tokenResponse{}, errors.New("repository belongs to a different GitHub App installation or owner")
	}

	input, err := json.Marshal(tokenRequest{
		Repositories: []string{name},
		Permissions:  map[string]string{"contents": "read"},
	})
	if err != nil {
		return tokenResponse{}, errors.New("encode GitHub App token request")
	}
	path := "/app/installations/" + strconv.FormatInt(p.installationID, 10) + "/access_tokens"
	var response tokenResponse
	if err := p.request(ctx, http.MethodPost, path, jwt, input, http.StatusCreated, &response); err != nil {
		return tokenResponse{}, fmt.Errorf("create GitHub App installation token: %w", err)
	}
	if !response.validScope(repository) {
		return tokenResponse{}, errors.New("GitHub App installation token has an unexpected repository or permission scope")
	}
	now := p.now()
	if response.Token == "" || strings.IndexFunc(response.Token, func(r rune) bool { return r < '!' || r > '~' }) >= 0 ||
		!response.ExpiresAt.After(now) || response.ExpiresAt.After(now.Add(65*time.Minute)) {
		return tokenResponse{}, errors.New("GitHub App returned an invalid token or expiration")
	}
	return response, nil
}

func (r tokenResponse) validScope(repository string) bool {
	// GitHub may omit scope fields. The request always supplies both restrictions.
	if r.Repositories != nil && (len(r.Repositories) != 1 || !strings.EqualFold(r.Repositories[0].FullName, repository)) {
		return false
	}
	if r.Permissions != nil && r.Permissions["contents"] != "read" {
		return false
	}
	for name, access := range r.Permissions {
		if (name != "contents" && name != "metadata") || access != "read" {
			return false
		}
	}
	return true
}

func (p *Provider) appJWT(now time.Time) (string, error) {
	const header = `{"alg":"RS256","typ":"JWT"}`
	claims := fmt.Sprintf(`{"iss":"%s","iat":%d,"exp":%d}`, p.appID, now.Add(-time.Minute).Unix(), now.Add(5*time.Minute).Unix())
	encode := base64.RawURLEncoding.EncodeToString
	unsigned := encode([]byte(header)) + "." + encode([]byte(claims))
	digest := sha256.Sum256([]byte(unsigned))
	signature, err := rsa.SignPKCS1v15(rand.Reader, p.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", errors.New("sign GitHub App JWT")
	}
	return unsigned + "." + encode(signature), nil
}

func refuseRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func (p *Provider) request(ctx context.Context, method, path, jwt string, body []byte, status int, response any) error {
	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return errors.New("create GitHub API request")
	}
	req.Header.Set("Authorization", "Bearer "+jwt)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	res, err := p.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var timedOut net.Error
		if errors.As(err, &timedOut) && timedOut.Timeout() {
			return errors.New("GitHub API request timed out")
		}
		return errors.New("GitHub API request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		return fmt.Errorf("GitHub API returned HTTP %d", res.StatusCode)
	}
	data, err := readDocument(res.Body)
	if err != nil || json.Unmarshal(data, response) != nil {
		return errors.New("invalid GitHub API response")
	}
	return nil
}
