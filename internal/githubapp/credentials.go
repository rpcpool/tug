// Package githubapp exchanges a GitHub App credential for repository-scoped tokens.
package githubapp

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const maxDocumentBytes = 1 << 20

var repositoryName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9._-]+$`)

type credentialID int64

func (id *credentialID) UnmarshalJSON(raw []byte) error {
	value := string(raw)
	if strings.HasPrefix(value, `"`) {
		var name string
		if err := json.Unmarshal(raw, &name); err != nil {
			return errors.New("GitHub credential ID must be a positive integer")
		}
		value = name
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != value {
		return errors.New("GitHub credential ID must be a positive integer")
	}
	*id = credentialID(n)
	return nil
}

type credentials struct {
	AppID          credentialID `json:"app_id"`
	InstallationID credentialID `json:"installation_id"`
	PrivateKey     string       `json:"private_key"`
	Repositories   []string     `json:"repositories"`
}

// LoadCredentials reads the operator's GitHub App credentials file.
func LoadCredentials(path string) (*Provider, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open GitHub App credentials file: %w", err)
	}
	defer file.Close()

	raw, err := readDocument(file)
	if err != nil {
		return nil, errors.New("read GitHub App credentials file failed or exceeded the size limit")
	}
	var cfg credentials
	if err := json.Unmarshal(raw, &cfg, json.RejectUnknownMembers(true)); err != nil {
		return nil, errors.New("invalid GitHub App credentials JSON")
	}
	if cfg.AppID == 0 || cfg.InstallationID == 0 {
		return nil, errors.New("GitHub App credentials require app_id and installation_id")
	}

	key, err := privateKey(cfg.PrivateKey)
	if err != nil {
		return nil, err
	}
	if len(cfg.Repositories) == 0 {
		return nil, errors.New("GitHub App credentials require at least one allowed repository")
	}
	repositories := make(map[string]*repositoryToken, len(cfg.Repositories))
	for i, entry := range cfg.Repositories {
		if !validRepository(entry) {
			return nil, fmt.Errorf("GitHub App repository %d must use owner/name format", i+1)
		}
		name := strings.ToLower(entry)
		if repositories[name] != nil {
			return nil, fmt.Errorf("GitHub App repository %d is duplicated", i+1)
		}
		repositories[name] = &repositoryToken{gate: make(chan struct{}, 1)}
	}
	return &Provider{
		appID:          strconv.FormatInt(int64(cfg.AppID), 10),
		installationID: int64(cfg.InstallationID),
		key:            key,
		repositories:   repositories,
		baseURL:        "https://api.github.com",
		client: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: refuseRedirect,
		},
		now: time.Now,
	}, nil
}

func validRepository(name string) bool {
	_, repo, _ := strings.Cut(name, "/")
	return repo != "." && repo != ".." && repositoryName.MatchString(name)
}

func privateKey(value string) (*rsa.PrivateKey, error) {
	invalid := errors.New("GitHub App private_key must be an unencrypted RSA PEM key of at least 2048 bits")
	block, rest := pem.Decode([]byte(value))
	if block == nil || len(strings.TrimSpace(string(rest))) > 0 || len(block.Headers) > 0 {
		return nil, invalid
	}

	var key *rsa.PrivateKey
	var err error
	switch block.Type {
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	case "PRIVATE KEY":
		var parsed any
		parsed, err = x509.ParsePKCS8PrivateKey(block.Bytes)
		key, _ = parsed.(*rsa.PrivateKey)
	}
	if err != nil || key == nil || key.N.BitLen() < 2048 {
		return nil, invalid
	}
	return key, nil
}

func readDocument(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxDocumentBytes+1))
	if err == nil && len(data) > maxDocumentBytes {
		err = errors.New("JSON document too large")
	}
	return data, err
}
