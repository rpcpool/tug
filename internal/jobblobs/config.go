// Package jobblobs adds Sigstore verification to opted-in Nomad tasks.
package jobblobs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

var (
	sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	repository    = regexp.MustCompile(`^[a-z0-9]+(?:(?:[.]|_{1,2}|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[.]|_{1,2}|-+)[a-z0-9]+)*)*$`)
	hostName      = regexp.MustCompile(`^[a-z0-9]+(?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9]+(?:[a-z0-9-]*[a-z0-9])?)*$`)
)

// Config contains the trusted verifier image and allowed signing identities.
type Config struct {
	image   string
	signers map[string]signer
	digest  string
}

type configDocument struct {
	Image   string            `json:"image"`
	Signers map[string]signer `json:"signers"`
}

type signer struct {
	Identity string `json:"certificate_identity,omitempty"`
	Pattern  string `json:"certificate_identity_regexp,omitempty"`
	Issuer   string `json:"certificate_oidc_issuer"`
}

// Parse loads binary verification settings from trusted controller configuration.
func Parse(raw string) (Config, error) {
	if strings.TrimSpace(raw) == "" {
		return Config{}, nil
	}
	var document *configDocument
	if err := json.Unmarshal([]byte(raw), &document, json.RejectUnknownMembers(true)); err != nil {
		return Config{}, fmt.Errorf("parse binary verification config: %w", err)
	}
	if document == nil || !validImage(document.Image) {
		return Config{}, errors.New("binary verification image must be fully qualified and pinned by a lowercase SHA-256 digest")
	}
	if len(document.Signers) == 0 {
		return Config{}, errors.New("binary verification requires at least one trusted signer")
	}
	for name, signer := range document.Signers {
		if !literalToken(name) {
			return Config{}, errors.New("binary verification signer names must be literal nonempty tokens")
		}
		if err := signer.validate(); err != nil {
			return Config{}, fmt.Errorf("binary verification signer %q: %w", name, err)
		}
	}
	canonical, err := json.Marshal(document, json.Deterministic(true))
	if err != nil {
		return Config{}, fmt.Errorf("hash binary verification config: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return Config{image: document.Image, signers: document.Signers, digest: hex.EncodeToString(sum[:])}, nil
}

// Digest identifies the effective binary verification configuration.
func (c Config) Digest() string { return c.digest }

func literalToken(value string) bool {
	return value != "" && !strings.Contains(value, "${") && strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func (s signer) validate() error {
	if (s.Identity == "") == (s.Pattern == "") {
		return errors.New("set exactly one certificate_identity or certificate_identity_regexp")
	}
	if s.Identity != "" && !literalToken(s.Identity) {
		return errors.New("certificate_identity must be literal")
	}
	if s.Pattern != "" {
		if _, err := regexp.Compile(s.Pattern); err != nil || strings.Contains(s.Pattern, "${") ||
			strings.IndexFunc(s.Pattern, unicode.IsControl) >= 0 {
			return errors.New("certificate_identity_regexp must be a valid literal regular expression")
		}
	}
	issuer, err := url.Parse(s.Issuer)
	if err != nil || !literalToken(s.Issuer) || issuer.Scheme != "https" || issuer.Hostname() == "" ||
		issuer.User != nil || strings.ContainsAny(s.Issuer, "?#") {
		return errors.New("certificate_oidc_issuer must be an exact HTTPS issuer URL")
	}
	return nil
}

func validImage(image string) bool {
	name, digest, pinned := strings.Cut(image, "@sha256:")
	host, repo, qualified := strings.Cut(name, "/")
	if !pinned || !sha256Pattern.MatchString(digest) || !qualified || !repository.MatchString(repo) {
		return false
	}
	registry, err := url.Parse("https://" + host)
	if err != nil || registry.Host != host || registry.User != nil || strings.ContainsAny(host, "?#%") {
		return false
	}
	port := registry.Port()
	if port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return false
		}
	} else if strings.HasSuffix(host, ":") {
		return false
	}
	hostname := registry.Hostname()
	if strings.HasPrefix(host, "[") {
		return strings.Contains(hostname, ":") && net.ParseIP(hostname) != nil
	}
	return hostName.MatchString(hostname) &&
		(strings.Contains(hostname, ".") || hostname == "localhost" || port != "")
}
