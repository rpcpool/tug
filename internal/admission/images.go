package admission

import (
	"context"
	"errors"
	"iter"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/hashicorp/nomad/api"
)

const imageVerificationTimeout = 30 * time.Second

var (
	registryHostname = regexp.MustCompile(`^[a-z0-9]+(?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9]+(?:[a-z0-9-]*[a-z0-9])?)*$`)
	imageRepository  = regexp.MustCompile(`^[a-z0-9]+(?:(?:[.]|_{1,2}|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[.]|_{1,2}|-+)[a-z0-9]+)*)*$`)
	imageSHA256      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ImageRule requires a trusted signature on matching container image digests.
type ImageRule struct {
	Match                 Match  `json:"match"`
	ImagePrefix           string `json:"image_prefix"`
	CertificateIdentity   string `json:"certificate_identity"`
	CertificateOIDCIssuer string `json:"certificate_oidc_issuer"`
}

func (r ImageRule) validate() error {
	prefix, hasSlash := strings.CutSuffix(r.ImagePrefix, "/")
	registry, repo, hasRepo := strings.Cut(prefix, "/")
	if !hasSlash || !validRegistry(registry) || (hasRepo && !imageRepository.MatchString(repo)) {
		return errors.New("image_prefix must be a lowercase registry or repository path ending in / and include an explicit registry")
	}
	if !validIdentity(r.CertificateIdentity) {
		return errors.New("certificate_identity must be an exact nonempty signer identity")
	}
	issuer, err := url.Parse(r.CertificateOIDCIssuer)
	if err != nil || !validIdentity(r.CertificateOIDCIssuer) || issuer.Scheme != "https" ||
		issuer.Hostname() == "" || issuer.User != nil || strings.ContainsAny(r.CertificateOIDCIssuer, "?#") {
		return errors.New("certificate_oidc_issuer must be an exact HTTPS issuer URL")
	}
	return nil
}

func validIdentity(value string) bool {
	return value != "" && strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func validRegistry(registry string) bool {
	parsed, err := url.Parse("https://" + registry)
	if err != nil || parsed.Host != registry || parsed.User != nil || parsed.Path != "" ||
		strings.ContainsAny(registry, "?#%") {
		return false
	}
	if port := parsed.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return false
		}
	} else if strings.HasSuffix(registry, ":") {
		return false
	}
	host := parsed.Hostname()
	if strings.HasPrefix(registry, "[") {
		return strings.Contains(host, ":") && net.ParseIP(host) != nil
	}
	return registryHostname.MatchString(host) &&
		(strings.Contains(host, ".") || host == "localhost" || parsed.Port() != "")
}

func digestPinnedImage(image string) bool {
	name, digest, ok := strings.Cut(image, "@sha256:")
	_, repo, hasRepo := strings.Cut(name, "/")
	return ok && hasRepo && imageRepository.MatchString(repo) && imageSHA256.MatchString(digest)
}

// ConfigureCosign locates the verifier in the operator's PATH.
func (c *Config) ConfigureCosign() error {
	if !c.ChecksImages() {
		return nil
	}
	path, err := exec.LookPath("cosign")
	if err != nil || !filepath.IsAbs(path) {
		return errors.New("Cosign image verification requires cosign in an absolute directory on PATH")
	}
	c.cosignPath = path
	return nil
}

type imageVerification struct {
	image    string
	identity string
	issuer   string
}

// ChecksJobImages reports whether any selected group has a declared or generated container image.
func (c Config) ChecksJobImages(target Context, job *api.Job) bool {
	for range c.jobImages(target, job) {
		return true
	}
	return false
}

func isImageDriver(driver string) bool {
	return driver == "docker" || driver == "podman"
}

type imageCandidate struct {
	reference string
	err       error
}

func (c Config) jobImages(target Context, job *api.Job) iter.Seq2[[]ImageRule, imageCandidate] {
	return func(yield func([]ImageRule, imageCandidate) bool) {
		if job == nil || !c.ChecksImages() {
			return
		}
		for _, group := range job.TaskGroups {
			var rules []ImageRule
			for _, rule := range c.images {
				if rule.Match.Matches(target, job, group) {
					rules = append(rules, rule)
				}
			}
			if len(rules) == 0 {
				continue
			}
			for image := range groupImages(group) {
				if !yield(rules, image) {
					return
				}
			}
		}
	}
}

func groupImages(group *api.TaskGroup) iter.Seq[imageCandidate] {
	return func(yield func(imageCandidate) bool) {
		declaredConnectTask := slices.ContainsFunc(group.Tasks, isDeclaredConnectTask)
		for _, service := range group.Services {
			if service == nil || service.Connect == nil {
				continue
			}
			connect := service.Connect
			if connect.SidecarService == nil && (connect.Native || connect.Gateway == nil) {
				continue
			}
			if declaredConnectTask {
				yield(imageCandidate{err: errors.New("cannot determine Connect task images with predeclared proxy or gateway tasks; configure them through connect.sidecar_task")})
				return
			}
			override := connect.SidecarTask
			if override != nil && override.Driver != "" && !isImageDriver(override.Driver) {
				continue
			}
			// Nomad defaults to Docker or Podman and resolves the Envoy image on the client.
			image := ""
			if override != nil {
				image, _ = override.Config["image"].(string)
			}
			if image == "" || strings.Contains(image, "${") {
				yield(imageCandidate{err: errors.New("Connect sidecar or gateway requires a literal digest-pinned image in connect.sidecar_task.config.image")})
				return
			}
			if !yield(imageCandidate{reference: image}) {
				return
			}
		}
		for _, task := range group.Tasks {
			if task != nil && isImageDriver(task.Driver) {
				image, _ := task.Config["image"].(string)
				if !yield(imageCandidate{reference: image}) {
					return
				}
			}
		}
	}
}

func isDeclaredConnectTask(task *api.Task) bool {
	if task == nil {
		return false
	}
	kind, name, _ := strings.Cut(task.Kind, ":")
	switch kind {
	case "connect-proxy", "connect-ingress", "connect-terminating", "connect-mesh":
		return name != ""
	default:
		return false
	}
}

// VerifyImages requires an authorized image and signature for each container task in selected groups.
func (c Config) VerifyImages(ctx context.Context, target Context, job *api.Job) error {
	return c.verifyImages(ctx, target, job, runCosign)
}

func (c Config) verifyImages(ctx context.Context, target Context, job *api.Job, run cosignRunner) error {
	if !c.ChecksImages() || job == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, imageVerificationTimeout)
	defer cancel()
	verified := make(map[imageVerification]struct{})
	for rules, candidate := range c.jobImages(target, job) {
		if candidate.err != nil {
			return candidate.err
		}
		image := candidate.reference
		matched := false
		for _, rule := range rules {
			if !strings.HasPrefix(image, rule.ImagePrefix) {
				continue
			}
			matched = true
			if !digestPinnedImage(image) {
				return errors.New("matching container image must be pinned by a lowercase SHA-256 digest")
			}
			if c.cosignPath == "" {
				return errors.New("Cosign image verification requires a configured executable")
			}
			check := imageVerification{image: image, identity: rule.CertificateIdentity, issuer: rule.CertificateOIDCIssuer}
			if _, ok := verified[check]; ok {
				continue
			}
			if err := check.verify(ctx, c.cosignPath, run); err != nil {
				return err
			}
			verified[check] = struct{}{}
		}
		if !matched {
			return errors.New("container image repository must match a configured Cosign image prefix")
		}
	}
	return nil
}

type cosignRunner func(ctx context.Context, path string, args, env []string) error

func (v imageVerification) verify(ctx context.Context, path string, run cosignRunner) error {
	args := []string{"verify",
		"--certificate-identity=" + v.identity,
		"--certificate-oidc-issuer=" + v.issuer,
		"--", v.image,
	}
	if err := run(ctx, path, args, cosignEnvironment()); err != nil {
		switch ctx.Err() {
		case context.DeadlineExceeded:
			return errors.New("Cosign image verification timed out")
		case context.Canceled:
			return errors.New("Cosign image verification was canceled")
		default:
			return errors.New("Cosign image signature verification failed")
		}
	}
	return nil
}

func runCosign(ctx context.Context, path string, args, env []string) error {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = env
	return cmd.Run()
}

func cosignEnvironment() []string {
	env := make([]string, 0, 16)
	for _, name := range []string{
		"PATH", "HOME", "DOCKER_CONFIG", "REGISTRY_AUTH_FILE", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
		"TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
		"http_proxy", "https_proxy", "no_proxy",
	} {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}
