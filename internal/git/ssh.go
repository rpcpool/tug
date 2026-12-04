package git

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing/transport"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"golang.org/x/crypto/ssh"
)

// SSHConfig limits a deploy key to one repository and its verified host keys.
type SSHConfig struct {
	RepositoryURL  string
	KeyFile        string
	KnownHostsFile string
}

func (cfg SSHConfig) auth() (transport.AuthMethod, error) {
	if cfg == (SSHConfig{}) {
		return nil, nil
	}
	endpoint, err := gitEndpoint(cfg.RepositoryURL)
	if err != nil || endpoint.Protocol != "ssh" || cfg.KeyFile == "" || cfg.KnownHostsFile == "" {
		return nil, errors.New("Git SSH requires one SSH repository URL, key file, and known hosts file")
	}
	user := endpoint.User
	if user == "" {
		user = gitssh.DefaultUsername
	}
	keys, err := gitssh.NewPublicKeysFromFile(user, cfg.KeyFile, "")
	if err != nil {
		return nil, errors.New("could not read the configured Git SSH key file")
	}
	hosts, err := gitssh.NewKnownHostsDb(cfg.KnownHostsFile)
	if err != nil {
		return nil, errors.New("could not read the configured Git SSH known hosts file")
	}
	port := endpoint.Port
	if port == 0 {
		port = 22
	}
	address := net.JoinHostPort(strings.Trim(endpoint.Host, "[]"), strconv.Itoa(port))
	keys.HostKeyAlgorithms = hosts.HostKeyAlgorithms(address)
	if len(keys.HostKeyAlgorithms) == 0 {
		return nil, errors.New("Git SSH repository host has no configured host key")
	}
	keys.HostKeyCallback = hosts.HostKeyCallback()
	return &sshDeployKey{PublicKeys: keys}, nil
}

type sshDeployKey struct{ *gitssh.PublicKeys }

func (k *sshDeployKey) ClientConfig() (*ssh.ClientConfig, error) {
	cfg, err := k.PublicKeys.ClientConfig()
	if err == nil {
		cfg.Timeout = 10 * time.Second
	}
	return cfg, err
}

func gitEndpoint(raw string) (*transport.Endpoint, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("Git repository URL is required")
	}
	endpoint, err := transport.NewEndpoint(raw)
	if err != nil {
		return nil, errors.New("invalid Git repository URL")
	}
	if endpoint.Password != "" || (endpoint.Protocol != "ssh" && endpoint.User != "") {
		return nil, errors.New("Git repository URLs must omit credentials")
	}
	switch endpoint.Protocol {
	case "file":
		return endpoint, nil
	case "http", "https", "ssh", "git":
		if endpoint.Host == "" || strings.ContainsAny(endpoint.Path, "?#") {
			return nil, errors.New("Git repository URLs require a host and must omit the query and fragment")
		}
		return endpoint, nil
	default:
		return nil, errors.New("unsupported Git transport")
	}
}
