package git_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/pem"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/server"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/spec"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

func TestRepositoryFetcherSSHUsesOnlyConfiguredIdentityAndHost(t *testing.T) {
	t.Setenv("PATH", "")
	repo, err := gogit.PlainInit(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	commit := commitFile(t, worktree, "manifest over SSH")
	deployKey, deploySigner := testSSHKey(t)
	_, hostSigner := testSSHKey(t)
	_, wrongHostSigner := testSSHKey(t)
	otherHostKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherHostSigner, err := ssh.NewSignerFromKey(otherHostKey)
	if err != nil {
		t.Fatal(err)
	}
	var authorized atomic.Int32
	config := &ssh.ServerConfig{PublicKeyCallback: func(md ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		if md.User() == "git" && bytes.Equal(key.Marshal(), deploySigner.PublicKey().Marshal()) {
			authorized.Add(1)
			return nil, nil
		}
		return nil, io.ErrUnexpectedEOF
	}}
	config.AddHostKey(otherHostSigner)
	config.AddHostKey(hostSigner)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	endpoint := &transport.Endpoint{Protocol: "file", Path: worktree.Filesystem.Root()}
	loader := server.MapLoader{endpoint.String(): repo.Storer}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveSSHTestRepo(t, conn, config, loader, endpoint)
		}
	}()
	address := listener.Addr().String()
	sshRepo := "ssh://git@" + address + "/example.git"
	secrets := t.TempDir()
	keyFile := filepath.Join(secrets, "deploy-key")
	knownFile := filepath.Join(secrets, "known-hosts")
	if err := os.WriteFile(keyFile, deployKey, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, signer := range []ssh.Signer{wrongHostSigner, hostSigner} {
		line := knownhosts.Line([]string{address}, signer.PublicKey())
		if err := os.WriteFile(knownFile, []byte(line+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{
			RepositoryURL: sshRepo, KeyFile: keyFile, KnownHostsFile: knownFile,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fetcher.Fetch(t.Context(), spec.Source{RepoURL: sshRepo + "/different"}); err == nil || authorized.Load() != 0 {
			t.Fatalf("offered the SSH key to a different repository: %v", err)
		}
		checkout, err := fetcher.Fetch(t.Context(), spec.Source{RepoURL: sshRepo})
		if signer == wrongHostSigner {
			if err == nil || authorized.Load() != 0 {
				t.Fatalf("accepted a different host key: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		defer checkout.Release()
		if checkout.Revision != commit.String() || authorized.Load() != 1 {
			t.Fatalf("SSH checkout got commit %s and %d authentication attempts", checkout.Revision, authorized.Load())
		}
	}
}

func testSSHKey(t *testing.T) ([]byte, ssh.Signer) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ssh.MarshalPrivateKey(key, "test fixture")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(block), signer
}

func serveSSHTestRepo(t *testing.T, conn net.Conn, config *ssh.ServerConfig, loader server.Loader, endpoint *transport.Endpoint) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, channels, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(requests)
	channel, ok := <-channels
	if !ok {
		return
	}
	ch, requests, err := channel.Accept()
	if err != nil {
		return
	}
	defer ch.Close()
	req, ok := <-requests
	if !ok {
		return
	}
	var command struct{ Command string }
	if req.Type != "exec" || ssh.Unmarshal(req.Payload, &command) != nil || command.Command != "git-upload-pack '/example.git'" {
		_ = req.Reply(false, nil)
		return
	}
	_ = req.Reply(true, nil)
	upload, err := server.NewServer(loader).NewUploadPackSession(endpoint, nil)
	if err == nil {
		defer upload.Close()
		refs, err := upload.AdvertisedReferences()
		if err == nil {
			err = refs.Encode(ch)
		}
		if err == nil {
			request := packp.NewUploadPackRequest()
			if err = request.Decode(ch); err == nil {
				response, err := upload.UploadPack(t.Context(), request)
				if err == nil {
					err = response.Encode(ch)
				}
				if err != nil {
					t.Error(err)
				}
			}
		}
	}
	_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{}))
}
