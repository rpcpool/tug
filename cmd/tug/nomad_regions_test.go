package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/operator"
)

func TestRegionalJobClientUsesItsTokenAndParserNamespace(t *testing.T) {
	t.Setenv("NOMAD_TOKEN", "default-client")
	t.Setenv("NOMAD_HTTP_AUTH", "default-user:default-password")
	dst := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("regional client followed a redirect")
	}))
	defer dst.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Nomad-Token") != "regional-client" || r.Header.Get("Authorization") != "" {
			t.Error("regional client used incorrect credentials")
		}
		if r.URL.Path != "/v1/jobs/parse" || r.URL.Query().Get("region") != "west" ||
			r.URL.Query().Get("namespace") != "staging" {
			t.Errorf("unexpected regional parse request %s", r.URL)
		}
		http.Redirect(w, r, dst.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	tokenPath := filepath.Join(t.TempDir(), "region.token")
	if err := os.WriteFile(tokenPath, []byte("regional-client\n"), 0600); err != nil {
		t.Fatal(err)
	}
	regions, err := json.Marshal(map[string]nomadJobRegion{
		"west": {Address: server.URL, Namespace: "staging", TokenFile: tokenPath},
	})
	if err != nil {
		t.Fatal(err)
	}
	clients, err := newRegionalNomadClients("east", string(regions))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clients["west"].jobs.ParseHCL("job \"example\" {}", false); err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("expected an HTTP 307 error, got %v", err)
	}
}

func TestRegionalJobClientsRejectMissingOrInvalidCredentials(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "missing.token")
	regions, err := json.Marshal(map[string]nomadJobRegion{
		"west": {Address: "https://nomad.example.com", TokenFile: tokenPath},
	})
	if err != nil {
		t.Fatal(err)
	}
	if clients, err := newRegionalNomadClients("east", string(regions)); err == nil || len(clients) != 0 {
		t.Fatalf("expected missing token file to fail startup, got %v, %v", clients, err)
	}
	if clients, err := newRegionalNomadClients("east", `{"west":{"address":"https://nomad.example.com","token":"inline-secret"}}`); err == nil || strings.Contains(err.Error(), "inline-secret") || len(clients) != 0 {
		t.Fatalf("expected inline token to fail with a safe error, got %v, %v", clients, err)
	}
}

func TestNomadEventSourcesUseTheirRegionNamespaceAndToken(t *testing.T) {
	type request struct {
		endpoint, region, namespace, token string
	}
	requests := make(chan request, 8)
	server := func(endpoint string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/event/stream" {
				t.Errorf("unexpected request %s at %s", r.URL.Path, endpoint)
			}
			requests <- request{endpoint, r.URL.Query().Get("region"), r.URL.Query().Get("namespace"), r.Header.Get("X-Nomad-Token")}
			fmt.Fprintln(w, "{}")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}))
		t.Cleanup(s.Close)
		return s
	}
	defaultServer, otherServer := server("default"), server("regional")
	defaultClient, err := api.NewClient(&api.Config{Address: defaultServer.URL, SecretID: "default-token"})
	if err != nil {
		t.Fatal(err)
	}
	tokenPath := filepath.Join(t.TempDir(), "region.token")
	if err := os.WriteFile(tokenPath, []byte("regional-token"), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]nomadJobRegion{
		"west": {Address: otherServer.URL, Namespace: "staging", TokenFile: tokenPath},
	})
	if err != nil {
		t.Fatal(err)
	}
	regions, err := newRegionalNomadClients("east", string(raw))
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sources := nomadEventSources(defaultClient, "east", []string{"smoke", "production"}, regions, nil, logger)
	if len(sources) != 3 {
		t.Fatalf("got %d event sources, want 3", len(sources))
	}
	defaults := nomadEventSources(defaultClient, "east", []string{"*"}, nil, nil, logger)
	if len(defaults) != 1 || defaults[0].Namespace != "*" || defaults[0].Region != "east" {
		t.Fatal("empty regional config changed the default stream")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	queue := operator.NewWorkQueue(nil)
	defer queue.ShutDown()
	finished := make(chan error, len(sources))
	for _, source := range sources {
		go func() { finished <- source.Start(ctx, queue) }()
	}
	expected := map[request]bool{
		{"default", "east", "smoke", "default-token"}:      true,
		{"default", "east", "production", "default-token"}: true,
		{"regional", "west", "staging", "regional-token"}:  true,
	}
	for range len(sources) {
		select {
		case got := <-requests:
			if !expected[got] {
				t.Errorf("unexpected stream request for %s/%s at %s", got.region, got.namespace, got.endpoint)
			}
			delete(expected, got)
		case <-ctx.Done():
			t.Fatalf("stream did not start: %v", ctx.Err())
		}
	}
	cancel()
	for range len(sources) {
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("stream did not stop after cancellation")
		}
	}
}

func TestRegionalNomadEventsRequireAnExactNamespace(t *testing.T) {
	raw := `{"west":{"address":"https://nomad.example.com","namespace":"*","token_file":"/path/to/token"}}`
	if _, err := newRegionalNomadClients("east", raw); err == nil || !strings.Contains(err.Error(), "single Nomad namespace") {
		t.Fatalf("expected a wildcard namespace to fail, got %v", err)
	}
	if clients, err := newRegionalNomadClients("", ""); err != nil || len(clients) != 0 {
		t.Fatalf("expected an empty config to keep the default client, got %v, %v", clients, err)
	}
}
