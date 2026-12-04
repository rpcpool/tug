package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
	jobs, err := newRegionalJobClients(string(regions))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobs["west"].ParseHCL("job \"example\" {}", false); err == nil || !strings.Contains(err.Error(), "307") {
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
	if jobs, err := newRegionalJobClients(string(regions)); err == nil || len(jobs) != 0 {
		t.Fatalf("expected missing token file to fail startup, got %v, %v", jobs, err)
	}
	if jobs, err := newRegionalJobClients(`{"west":{"address":"https://nomad.example.com","token":"inline-secret"}}`); err == nil || strings.Contains(err.Error(), "inline-secret") || len(jobs) != 0 {
		t.Fatalf("expected inline token to fail with a safe error, got %v, %v", jobs, err)
	}
}
