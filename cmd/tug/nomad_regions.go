package main

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/reconciler"
)

type nomadJobRegion struct {
	Address   string `json:"address"`
	Namespace string `json:"namespace"`
	TokenFile string `json:"token_file"`
}

var nomadRegionName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

func newJobBackend(defaultClient *api.Client, defaultRegion, raw string) (reconciler.NomadBackend, error) {
	backend := reconciler.NewNomadBackend(defaultClient)
	regions, err := newRegionalJobClients(raw)
	if err != nil {
		return backend, err
	}
	if len(regions) > 0 && !nomadRegionName.MatchString(defaultRegion) {
		return backend, errors.New("set NOMAD_REGION to the default client region when configuring regional job clients")
	}
	if regions[defaultRegion] != nil {
		return backend, errors.New("regional job clients may only be configured for regions outside NOMAD_REGION")
	}
	backend.DefaultJobRegion = defaultRegion
	backend.JobRegions = regions
	return backend, nil
}

func newRegionalJobClients(raw string) (map[string]reconciler.NomadJobsAPI, error) {
	if raw == "" {
		return nil, nil
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var regions map[string]nomadJobRegion
	if err := decoder.Decode(&regions); err != nil || regions == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("Nomad job regions must be a JSON object of address, namespace, and token_file entries")
	}

	jobs := make(map[string]reconciler.NomadJobsAPI, len(regions))
	for region, entry := range regions {
		if !nomadRegionName.MatchString(region) {
			return nil, errors.New("invalid Nomad job region name")
		}
		client, err := newRegionalJobClient(region, entry)
		if err != nil {
			return nil, fmt.Errorf("Nomad job region %q: %w", region, err)
		}
		jobs[region] = client.Jobs()
	}
	return jobs, nil
}

func newRegionalJobClient(region string, entry nomadJobRegion) (*api.Client, error) {
	address, err := url.Parse(entry.Address)
	if err != nil || address.Hostname() == "" || (address.Scheme != "http" && address.Scheme != "https") ||
		address.User != nil || (address.Path != "" && address.Path != "/") || address.RawQuery != "" ||
		address.ForceQuery || strings.Contains(entry.Address, "#") {
		return nil, errors.New("address must be an HTTP or HTTPS agent origin")
	}
	if !filepath.IsAbs(entry.TokenFile) {
		return nil, errors.New("token_file must be an absolute path")
	}
	token, err := os.ReadFile(entry.TokenFile)
	if err != nil {
		return nil, errors.New("could not read token_file")
	}
	fields := strings.Fields(string(token))
	if len(fields) != 1 {
		return nil, errors.New("token_file must contain one Nomad token")
	}

	// Trust the configured CA roots and keep request credentials on their original endpoint.
	baseTLS := api.DefaultConfig().TLSConfig
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if err := api.ConfigureTLS(httpClient, &api.TLSConfig{CACert: baseTLS.CACert, CAPath: baseTLS.CAPath}); err != nil {
		return nil, errors.New("could not configure Nomad client TLS")
	}
	return api.NewClient(&api.Config{
		Address:    address.String(),
		Region:     region,
		Namespace:  entry.Namespace,
		SecretID:   fields[0],
		HttpClient: httpClient,
	})
}
