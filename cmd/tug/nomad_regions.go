package main

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
)

type nomadJobRegion struct {
	Address   string `json:"address"`
	Namespace string `json:"namespace"`
	TokenFile string `json:"token_file"`
}

var nomadRegionName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

type regionalNomadClient struct {
	jobs      *api.Jobs
	events    *api.Client
	namespace string
}

func newJobBackend(defaultClient *api.Client, defaultRegion string, regions map[string]regionalNomadClient) reconciler.NomadBackend {
	backend := reconciler.NewNomadBackend(defaultClient)
	backend.DefaultJobRegion = defaultRegion
	if len(regions) > 0 {
		backend.JobRegions = make(map[string]reconciler.NomadJobsAPI, len(regions))
		for region, client := range regions {
			backend.JobRegions[region] = client.jobs
		}
	}
	return backend
}

func newRegionalNomadClients(defaultRegion, raw string) (map[string]regionalNomadClient, error) {
	if raw == "" {
		return nil, nil
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var regions map[string]nomadJobRegion
	if err := decoder.Decode(&regions); err != nil || regions == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("Nomad job regions must be a JSON object of address, namespace, and token_file entries")
	}

	if len(regions) > 0 && !nomadRegionName.MatchString(defaultRegion) {
		return nil, errors.New("set NOMAD_REGION to the default client region when configuring regional clients")
	}
	if _, exists := regions[defaultRegion]; exists {
		return nil, errors.New("additional Nomad clients may only be configured for regions outside NOMAD_REGION")
	}

	clients := make(map[string]regionalNomadClient, len(regions))
	for region, entry := range regions {
		if !nomadRegionName.MatchString(region) {
			return nil, errors.New("invalid Nomad job region name")
		}
		client, err := newRegionalNomadClient(region, entry)
		if err != nil {
			return nil, fmt.Errorf("Nomad job region %q: %w", region, err)
		}
		clients[region] = client
	}
	return clients, nil
}

func newRegionalNomadClient(region string, entry nomadJobRegion) (regionalNomadClient, error) {
	address, err := url.Parse(entry.Address)
	if err != nil || address.Hostname() == "" || (address.Scheme != "http" && address.Scheme != "https") ||
		address.User != nil || (address.Path != "" && address.Path != "/") || address.RawQuery != "" ||
		address.ForceQuery || strings.Contains(entry.Address, "#") {
		return regionalNomadClient{}, errors.New("address must be an HTTP or HTTPS agent origin")
	}
	namespace := entry.Namespace
	if namespace == "" {
		namespace = "default"
	}
	if strings.ContainsAny(namespace, "* \t\n\r") {
		return regionalNomadClient{}, errors.New("namespace must name a single Nomad namespace")
	}
	if !filepath.IsAbs(entry.TokenFile) {
		return regionalNomadClient{}, errors.New("token_file must be an absolute path")
	}
	token, err := os.ReadFile(entry.TokenFile)
	if err != nil {
		return regionalNomadClient{}, errors.New("could not read token_file")
	}
	fields := strings.Fields(string(token))
	if len(fields) != 1 {
		return regionalNomadClient{}, errors.New("token_file must contain one Nomad token")
	}

	// Trust the configured CA roots and keep request credentials on their original endpoint.
	baseTLS := api.DefaultConfig().TLSConfig
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	transport.ResponseHeaderTimeout = time.Minute
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if err := api.ConfigureTLS(httpClient, &api.TLSConfig{CACert: baseTLS.CACert, CAPath: baseTLS.CAPath}); err != nil {
		return regionalNomadClient{}, errors.New("could not configure Nomad client TLS")
	}
	config := api.Config{
		Address:    address.String(),
		Region:     region,
		Namespace:  namespace,
		SecretID:   fields[0],
		HttpClient: httpClient,
	}
	jobClient, err := api.NewClient(&config)
	if err != nil {
		return regionalNomadClient{}, errors.New("could not configure Nomad job client")
	}

	// Share the transport but let established streams live until cancellation.
	eventHTTP := *httpClient
	eventHTTP.Timeout = 0
	config.HttpClient = &eventHTTP
	eventClient, err := api.NewClient(&config)
	if err != nil {
		return regionalNomadClient{}, errors.New("could not configure Nomad event client")
	}
	return regionalNomadClient{jobs: jobClient.Jobs(), events: eventClient, namespace: namespace}, nil
}

func nomadEventSources(defaultClient *api.Client, defaultRegion string, namespaces []string, regions map[string]regionalNomadClient, mapper operator.EventMapper, logger *slog.Logger) []*operator.NomadEventSource {
	sources := make([]*operator.NomadEventSource, 0, len(namespaces)+len(regions))
	add := func(client *api.Client, region, namespace string) {
		source := operator.NewNomadEventSource(client, nil, mapper)
		source.Region = region
		source.Namespace = namespace
		source.Logger = logger.With("region", region, "namespace", namespace)
		sources = append(sources, source)
	}
	for _, namespace := range namespaces {
		add(defaultClient, defaultRegion, namespace)
	}
	for _, region := range slices.Sorted(maps.Keys(regions)) {
		client := regions[region]
		add(client.events, region, client.namespace)
	}
	return sources
}
