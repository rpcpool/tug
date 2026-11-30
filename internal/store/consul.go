package store

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ConsulStore persists ApplicationStatus records in Consul KV under a configurable prefix
// (default: "tug/status/"). Storing high-churn reconciliation status in Consul KV avoids
// bloating Nomad Variables Raft state in Nomad+Consul clusters.
type ConsulStore struct {
	addr       string
	token      string
	prefix     string
	httpClient *http.Client
}

// ConsulConfig configures a ConsulStore.
type ConsulConfig struct {
	Address    string
	Token      string
	Prefix     string
	HTTPClient *http.Client
}

// NewConsulStore creates a new Consul KV backed StatusStore.
func NewConsulStore(cfg ConsulConfig) *ConsulStore {
	addr := strings.TrimSpace(cfg.Address)
	if addr == "" {
		addr = "http://127.0.0.1:8500"
	}
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	addr = strings.TrimRight(addr, "/")

	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix == "" {
		prefix = "tug/status"
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	return &ConsulStore{
		addr:       addr,
		token:      cfg.Token,
		prefix:     prefix,
		httpClient: client,
	}
}

func (c *ConsulStore) kvURL(namespace, appName string, query url.Values) string {
	if namespace == "" {
		namespace = "default"
	}
	u := fmt.Sprintf("%s/v1/kv/%s/%s/%s", c.addr, c.prefix, url.PathEscape(namespace), url.PathEscape(appName))
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (c *ConsulStore) doRequest(ctx context.Context, method, fullURL string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, fullURL, body)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("X-Consul-Token", c.token)
	}
	return c.httpClient.Do(req)
}

// GetStatus fetches ApplicationStatus from Consul KV (/v1/kv/<prefix>/<namespace>/<app>?raw).
func (c *ConsulStore) GetStatus(ctx context.Context, namespace, appName string) (*ApplicationStatus, error) {
	q := url.Values{"raw": {"true"}}
	resp, err := c.doRequest(ctx, http.MethodGet, c.kvURL(namespace, appName, q), nil)
	if err != nil {
		return nil, fmt.Errorf("consul kv get: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("consul kv get status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}

	var st ApplicationStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, fmt.Errorf("decode consul kv status: %w", err)
	}
	return &st, nil
}

// PutStatus writes ApplicationStatus to Consul KV.
func (c *ConsulStore) PutStatus(ctx context.Context, status ApplicationStatus) error {
	if status.Namespace == "" {
		status.Namespace = "default"
	}
	if status.InventoryDigest == "" && len(status.ManagedResources) > 0 {
		status.InventoryDigest = ComputeInventoryDigest(status.ManagedResources)
	}
	payload, err := status.MarshalCompact()
	if err != nil {
		return fmt.Errorf("marshal status: %w", err)
	}

	resp, err := c.doRequest(ctx, http.MethodPut, c.kvURL(status.Namespace, status.Application, nil), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("consul kv put: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("consul kv put status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

type consulKVPair struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

// ListStatuses queries Consul KV recursively under the status prefix.
func (c *ConsulStore) ListStatuses(ctx context.Context) ([]ApplicationStatus, error) {
	fullURL := fmt.Sprintf("%s/v1/kv/%s/?recurse=true", c.addr, c.prefix)
	resp, err := c.doRequest(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("consul kv list: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("consul kv list status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}

	var pairs []consulKVPair
	if err := json.NewDecoder(resp.Body).Decode(&pairs); err != nil {
		return nil, fmt.Errorf("decode consul kv list: %w", err)
	}

	out := make([]ApplicationStatus, 0, len(pairs))
	for _, p := range pairs {
		if p.Value == "" {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(p.Value)
		if err != nil {
			return nil, fmt.Errorf("decode base64 value for %s: %w", p.Key, err)
		}
		var st ApplicationStatus
		if err := json.Unmarshal(raw, &st); err != nil {
			return nil, fmt.Errorf("decode application status for %s: %w", p.Key, err)
		}
		out = append(out, st)
	}

	sort.Slice(out, func(i, j int) bool {
		return appKey(out[i].Namespace, out[i].Application) < appKey(out[j].Namespace, out[j].Application)
	})
	return out, nil
}

// DeleteStatus removes an ApplicationStatus from Consul KV.
func (c *ConsulStore) DeleteStatus(ctx context.Context, namespace, appName string) error {
	resp, err := c.doRequest(ctx, http.MethodDelete, c.kvURL(namespace, appName, nil), nil)
	if err != nil {
		return fmt.Errorf("consul kv delete: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("consul kv delete status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}
