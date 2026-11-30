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
	"strings"
	"time"
)

// ConsulAuditConfig configures a Consul KV backed AuditStore.
type ConsulAuditConfig struct {
	Address    string
	Token      string
	Prefix     string
	HTTPClient *http.Client
}

// ConsulAuditStore stores each event under a distinct immutable KV key.
type ConsulAuditStore struct {
	addr       string
	token      string
	prefix     string
	httpClient *http.Client
}

func NewConsulAuditStore(cfg ConsulAuditConfig) *ConsulAuditStore {
	addr := strings.TrimRight(strings.TrimSpace(cfg.Address), "/")
	if addr == "" {
		addr = "http://127.0.0.1:8500"
	}
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix == "" {
		prefix = "tug/audit"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &ConsulAuditStore{addr: addr, token: cfg.Token, prefix: prefix, httpClient: client}
}

func (c *ConsulAuditStore) eventURL(key string, query url.Values) string {
	full := c.addr + "/v1/kv/" + c.prefix
	if key != "" {
		full += "/" + key
	} else {
		full += "/"
	}
	if len(query) > 0 {
		full += "?" + query.Encode()
	}
	return full
}

func (c *ConsulAuditStore) request(ctx context.Context, method, fullURL string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, fullURL, body)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("X-Consul-Token", c.token)
	}
	return c.httpClient.Do(req)
}

func auditKey(event AuditEvent) string {
	// Keep the event key to path-safe alphanumeric characters and dashes. In
	// particular, Nomad Variables reject the decimal point in fractional seconds.
	return event.At.UTC().Format("20060102T150405000000000Z-") + url.PathEscape(event.ID)
}

func (c *ConsulAuditStore) AppendAudit(ctx context.Context, event AuditEvent) error {
	event, err := normalizeAuditEvent(event)
	if err != nil {
		return err
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal audit event: %w", err)
	}
	resp, err := c.request(ctx, http.MethodPut, c.eventURL(auditKey(event), url.Values{"cas": {"0"}}), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("consul audit append: %w", err)
	}
	defer resp.Body.Close()
	response, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(response)) != "true" {
		return fmt.Errorf("consul audit append failed (status %d): %s", resp.StatusCode, strings.TrimSpace(string(response)))
	}
	return nil
}

func (c *ConsulAuditStore) ListAudit(ctx context.Context, before time.Time, limit int, visible func(AuditEvent) bool) ([]AuditEvent, error) {
	resp, err := c.request(ctx, http.MethodGet, c.eventURL("", url.Values{"recurse": {"true"}}), nil)
	if err != nil {
		return nil, fmt.Errorf("consul audit list: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("consul audit list status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var pairs []consulKVPair
	if err := json.NewDecoder(resp.Body).Decode(&pairs); err != nil {
		return nil, fmt.Errorf("decode consul audit list: %w", err)
	}
	events := make([]AuditEvent, 0, len(pairs))
	for _, pair := range pairs {
		if pair.Value == "" {
			continue
		}
		data, err := base64.StdEncoding.DecodeString(pair.Value)
		if err != nil {
			return nil, fmt.Errorf("decode audit event value for %s: %w", pair.Key, err)
		}
		var event AuditEvent
		if err := json.Unmarshal(data, &event); err != nil {
			return nil, fmt.Errorf("decode audit event %s: %w", pair.Key, err)
		}
		events = append(events, event)
	}
	return sortAuditEvents(events, before, limit, visible), nil
}
