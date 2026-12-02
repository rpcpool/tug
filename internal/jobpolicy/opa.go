package jobpolicy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/rpcpool/triton/internal/reconciler"
)

const (
	maxInputBytes    = 256 << 10
	maxResponseBytes = 64 << 10
)

// OPA evaluates a named decision through OPA's Data API.
type OPA struct {
	endpoint string
	client   http.Client
}

var _ reconciler.JobPolicy = (*OPA)(nil)

func NewOPA(endpoint string) (*OPA, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawPath != "" ||
		u.RawQuery != "" || u.ForceQuery || strings.Contains(endpoint, "#") {
		return nil, errors.New("OPA decision URL must be absolute and omit credentials, escaped paths, query, and fragment")
	}
	if u.Scheme != "https" {
		addr, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || err != nil || !addr.Unmap().IsLoopback() {
			return nil, errors.New("OPA decision URL requires HTTPS or HTTP with a literal loopback address")
		}
	}
	path, ok := strings.CutPrefix(u.Path, "/v1/data/")
	if !ok {
		return nil, errors.New("OPA decision URL must use /v1/data/<decision-path>")
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return nil, errors.New("OPA decision URL must name a decision under /v1/data/")
		}
	}
	u.RawQuery = "strict-builtin-errors=true"

	return &OPA{
		endpoint: u.String(),
		client: http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

type decisionInput struct {
	Version   int    `json:"version"`
	Project   string `json:"project"`
	Region    string `json:"region"`
	Namespace string `json:"namespace"`
	Job       job    `json:"job"`
}

type job struct {
	ID          *string  `json:"id,omitempty"`
	Name        *string  `json:"name,omitempty"`
	Type        *string  `json:"type,omitempty"`
	NodePool    *string  `json:"node_pool,omitempty"`
	Datacenters []string `json:"datacenters,omitempty"`
	Groups      []group  `json:"groups"`
}

type group struct {
	Name  *string `json:"name,omitempty"`
	Count int     `json:"count"`
	Tasks []task  `json:"tasks"`
}

type task struct {
	Name        string `json:"name"`
	Driver      string `json:"driver"`
	Image       string `json:"image,omitempty"`
	CPU         *int   `json:"cpu,omitempty"`
	Cores       *int   `json:"cores,omitempty"`
	MemoryMB    *int   `json:"memory_mb,omitempty"`
	MemoryMaxMB *int   `json:"memory_max_mb,omitempty"`
}

func makeDecisionInput(in reconciler.JobPolicyInput) decisionInput {
	desired := in.Job
	input := decisionInput{
		Version:   1,
		Project:   in.Project,
		Region:    in.Region,
		Namespace: in.Namespace,
		Job: job{
			ID:          desired.ID,
			Name:        desired.Name,
			Type:        desired.Type,
			NodePool:    desired.NodePool,
			Datacenters: desired.Datacenters,
			Groups:      make([]group, 0, len(desired.TaskGroups)),
		},
	}
	for _, g := range desired.TaskGroups {
		if g == nil {
			continue
		}
		entry := group{Name: g.Name, Count: 1, Tasks: make([]task, 0, len(g.Tasks))}
		if g.Count != nil {
			entry.Count = *g.Count
		}
		for _, t := range g.Tasks {
			if t == nil {
				continue
			}
			item := task{Name: t.Name, Driver: t.Driver}
			if image, ok := t.Config["image"].(string); ok && !strings.Contains(image, "://") {
				item.Image = image
			}
			if res := t.Resources; res != nil {
				item.CPU = res.CPU
				item.Cores = res.Cores
				item.MemoryMB = res.MemoryMB
				item.MemoryMaxMB = res.MemoryMaxMB
			}
			entry.Tasks = append(entry.Tasks, item)
		}
		input.Job.Groups = append(input.Job.Groups, entry)
	}
	return input
}

func (o *OPA) EvaluateJob(ctx context.Context, in reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
	if in.Job == nil {
		return nil, errors.New("OPA decision requires a desired job")
	}
	payload, err := json.Marshal(struct {
		Input decisionInput `json:"input"`
	}{Input: makeDecisionInput(in)})
	if err != nil {
		return nil, errors.New("could not encode OPA decision input")
	}
	if len(payload) > maxInputBytes {
		return nil, errors.New("OPA decision input exceeds the size limit")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, errors.New("could not create OPA decision request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	res, err := o.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errors.New("OPA decision request timed out")
		}
		if errors.Is(err, context.Canceled) {
			return nil, context.Canceled
		}
		return nil, errors.New("OPA decision request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OPA decision request returned HTTP %d", res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return nil, errors.New("could not read OPA decision response")
	}
	if len(body) > maxResponseBytes {
		return nil, errors.New("OPA decision response exceeds the size limit")
	}

	var response struct {
		Result struct {
			Allow    *bool    `json:"allow"`
			Messages []string `json:"messages"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, errors.New("OPA returned an invalid decision")
	}
	if response.Result.Allow == nil {
		return nil, errors.New("OPA decision must contain a boolean result.allow")
	}
	if *response.Result.Allow {
		return nil, nil
	}

	var findings []reconciler.JobFinding
	for _, message := range response.Result.Messages {
		if message = strings.TrimSpace(message); message != "" {
			findings = append(findings, reconciler.JobFinding{Code: "opa_denied", Message: message})
		}
	}
	if len(findings) == 0 {
		return []reconciler.JobFinding{{Code: "opa_denied", Message: "OPA denied this job"}}, nil
	}
	return findings, nil
}
