// Package jobpins pins release artifacts in desired Nomad jobs.
package jobpins

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"maps"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/nomad/api"
)

// Pins holds validated release artifact pins. Its zero value is disabled.
type Pins struct {
	releases map[string]releasePin
	digest   string
}

type releasePin struct {
	Prefix  string            `json:"release_prefix"`
	Version string            `json:"version"`
	SHA256  map[string]string `json:"sha256"`
}

var (
	segmentPattern = regexp.MustCompile(`^[a-zA-Z0-9._~+-]+$`)
	hostPattern    = regexp.MustCompile(`^[a-zA-Z0-9]+(?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9]+(?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)*\.?$`)
)

// Parse loads a JSON array of release pins from trusted configuration.
func Parse(raw string) (Pins, error) {
	if strings.TrimSpace(raw) == "" {
		return Pins{}, nil
	}
	var entries []releasePin
	if err := json.Unmarshal([]byte(raw), &entries, json.RejectUnknownMembers(true)); err != nil {
		return Pins{}, fmt.Errorf("parse artifact pins: %w", err)
	}
	if entries == nil {
		return Pins{}, fmt.Errorf("artifact pins must be a JSON array")
	}
	if len(entries) == 0 {
		return Pins{}, nil
	}

	releases := make(map[string]releasePin, len(entries))
	for i, pin := range entries {
		if !validPrefix(pin.Prefix) {
			return Pins{}, fmt.Errorf("artifact pin %d requires a literal HTTPS release_prefix ending in /", i+1)
		}
		if _, exists := releases[pin.Prefix]; exists {
			return Pins{}, fmt.Errorf("artifact pin %d repeats a release_prefix", i+1)
		}
		if !validSegment(pin.Version) {
			return Pins{}, fmt.Errorf("artifact pin %d requires a version in a single URL path segment", i+1)
		}
		if len(pin.SHA256) == 0 {
			return Pins{}, fmt.Errorf("artifact pin %d requires at least one asset checksum", i+1)
		}
		for _, asset := range slices.Sorted(maps.Keys(pin.SHA256)) {
			if !validSegment(asset) {
				return Pins{}, fmt.Errorf("artifact pin %d has an asset name outside a single URL path segment", i+1)
			}
			checksum, err := hex.DecodeString(pin.SHA256[asset])
			if err != nil || len(checksum) != sha256.Size {
				return Pins{}, fmt.Errorf("artifact pin %d asset %q requires a 64-digit hexadecimal SHA-256 checksum", i+1, asset)
			}
			pin.SHA256[asset] = hex.EncodeToString(checksum)
		}
		releases[pin.Prefix] = pin
	}

	hash := sha256.New()
	for _, prefix := range slices.Sorted(maps.Keys(releases)) {
		pin := releases[prefix]
		fmt.Fprintln(hash, prefix, pin.Version)
		for _, asset := range slices.Sorted(maps.Keys(pin.SHA256)) {
			fmt.Fprintln(hash, asset, pin.SHA256[asset])
		}
	}
	return Pins{releases: releases, digest: hex.EncodeToString(hash.Sum(nil))}, nil
}

func validSegment(s string) bool {
	return s != "." && s != ".." && segmentPattern.MatchString(s)
}

func validPrefix(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(raw, "https://") || !strings.HasSuffix(raw, "/") ||
		parsed.User != nil || strings.ContainsAny(raw, "?#%") || !strings.HasSuffix(parsed.Path, "/") {
		return false
	}
	host := parsed.Hostname()
	if net.ParseIP(host) == nil && !hostPattern.MatchString(host) {
		return false
	}
	if parsed.Port() != "" || strings.HasSuffix(parsed.Host, ":") {
		if port, err := strconv.ParseUint(parsed.Port(), 10, 16); err != nil || port == 0 {
			return false
		}
	}
	for _, part := range strings.Split(strings.TrimSuffix(strings.TrimPrefix(parsed.Path, "/"), "/"), "/") {
		if parsed.Path != "/" && !validSegment(part) {
			return false
		}
	}
	return true
}

// Digest identifies the effective configuration. The empty string means disabled.
func (p Pins) Digest() string { return p.digest }

// Apply rewrites matching release URLs and checksums in a parsed Nomad job.
func (p Pins) Apply(job *api.Job) {
	if len(p.releases) == 0 || job == nil {
		return
	}
	for _, group := range job.TaskGroups {
		if group == nil {
			continue
		}
		for _, task := range group.Tasks {
			if task == nil {
				continue
			}
			for _, artifact := range task.Artifacts {
				p.applyArtifact(artifact)
			}
		}
	}
}

func (p Pins) applyArtifact(artifact *api.TaskArtifact) {
	if artifact == nil || artifact.GetterSource == nil {
		return
	}
	source := *artifact.GetterSource
	end := strings.LastIndexByte(source, '/')
	if end < 0 {
		return
	}
	start := strings.LastIndexByte(source[:end], '/') + 1
	prefix, version, asset := source[:start], source[start:end], source[end+1:]
	pin := p.releases[prefix]
	checksum, matches := pin.SHA256[asset]
	if !matches || !validSegment(version) {
		return
	}
	pinnedSource := prefix + pin.Version + "/" + asset
	pinnedChecksum := "sha256:" + checksum
	if source == pinnedSource && artifact.GetterOptions["checksum"] == pinnedChecksum {
		return
	}
	options := maps.Clone(artifact.GetterOptions)
	if options == nil {
		options = make(map[string]string, 1)
	}
	options["checksum"] = pinnedChecksum
	artifact.GetterSource = &pinnedSource
	artifact.GetterOptions = options
}
