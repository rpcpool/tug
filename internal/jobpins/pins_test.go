package jobpins

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
)

const cosignPrefix = "https://github.com/sigstore/cosign/releases/download/"

func pinConfig(prefix, version, asset, checksum string) string {
	return fmt.Sprintf(`{"release_prefix":%q,"version":%q,"sha256":{%q:%q}}`, prefix, version, asset, checksum)
}

func TestApply(t *testing.T) {
	checksum := strings.Repeat("ab", 32)
	pins, err := Parse("[" + pinConfig(cosignPrefix, "v3.1.3", "cosign-linux-amd64", checksum) + "]")
	if err != nil {
		t.Fatal(err)
	}
	oldSource := cosignPrefix + "v3.0.5/cosign-linux-amd64"
	newSource := cosignPrefix + "v3.1.3/cosign-linux-amd64"
	oldOptions := map[string]string{"checksum": "sha256:old", "archive": "false"}
	artifact := &api.TaskArtifact{
		GetterSource: &oldSource, GetterOptions: oldOptions, RelativeDest: new("local/cosign"),
	}
	missingChecksum := &api.TaskArtifact{GetterSource: &newSource}
	unchangedSources := []string{
		cosignPrefix + "v3.0.5/cosign-linux-arm64",
		cosignPrefix + "another/release/cosign-linux-amd64",
		cosignPrefix + "../cosign-linux-amd64",
		cosignPrefix + "/cosign-linux-amd64",
		cosignPrefix + "v3.0.5/cosign-linux-amd64?download=true",
		cosignPrefix + "v3.0.5/cosign-linux-amd64#download",
		"https://example.com/sigstore/cosign/releases/download/v3.0.5/cosign-linux-amd64",
	}
	artifacts := []*api.TaskArtifact{artifact, missingChecksum, nil, {}}
	for _, source := range unchangedSources {
		artifacts = append(artifacts, &api.TaskArtifact{GetterSource: &source, GetterOptions: oldOptions})
	}
	job := &api.Job{
		TaskGroups: []*api.TaskGroup{nil, {Tasks: []*api.Task{
			nil, {Artifacts: artifacts},
		}}},
	}
	pins.Apply(nil)
	pins.Apply(job)
	pins.Apply(job)
	if artifact.GetterSource == nil || *artifact.GetterSource != newSource || *artifact.RelativeDest != "local/cosign" ||
		!reflect.DeepEqual(artifact.GetterOptions, map[string]string{"checksum": "sha256:" + checksum, "archive": "false"}) {
		t.Fatalf("wrong pinned artifact: %+v", artifact)
	}
	if *missingChecksum.GetterSource != newSource || missingChecksum.GetterOptions["checksum"] != "sha256:"+checksum {
		t.Fatalf("wrong artifact with missing checksum: %+v", missingChecksum)
	}
	for i, source := range unchangedSources {
		artifact := artifacts[i+4]
		if *artifact.GetterSource != source || artifact.GetterOptions["checksum"] != "sha256:old" {
			t.Errorf("unexpected change to %s: %+v", source, artifact)
		}
	}
}

func TestParseRejectsInvalidPins(t *testing.T) {
	checksum := strings.Repeat("ab", 32)
	entry := pinConfig(cosignPrefix, "v1.0.0", "cosign", checksum)
	for _, test := range []struct {
		name string
		raw  string
	}{
		{"malformed", "["},
		{"null", "null"},
		{"object", entry},
		{"unknown field", `[{"asset":"cosign"}]`},
		{"duplicate field", `[{"version":"v1","version":"v2"}]`},
		{"duplicate asset", `[{"sha256":{"cosign":"a","cosign":"b"}}]`},
		{"duplicate release prefix", "[" + entry + "," + entry + "]"},
		{"scheme", "[" + pinConfig("http://example.com/releases/", "v1", "cosign", checksum) + "]"},
		{"credentials", "[" + pinConfig("https://user@example.com/releases/", "v1", "cosign", checksum) + "]"},
		{"missing slash", "[" + pinConfig("https://example.com/releases", "v1", "cosign", checksum) + "]"},
		{"query", "[" + pinConfig("https://example.com/releases/?anything/", "v1", "cosign", checksum) + "]"},
		{"encoded separator", "[" + pinConfig("https://example.com/releases%2fother/", "v1", "cosign", checksum) + "]"},
		{"dot segment", "[" + pinConfig("https://example.com/releases/../", "v1", "cosign", checksum) + "]"},
		{"wildcard host", "[" + pinConfig("https://*.example.com/releases/", "v1", "cosign", checksum) + "]"},
		{"version with slash", "[" + pinConfig(cosignPrefix, "v1/2", "cosign", checksum) + "]"},
		{"asset with slash", "[" + pinConfig(cosignPrefix, "v1", "dir/cosign", checksum) + "]"},
		{"short checksum", "[" + pinConfig(cosignPrefix, "v1", "cosign", "aabb") + "]"},
		{"invalid checksum", "[" + pinConfig(cosignPrefix, "v1", "cosign", strings.Repeat("z", 64)) + "]"},
		{"empty checksums", `[{"release_prefix":"` + cosignPrefix + `","version":"v1","sha256":{}}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Parse(test.raw); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestDigestReflectsEffectivePins(t *testing.T) {
	parse := func(raw string) Pins {
		t.Helper()
		pins, err := Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return pins
	}
	if parse("").Digest() != "" || parse("[]").Digest() != "" {
		t.Fatal("empty configuration must have an empty digest")
	}
	checksum := strings.Repeat("ab", 32)
	cosign := pinConfig(cosignPrefix, "v1", "cosign", checksum)
	tool := pinConfig("https://example.com/", "v2", "tool", checksum)
	first := parse("[" + cosign + "," + tool + "]")
	reordered := parse("[\n" + tool + "," + strings.ReplaceAll(cosign, checksum, strings.ToUpper(checksum)) + "\n]")
	if first.Digest() == "" || first.Digest() != reordered.Digest() {
		t.Fatal("equivalent configurations must have the same nonempty digest")
	}
	changed := parse("[" + pinConfig(cosignPrefix, "v2", "cosign", checksum) + "," + tool + "]")
	if first.Digest() == changed.Digest() {
		t.Fatal("different versions must have different digests")
	}
}
