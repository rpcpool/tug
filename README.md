# tug

Tug is a GitOps controller and CLI for HashiCorp Nomad. It compares live Nomad resources to manifests in Git and can apply changes, repair drift, and prune resources removed from Git.

## Quick start

Build Tug, start the controller, and query its status. Set `NOMAD_ADDR` and `NOMAD_TOKEN` as needed for your cluster.

```sh
go build ./cmd/tug
```

Copy the [guestbook Application](examples/apps/guestbook.app.hcl) into `./apps` and point it at a Git repository with your manifests.

```sh
./tug controller --apps-dir ./apps --state-backend nomad-var
```

In a separate terminal, query status or preview changes.

```sh
./tug status --server http://127.0.0.1:8080
./tug diff --app ./apps/guestbook.app.hcl
```

## Applications

An Application specifies a Git repository, revision, manifest path, and Nomad destination. Its sync policy controls automated deployment (`automated`), drift repair (`self_heal`), and deletion of managed resources removed from Git (`prune`).

Use HCL (`.app.hcl`), YAML (`.app.yaml`, `.app.yml`), or JSON (`.app.json`). To load definitions from Git, pass `--bootstrap-repo` and use `--bootstrap-path` to select their directory.

### ApplicationSets

An ApplicationSet renders one Application for each set of parameters a generator produces. List generators use explicit parameters, Git generators discover directories or load JSON and YAML parameters, and matrix generators combine results. See the [list generator example](examples/operations/guestbook.appset.hcl).

### Regional deployments

A RegionalDeployment repeats one Application across Nomad regions. Each region can override the destination namespace and HCL variables. Use rollout groups to promote from canary to production. See the [regional rollout example](examples/operations/regional.regional.hcl).

By default Tug sends job and event requests through its configured Nomad endpoint. To give another region its own endpoint and token, set `NOMAD_REGION` to the default endpoint's region and configure `TUG_NOMAD_JOB_REGIONS` with a JSON object keyed by additional region. The `--nomad-job-regions` flag also accepts this object for `tug controller` and `tug diff`.

```json
{
  "west": {
    "address": "https://nomad-west.example.com:4646",
    "namespace": "workloads",
    "token_file": "/run/secrets/west-nomad-token"
  }
}
```

The controller watches one event stream per additional region in its configured `namespace`, which defaults to `default`. Each stream tracks its own reconnect cursor. The additional client uses its token file for events and job operations. Its `namespace` also selects the ACL scope for parsing HCL. Job reads and writes use the job's destination namespace.

The default endpoint handles its configured event namespaces, controller state, and audit storage. Periodic resync checks every application once a minute by default. It also covers startup before Tug has indexed job ownership and periodic child events that omit the parent job ID.

## Manifests

Tug supports Nomad jobs, namespaces, quotas, CSI volumes, and variables. See [example manifests](examples/manifests) for the file names and HCL syntax. Job diffs use Nomad's plan API.

### Job admission

Use `--admission-file` or `TUG_ADMISSION_FILE` to load trusted JSON admission rules at startup. Set `admission_json` when deploying through the Nomad controller module. Use the same rules with `tug diff`. To update the rules, redeploy the controller.

The `mutations` list applies RFC 6902 JSON Patches in order to parsed Nomad task groups. A rule's `match` selects by exact `project`, `namespace`, `job` ID, and `group` name. Omit a field to match any value. Paths use Nomad API field names relative to the task group, such as `/Tasks/0/Config/args`. Use `test` operations to guard patches against unexpected jobspec changes. Tug applies mutations before artifact pins, hashing, planning, and submission. A patch failure stops reconciliation for that application.

The `cosign_images` list sets image signature requirements for matched task groups. Selected Docker and Podman tasks must specify images from a configured registry prefix by SHA-256 digest. This includes generated Connect sidecars and gateways, which require a literal digest-pinned image reference in `connect.sidecar_task.config.image`. Tug verifies each digest against the signer identity and OIDC issuer in every matching rule when it plans a registration, including deployment hooks. Signature failure blocks submission. Install a trusted `cosign` executable on Tug's `PATH` to enable image verification.

See the [downloaded binary and container image examples](examples/admission) for sample rules and jobs.

### Downloaded binary verification

Set `TUG_BINARY_VERIFICATION` or pass `--binary-verification` with a trusted JSON object that defines the Cosign `image` and named `signers`. Pin the verifier image by digest. Each signer specifies `certificate_identity` or `certificate_identity_regexp` and a `certificate_oidc_issuer`. The Nomad controller module accepts the same settings through `binary_verification`. Pass the controller's settings to `tug diff` to preview the resulting job.

A job opts in by setting the `tug.sigstore` metadata value to a JSON array. Each entry selects an `exec` task by `group` and `task` and supplies `binary_path`, `bundle_path`, `sha256`, and a configured `signer` name. Select a main task without a lifecycle hook. Declare both files as `mode = "file"` artifacts with literal URLs and destinations under `local/`. Set the task's `config.command` to the binary path. Use 64 lowercase hexadecimal characters for `sha256`. The job selects a signer by name from the controller's trusted policy.

Tug adds a Docker prestart task for each allocation. It verifies a separate download of the binary against its Sigstore bundle. Both binary downloads use the same SHA-256 checksum. Before every start, the workload checks its own copy against that checksum and then executes it with the original arguments. Verification failure holds the workload. Image admission rules that cover the task group also apply to the verifier image. See the [Gitsign example](examples/binary-verification) for the controller configuration and jobspec.

### Shared artifact pins

Set `TUG_ARTIFACT_PINS` or pass `--artifact-pins` to manage release artifact versions in one place. The value is a JSON array of pins. Each pin matches a literal HTTPS release prefix followed by one version segment and an exact asset name. Tug replaces the version segment and sets Nomad's artifact SHA-256 checksum before planning and registering the job. This applies to HCL and JSON jobs, including deployment hooks.

For example, pin the Cosign Linux amd64 binary with this configuration. Replace the checksum placeholder with the asset's 64-character hexadecimal SHA-256 digest.

```json
[
  {
    "release_prefix": "https://github.com/sigstore/cosign/releases/download/",
    "version": "v3.1.3",
    "sha256": { "cosign-linux-amd64": "<release asset SHA-256>" }
  }
]
```

Keep pins in trusted controller configuration. To roll out an update, change the version and checksums together and redeploy Tug. The next reconciliation uses the new pins under each application's sync policy. A pin change can rerun a hook whose rendered job changes. Rolling back a Git revision uses the current pins. Pass the same configuration to `tug diff` to preview the controller's desired jobs. The Nomad deployment module accepts these pins through `artifact_pins`.

### Job placement and policy

Deployment previews and `tug diff` show task groups the Nomad plan could not place. Findings include the node pool, unmet constraints, and exhausted resources when Nomad supplies them. Placement findings are advisory by default. Set `require_placement = true` in an operator-managed project to block a job when Nomad reports unplaced allocations or cannot return a plan. A controller can also require an [OPA decision](examples/opa).

Tug uses a fresh plan when it is about to register a changed or new job, including during automated sync, rollback, and self-heal. Deploy hooks run their checks immediately before registration. Checks apply to each job in wave order. Set up dependencies in earlier waves so Nomad can plan the jobs that need them. A blocked job stops the sync when Tug reaches it. Earlier writes stay in place, and other deployments can consume capacity after a successful dry run.

### Sync waves

Put a [`waves.hcl` file](examples/manifests/waves.hcl) at the root of the manifest directory to assign integer waves by resource identity. For example, `"Job/guestbook/guestbook" = 10` puts the job in wave 10. Use `global` as the namespace for namespaces and quotas. Unlisted resources use their existing filename prefix or default to wave 0.

Tug applies lower waves first and waits for their jobs to become healthy before continuing. Within a wave, it applies namespaces, quotas, volumes, variables, and jobs in that order.

## Controller configuration

- Store status in Nomad Variables (`--state-backend nomad-var`), Consul KV (`--state-backend consul`), or memory (`--state-backend memory`, the default).
- Tug polls Git and watches Nomad events. Set `--nomad-event-namespaces=apps,services` or `TUG_NOMAD_EVENT_NAMESPACES` to watch explicit namespaces. Each stream reconnects independently. For one namespace, `--nomad-event-namespace` and `TUG_NOMAD_EVENT_NAMESPACE` also work. By default Tug watches all namespaces. To trigger reconciliation on a push, send webhooks to `POST /api/v1/webhooks/git`. Set `TUG_WEBHOOK_SECRET` to verify GitHub, Forgejo, Gitea, and GitLab requests. Tug only enables the webhook under a project policy when this secret is set.

## Web dashboard

Tug also has a web UI. Open `/` on the controller's HTTP listener to see application sync status, health, and managed resources.

For OIDC sign-in, set `TUG_OIDC_ISSUER_URL`, `TUG_OIDC_CLIENT_ID`, `TUG_OIDC_CLIENT_SECRET`, and `TUG_OIDC_BASE_URL`. Register the browser-facing callback, for example `https://tug.example.com/auth/callback`.

Tug fetches Git repositories and checks out revisions in Go. Public HTTPS sources and local Git repositories work without Git or SSH executables. For a private repository over SSH, set `TUG_GIT_SSH_REPO` to its exact source URL and set `TUG_GIT_SSH_KEY_FILE` and `TUG_GIT_SSH_KNOWN_HOSTS_FILE` to the key and pinned host-key files. This is the SSH configuration; Git credential helpers, SSH agents, and OpenSSH client configuration are unsupported.

Tug requests the `profile` scope by default when the provider advertises it. The account menu shows the `name`, `preferred_username`, or verified `email` claim from the ID token. Set `TUG_OIDC_SCOPES` to choose the scopes explicitly.

Use `--projects-file` to constrain each project's Git sources, resource kinds, and Nomad destinations. The controller applies those limits to scheduled refreshes, Git and Nomad events, and user-initiated deployments. Put the policy file under operator control and configure OIDC for the HTTP listener.

Define named roles and bind them to OIDC groups within each project. Permissions from matching groups combine. A signed-in user receives only the actions granted in that project. For example:

```hcl
project "checkout" {
  sources = ["https://github.com/example/checkout-nomad.git"]
  kinds   = ["Job", "Variable"]

  destination {
    region    = "us-east"
    namespace = "checkout"
  }

  role "deployer" {
    actions = ["view", "sync", "rollout"]
  }

  role_binding "deployer" {
    groups = ["checkout-deployers"]
  }
}
```

YAML and JSON represent the same project with a `roles` list of `name` and `actions` entries and a `role_bindings` list of `role` and `groups` entries.

| Action | Grants |
| --- | --- |
| `view` | Read status in the dashboard and JSON API. Include this permission when an operator needs the dashboard. |
| `sync` | Review the sync plan and deploy a revision. A global sync requires this permission for every application. |
| `rollback` | Review and deploy a previously deployed revision or resume its configured source revision. |
| `rollout` | Pause, resume, or cancel a rollout. |
| `orphan_retain` | Keep a removed application's resources. |
| `orphan_delete` | Delete a removed application's owned resources. |
| `audit_read` | Read audit events recorded for the project. |

Existing `view_groups` continue to grant `view` and `audit_read`. Existing `sync_groups` continue to grant all actions in the table. To narrow an existing grant, add an equivalent named role and binding, then remove the legacy group entry when ready. The two formats combine their grants while both are present. Omitting the policy file keeps the legacy unscoped controller mode.

Set `--anonymous-read` (or `TUG_ANONYMOUS_READ=true`) with OIDC and mark each public project with `public_read = true`. Anonymous users receive public status. OIDC roles control access to plans, deployment history, and audit events. Signed-in users use their project roles.

The audit trail records the verified OIDC subject, action, and outcome. It defaults to the status backend. Use Consul or Nomad Variables for persistence, or set `--audit-backend` separately. Before upgrading a controller with project policies, let pending operations finish. Tug checks a queued request against the current policy and the verified group claims from that request. It rejects older queued operations without claims.

Give Tug a dedicated Nomad token scoped to the namespaces, resource operations, and status and audit variables it uses. When using Consul, scope its token to the configured status and audit prefixes. These credentials authorize the controller's backend calls. OIDC roles authorize human requests.

Operators can pause, resume, or cancel a rollout from the application page. Pausing holds the application until resumed. Cancelling holds the current revision. The page shows which wave or region is blocking progress, and jobs already submitted to Nomad continue running.

The application page keeps deployed revision history. A rollback pins the selected revision until an operator resumes the configured source revision.

Tug requires `sync_policy.adopt = true` to take ownership of an existing resource and `sync_policy.allow_empty = true` to apply an empty bundle. When a generated Application is removed, choose whether to retain or delete its resources in the dashboard.

Name a one-off batch jobspec `pre-sync-*.nomad.hcl` or `post-sync-*.nomad.hcl` to run it before rollout or after the workload becomes healthy. A failed hook blocks completion unless its job metadata sets `tug.hook_failure` to `continue`.

## Development and releases

On Linux, run `nix develop` for the Go and release toolchain, then run `go test ./...`. Use `nix build` to build Tug or `nix run . -- help` to run it.

Maintainers dispatch the binary release workflow for a version tag such as `v0.1.0`. It publishes signed Linux amd64 and arm64 archives, checksums, and archive SBOMs to [GitHub Releases](https://github.com/rpcpool/tug/releases). Pushing the same tag checks the Nix build and publishes a Linux amd64 and arm64 controller image at `ghcr.io/rpcpool/tug:v0.1.0`. You can also run the tag with Nix using `nix run github:rpcpool/tug/v0.1.0 -- help`.

Deploy the standalone binary or use the image for a containerized controller. The image starts `tug controller` by default and accepts the same environment variables as the binary, including `NOMAD_ADDR`, `NOMAD_TOKEN`, and `TUG_BOOTSTRAP_REPO`.

## OpenTofu module

The [Nomad deployment module](modules/tug-controller) registers Tug as a service, bootstraps application specs from Git, and stores status in Nomad Variables. See the [OpenTofu example](examples/tofu-controller) for provider setup and inputs.

Use a tagged source checkout with `source = "git::https://github.com/rpcpool/tug.git//modules/tug-controller?ref=v0.1.0"`, or download the versioned `tug-controller_0.1.0.tar.gz` asset from the GitHub release.

The controller reads OIDC credentials from Vault at runtime. It can use a Nomad Workload Identity or a separate Nomad runtime token from Vault.

Preview release archives with `goreleaser release --snapshot --clean`. Set `TUG_BUILD_IMAGE=true` to also load a snapshot image into a local Docker daemon. Set `TUG_KO_PLATFORM=linux/arm64` for an arm64 image.

## License

The Tug application and CLI are licensed under the GNU Affero General Public License v3.0 only ([LICENSE](LICENSE)). The OpenTofu module is separately licensed under the Mozilla Public License 2.0 ([module LICENSE](modules/tug-controller/LICENSE)).
