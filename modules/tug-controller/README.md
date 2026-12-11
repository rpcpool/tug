# Tug controller Nomad module

This module is licensed under the Mozilla Public License 2.0. See [LICENSE](LICENSE).

The module registers one Tug controller allocation and persists application status and audit events in Nomad Variables. Keep one replica and avoid overlapping deployments. The controller keeps OIDC sessions and reconciliation locks in process memory.

Configure the Nomad provider in the caller. It uses the provider's `NOMAD_TOKEN` to register the job. Tug uses separate runtime credentials.

## Catalog and placement

Choose `bootstrap_repo` for a Git application catalog or `applications_hcl` for inline application specs. Pin a Git catalog with `bootstrap_revision` when the deployment needs a fixed revision.

Set `namespace`, `datacenters`, and `node_pool` to place the job. Set `nomad_region` to select the job region and the runtime API region. The controller stores variables in its job namespace by default. Use `nomad_event_namespaces = ["apps", "services"]` to watch explicit namespaces with independent streams. You can also use `nomad_event_namespace` for a single namespace. Omit both to watch all namespaces.

## Runtime credentials

Set `nomad_workload_identity = true` to use the task's default Nomad Workload Identity. Attach a Nomad ACL policy to the `tug` task of the `controller` group. Scope it to the status and audit variable paths, the event namespaces, and the application resources Tug manages.

With the default credential mode, Tug gets a Nomad token from the Vault Nomad secrets engine path set in `nomad_token_secret_path`. Scope the Vault role to that path and the Nomad policy to the controller's resources. Set `vault_role` for an explicit Vault JWT role. Set `vault_policies = []` to use the Nomad client's default Vault role.

## HTTP and OIDC

The module maps the HTTP port and registers a service with a `/readyz` check by default. To serve Tug through a proxy in the same group, set `http_listen_address = "127.0.0.1:8080"` and `http_expose = false`. Use `extra_tasks_hcl` for the proxy task and `extra_network_hcl` for additional bridge settings.

Set `allocation_readiness_port` with `http_expose = false` to make deployment health depend on an HTTP check at `/readyz`. The readiness task must listen on that port on the allocation IP. The module registers the check in Nomad and leaves the port unmapped on the host.

For OIDC, set `oidc_issuer_url`, `oidc_base_url`, and `oidc_secret_path`. Register `/auth/callback` at the browser-facing base URL. The task reads `client_secret` from Vault at runtime. It also reads `client_id` unless supplied as `oidc_client_id`. The OIDC path needs Vault access in both Nomad credential modes. Use `oidc_allowed_groups` to restrict sign-in and `projects_hcl` to define project access.

## Private Git sources

For a private Git source over SSH, set `git_ssh.repo_url` to the exact repository URL used by the application. Set `git_ssh.key_secret_path` to the KV v2 API path that contains `private_key` and `git_ssh.known_hosts` to the trusted host keys in OpenSSH `known_hosts` format. Grant the runtime secret-store credential read access to the key and grant the deploy key read-only access on the Git host. Tug uses native SSH and reads the key from its task secret directory. Set `git_ssh.uid` for images that run as a user other than the supplied Tug image's UID `65532`.

### GitHub App authentication

For a private GitHub repository over HTTPS, install a GitHub App with read-only Contents permission on the repositories Tug manages. Set `github_app_secret_path` to the Vault KV v2 API path for the App credentials.

```hcl
github_app_secret_path = "secret/data/nomad/example/workload-controller/github-app"
```

Store these fields in Vault.

- `app_id` and `installation_id` as positive integers or their decimal string forms.
- `private_key` as the GitHub App's PEM string.
- `repositories` as an array of allowed `owner/repo` strings, such as `["example-org/workload-config"]`.

Allow the Tug task's Vault workload role to read that path. Nomad renders the credential file for the supplied controller image's UID and GID `65532` with mode `0400`. Tug receives the file path through `TUG_GITHUB_APP_CREDENTIALS_FILE` and exchanges the key for short-lived installation tokens. Updating the Vault credential restarts the task. [GitHub App installation access tokens](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)

## Job policy

Set `admission_json` to trusted admission rules for task-group mutation and image signature verification. To enable image verification, use a controller image with Cosign on its `PATH`. See the [admission examples](../../examples/admission) for static patches and image checks.

Set `admission_policies.sigstore_binary_verification` to enable the built-in policy for `tug.sigstore` job metadata. Supply a digest-pinned Cosign image and named trusted signers. Each signer specifies a `certificate_identity` or `certificate_identity_regexp` and a `certificate_oidc_issuer`. The module appends the built-in policy after custom mutations in `admission_json` and retains custom image checks. See the [Gitsign example](../../examples/binary-verification) for a module configuration and jobspec.

Set `artifact_pins` to a list of release pins with `release_prefix`, `version`, and `sha256` fields. Tug applies each pin to matching jobs before planning and registration. See [shared artifact pins](../../README.md#shared-artifact-pins) for a Cosign example and update behavior.

Set `opa_decision_url` to an OPA Data API decision endpoint to check jobs before registration. If you run OPA in the controller group, add the OPA task through `extra_tasks_hcl` and use a loopback URL. See the [OPA example](../../examples/opa) for the decision contract.

## Regional job credentials

Set `nomad_region` to the default client's region and add any additional endpoint to `nomad_job_regions`. Each entry supplies `address`, an optional `namespace` for events and HCL parsing, and `credential_secret_path`. The task reads the endpoint's `secret_id` into its secrets directory and restarts when the token changes. Authorize only the credential endpoints this controller needs and scope each token to its application namespaces.

```hcl
nomad_job_regions = {
  west = {
    address                = "https://nomad-west.example.com:4646"
    namespace              = "workloads"
    credential_secret_path = "nomad-west/creds/tug"
  }
}
```

Each additional region watches its configured namespace with a separate reconnect cursor. `nomad_event_namespace` and `nomad_event_namespaces` configure the default client's event streams. The default client also keeps the state stores.

See [the example](../../examples/tofu-controller) for a complete caller configuration.
