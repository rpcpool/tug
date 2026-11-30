# Tug controller Nomad module

This module is licensed under the Mozilla Public License 2.0. See [LICENSE](LICENSE).

Registers Tug as a Nomad service, bootstraps application specs from Git, and persists status in Nomad Variables. The Nomad provider must be configured by the caller.

The job retrieves Tug's runtime Nomad token and optional OIDC client secret from Vault at task runtime. The OpenTofu configuration and job spec contain only Vault paths and policy names. Nomad clients need a Vault integration, and the referenced Vault policy must allow access to those paths. Configure a Nomad secrets engine role with a least-privilege ACL policy.

The Nomad provider credential is supplied separately through the provider's `NOMAD_TOKEN` environment variable. The provider uses it to register the job and does not take it as a module input.

See [the example](../../examples/tofu-controller) for a complete caller configuration.
