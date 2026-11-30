# OpenTofu example

Configure `provider_token` for OpenTofu. Supply it through the Nomad provider's standard `NOMAD_TOKEN` environment variable. Tug obtains a separate runtime token from Vault.

Configure a Nomad Vault integration for the client nodes. The `tug-controller` Vault policy must read the Nomad credentials path and OIDC KV path. Configure the Nomad secrets engine role `tug-controller` to issue a least-privilege Nomad ACL token. Store the OIDC `client_secret` at `secret/data/tug/oidc`.

OpenTofu passes Vault paths and policy names in the job spec. Nomad fetches both credentials at task runtime, so the secret values do not enter OpenTofu configuration, plan, or state. The Nomad provider deployment token remains external to the module. Run `tofu init`, `tofu plan`, and `tofu apply`. Pin the image to a release tag or digest.
