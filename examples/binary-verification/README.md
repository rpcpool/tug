# Downloaded binary verification example

This Nomad batch job runs the Linux amd64 Gitsign v0.18.0 release. Point an Application source at this directory. Enable the built-in Sigstore policy in the Tug controller module and supply the Cosign image digest and signer for this release.

```hcl
admission_policies = {
  sigstore_binary_verification = {
    image = "ghcr.io/sigstore/cosign/cosign@sha256:9e5c2f2edc34351160407ca3416c61855bdf9403c3c5936e0f0be7fc261611b8"
    signers = {
      gitsign-release = {
        certificate_identity    = "https://github.com/sigstore/gitsign/.github/workflows/release.yml@refs/tags/v0.18.0"
        certificate_oidc_issuer = "https://token.actions.githubusercontent.com"
      }
    }
  }
}
```

The `tug.sigstore` metadata value is a JSON array. Each entry identifies an `exec` main task by `group` and `task`, then supplies `binary_path`, `bundle_path`, `sha256`, and the trusted `signer` name `gitsign-release`. Declare both files as `mode = "file"` artifacts with literal HTTPS URLs free of query strings and fragments. Set the destinations directly under `local/`. Set the task's `config.command` to the binary path. Use 64 lowercase hexadecimal characters for `sha256`.

The policy adds a blocking Docker prestart task. It verifies a separate download of the binary against the publisher's Sigstore bundle. Both binary downloads use the same SHA-256 checksum. The `exec` task checks its local copy again before every start and passes the original arguments to the binary. Image admission rules that cover the group also apply to the injected verifier image. If an artifact pin matches the binary, its resulting checksum must agree with the job metadata.

Schedule the job on a Nomad client with the Docker and `exec` drivers enabled. The `exec` task needs `/bin/sh`, `/bin/sha256sum`, and `/bin/chmod` in its chroot. The client needs access to the verifier registry, release artifacts, and Sigstore trust services.

Update the release URLs and binary checksum together when upgrading Gitsign. Update the controller's trusted signer if the certificate identity changes. To update Cosign for all jobs using this rule, change the image digest in the module input and redeploy Tug.
