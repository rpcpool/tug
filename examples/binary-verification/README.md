# Downloaded binary verification example

This Nomad batch job runs the Linux amd64 Gitsign v0.18.0 release. Point an Application source at this directory. Apply the verifier configuration to the Tug controller and pass the same configuration to `tug diff` when previewing the job.

```sh
export TUG_BINARY_VERIFICATION="$(cat examples/binary-verification/config.json)"
tug diff --app ./path/to/application.app.hcl
```

For a controller deployed through the Nomad module, set `binary_verification = jsondecode(file("examples/binary-verification/config.json"))`, using a path relative to the module caller.

The `gitsign` task lists its executable and publisher bundle. Its `tug.sigstore` job metadata references the `gitsign-release` signer from the controller configuration. Tug injects a Docker prestart task that downloads and verifies those files. Schedule the job on a Nomad client with the Docker and `exec` drivers enabled. The `exec` task needs `/bin/sh`, `/bin/sha256sum`, and `/bin/chmod` in its chroot. The client needs access to the verifier registry, release artifacts, and Sigstore trust services.

Update the release URLs and binary SHA-256 together when upgrading Gitsign. Update the trusted signer if the certificate identity or issuer changes. Change the verifier image digest in controller configuration to upgrade Cosign for every opted-in job.
