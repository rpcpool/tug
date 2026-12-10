# Job admission examples

Point an Application's source at either example directory and set its destination namespace to `default`. Use that directory's `rules.json` as the controller's admission file. Pass it to `tug diff --admission-file` to preview the same policy. The examples use the releases for Linux on amd64.

## Downloaded binary

The [binary rule](binary/rules.json) adds a checksum-pinned Cosign artifact and the published signature bundle to the Gitsign task. The patch tests the expected task and artifact fields before replacing the command. The new command verifies the downloaded Gitsign binary and executes that same file. It repeats verification on task restart and exits before running Gitsign if verification fails.

Use a separate bundle and signer identity for each binary. Keep the verifier and bundle at distinct paths. When updating the workload binary, update the expected source, bundle, and signer identity together. Tug's shared artifact pins can independently update the Cosign download.

## Container image

The [image rule](image/rules.json) checks the pause image's signature against Kubernetes's release signer. Tug uses the digest in the job for both verification and submission. Set `cosign` on the controller's and diff client's `PATH` to use image rules. For a private registry, configure read access for Cosign on the controller.

For a Nomad container deployment, build a Tug image with the trusted Cosign executable. Pass digest-pinned Tug and Cosign image references as `TUG_IMAGE` and `COSIGN_IMAGE` build arguments, then set the module's `image` input to the resulting image.

```dockerfile
ARG COSIGN_IMAGE
ARG TUG_IMAGE
FROM ${COSIGN_IMAGE} AS verifier
FROM ${TUG_IMAGE}
COPY --from=verifier --chmod=0555 /ko-app/cosign /usr/local/bin/cosign
ENV PATH="/usr/local/bin:${PATH}"
```
