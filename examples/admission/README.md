# Job admission examples

Point an Application's source at either example directory and set its destination namespace to `default`. Use that directory's `rules.json` as the controller's admission file. Pass it to `tug diff --admission-file` to preview the same policy. The examples use the releases for Linux on amd64.

## Downloaded binary

The [binary rule](binary/rules.json) adds the published signature bundle to the Gitsign task. The patch tests the expected task and artifact fields before replacing the command. The new command uses an operator-installed Cosign verifier and trusted root to verify the downloaded binary, then executes that same file. It repeats verification on task restart and exits before running Gitsign if verification fails.

On each eligible Nomad client, install a verified Cosign 3.x binary at `/usr/local/bin/cosign`. Provision the authenticated public Sigstore `trusted_root.json` at `/etc/sigstore/trusted_root.json` through client provisioning and keep it current. Keep both files and their parent directories root-owned and unwritable by the task user. Make the paths available under the same names in the Nomad `exec` chroot. The default chroot includes `/usr` and `/etc`. Cosign runs with an empty environment and uses the trusted root file for bundle verification. [Sigstore TUF repository](https://github.com/sigstore/root-signing) · [Nomad exec chroot](https://developer.hashicorp.com/nomad/docs/deploy/task-driver/exec)

Use a separate bundle and signer identity for each binary. When updating the workload binary, update the expected source, bundle, and signer identity together.

## Container image

The [image rule](image/rules.json) checks the pause image's signature against Kubernetes's release signer. Tug uses the digest in the job for both verification and submission. Set `cosign` on the controller's and diff client's `PATH` to use image rules. For a private registry, configure read access for Cosign on the controller.

For a generated Connect sidecar or gateway, set `connect.sidecar_task.config.image` to a literal image reference covered by a rule, in `registry/repository@sha256:<digest>` form. Tug rejects the default Envoy image because Nomad resolves it on the client. For exported jobs that include generated task entries, remove those entries and define the task configuration in `connect.sidecar_task`. [Nomad sidecar task configuration](https://developer.hashicorp.com/nomad/docs/job-specification/sidecar_task)

For a Nomad container deployment, build a Tug image with the trusted Cosign executable. Pass digest-pinned Tug and Cosign image references as `TUG_IMAGE` and `COSIGN_IMAGE` build arguments, then set the module's `image` input to the resulting image.

```dockerfile
ARG COSIGN_IMAGE
ARG TUG_IMAGE
FROM ${COSIGN_IMAGE} AS verifier
FROM ${TUG_IMAGE}
COPY --from=verifier --chmod=0555 /ko-app/cosign /usr/local/bin/cosign
ENV PATH="/usr/local/bin:${PATH}"
```
