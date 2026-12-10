# Downloaded binary verification example

This Nomad batch job runs the Linux amd64 Gitsign v0.18.0 release. The trusted [patch template](verify-binary.json.tmpl) selects jobs with `tug.sigstore` metadata. It defines the Cosign image digest, signer identity, and issuer for this release.

Point an Application source at this directory. Load the patch template into the Tug controller's admission configuration. Use the same configuration with `tug diff`.

```sh
jq -n --rawfile patch examples/binary-verification/verify-binary.json.tmpl \
  '{mutations:[{match:{job_meta_keys:["tug.sigstore"]},patch_template:$patch}]}' \
  > admission.json
tug diff --app ./path/to/application.app.hcl --admission-file ./admission.json
```

Set `admission_json` on the Nomad controller module. Adjust the path for the module caller.

```hcl
admission_json = jsonencode({
  mutations = [{
    match          = { job_meta_keys = ["tug.sigstore"] }
    patch_template = file("${path.module}/examples/binary-verification/verify-binary.json.tmpl")
  }]
})
```

The `tug.sigstore` metadata value is a JSON array. Each entry identifies an `exec` main task by `group` and `task`, then supplies `binary_path`, `bundle_path`, `sha256`, and the trusted `signer` name `gitsign-release`. Declare both files as `mode = "file"` artifacts with literal HTTPS URLs free of query strings and fragments. Set the destinations directly under `local/`. Set the task's `config.command` to the binary path. Use 64 lowercase hexadecimal characters for `sha256`.

The patch adds a blocking Docker prestart task. It verifies a separate download of the binary against the publisher's Sigstore bundle. Both binary downloads use the same SHA-256 checksum. The `exec` task checks its local copy again before every start and passes the original arguments to the binary. Image admission rules that cover the group also apply to the injected verifier image.

Schedule the job on a Nomad client with the Docker and `exec` drivers enabled. The `exec` task needs `/bin/sh`, `/bin/sha256sum`, and `/bin/chmod` in its chroot. The client needs access to the verifier registry, release artifacts, and Sigstore trust services.

Update the release URLs and binary checksum together when upgrading Gitsign. Update the signer identity in the template to match the new release. To update Cosign for all jobs using this rule, change the image digest in the template and redeploy Tug.
