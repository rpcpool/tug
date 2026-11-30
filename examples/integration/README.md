# Nomad integration test

GitHub Actions runs this suite on pull requests and pushes. The workflow builds Tug from the checked-out source, starts a disposable Nomad development agent in a container, then runs `check.sh` on the runner.

The fixtures exercise refusing unowned jobs, adopting an existing job, running pre-sync and post-sync hooks in order, retaining inventory when Git becomes empty, and generating Applications from Git. The suite also checks Nomad resource waves and placement across namespaces and node pools.

The workflow needs a Linux runner with Docker, outbound access for Go dependencies and the Nomad image, and permission to run the disposable Nomad container with its development-mode `raw_exec` driver. The fixture uses ephemeral data and local services only.

Review the `Integration` workflow in GitHub Actions for logs when a scenario fails. `check.sh` prints Tug and Nomad state before reporting a timeout.
