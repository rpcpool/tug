# Development instructions

## Project basics

Tug is a Go controller and CLI for reconciling Nomad resources from Git. Keep Nomad API access, project boundaries, reconciliation, and UI authorization consistent across CLI, HTTP handlers, and background workers.

## Development workflow

- Use the repository's Nix development shell (`nix develop`) for the pinned Go and release tools.
- Format Go changes with `gofmt` and run focused tests while iterating.
- Before handing off a change, run `go test ./...` and `nix flake check` when the environment permits. The GitHub Actions integration workflow exercises controller behavior against a disposable Nomad agent.
- Add or update tests and user documentation when behavior or configuration changes.
- Keep credentials, local state, generated binaries, and machine-specific configuration out of commits.
- Keep project authorization deny-by-default when a project policy is configured. Authorize user actions with verified OIDC claims.
- Maintainers dispatch the binary release workflow. The tagged workflow publishes the controller image. Release only at the release owner’s request.

## Project authorization

- Define project permissions with named roles, project-local group bindings, and explicit actions. Keep legacy project-file grants compatible.
- Use the same action checks for API requests and queued operations. Keep queued authorization claims in backend storage and remove them from browser responses.
- Limit anonymous access to explicitly public status. Keep plans, operations, and audit records behind the appropriate OIDC permissions.
- Keep the controller's Nomad and Consul credentials scoped to its backend work. Record verified OIDC subjects for user actions.
