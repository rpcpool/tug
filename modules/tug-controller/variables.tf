# SPDX-License-Identifier: MPL-2.0
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

variable "image" {
  type        = string
  description = "Pinned Tug container image."
}
variable "datacenters" {
  type        = list(string)
  description = "Nomad datacenters for the controller."
}
variable "namespace" {
  type        = string
  default     = "default"
  description = "Nomad namespace for the controller job."
}
variable "node_pool" {
  type        = string
  default     = null
  description = "Nomad node pool for the controller. Uses the cluster default when unset."
}
variable "bootstrap_repo" {
  type        = string
  default     = ""
  nullable    = false
  description = "Git repository containing Tug application specs. Set this or applications_hcl."
}
variable "applications_hcl" {
  type        = string
  default     = ""
  nullable    = false
  description = "Inline Tug application specs. Set this or bootstrap_repo."
}
variable "bootstrap_path" {
  type    = string
  default = "."
}
variable "bootstrap_revision" {
  type        = string
  default     = "HEAD"
  description = "Git revision containing Tug app specs. A full commit ID pins the bootstrap catalog."
}

variable "git_ssh" {
  type = object({
    repo_url        = string
    key_secret_path = string
    known_hosts     = string
    uid             = optional(number, 65532)
  })
  default     = null
  description = "Optional private Git SSH source and its deploy key secret path, pinned host keys, and container user ID."

  validation {
    condition = var.git_ssh == null ? true : (
      try(trimspace(var.git_ssh.repo_url) != "", false) &&
      try(trimspace(var.git_ssh.key_secret_path) != "", false) &&
      try(trimspace(var.git_ssh.known_hosts) != "", false) &&
      var.git_ssh.uid >= 0 && floor(var.git_ssh.uid) == var.git_ssh.uid
    )
    error_message = "Set a nonempty repo_url, key_secret_path and known_hosts, and a nonnegative integer uid."
  }
}
variable "github_app_secret_path" {
  type        = string
  default     = ""
  nullable    = false
  description = "Vault KV v2 API path for the optional GitHub App credential file."

  validation {
    condition     = var.github_app_secret_path == "" || can(regex("^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*/data(/[A-Za-z0-9_.-]+)+$", var.github_app_secret_path))
    error_message = "Set a literal Vault KV v2 API path such as secret/data/nomad/example/workload-controller/github-app."
  }
}
variable "nomad_address" {
  type        = string
  description = "Nomad API address reachable from Tug."
}
variable "nomad_region" {
  type        = string
  default     = null
  description = "Nomad region for the controller job and runtime client. Uses the provider and API defaults when unset."
}
variable "nomad_var_namespace" {
  type        = string
  default     = null
  description = "Namespace for Tug status and audit variables. Defaults to the controller job namespace."
}
variable "nomad_event_namespace" {
  type        = string
  default     = ""
  nullable    = false
  description = "Single namespace for the Nomad event stream. Set this or nomad_event_namespaces. The default stream watches all namespaces."

  validation {
    condition     = !strcontains(var.nomad_event_namespace, ",")
    error_message = "Use nomad_event_namespaces to watch multiple namespaces."
  }
}
variable "nomad_event_namespaces" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "Namespaces for independent Nomad event streams. Set this or nomad_event_namespace."

  validation {
    condition     = alltrue([for namespace in var.nomad_event_namespaces : try(trimspace(namespace) != "" && !strcontains(namespace, ","), false)])
    error_message = "Each Nomad event namespace must be a nonempty name without commas."
  }
}
variable "nomad_workload_identity" {
  type        = bool
  default     = false
  description = "Use the task's default Nomad Workload Identity as the runtime API credential."
}
variable "vault_role" {
  type        = string
  default     = null
  description = "Vault JWT authentication role for the task. When set, the job uses this role in place of legacy Vault policies."
}
variable "vault_policies" {
  type    = list(string)
  default = ["tug-controller"]
}
variable "nomad_token_secret_path" {
  type        = string
  default     = "nomad/creds/tug-controller"
  description = "Vault Nomad secrets engine credentials path. The returned secret_id is used as NOMAD_TOKEN."
}
variable "oidc_issuer_url" {
  type    = string
  default = ""
}
variable "oidc_client_id" {
  type        = string
  default     = ""
  description = "OIDC client ID. Defaults to the client_id in the Vault OIDC secret."
}
variable "oidc_allowed_groups" {
  type        = list(string)
  default     = []
  description = "OIDC groups permitted to sign in. Project policies still determine access."
}
variable "oidc_secret_path" {
  type    = string
  default = "secret/data/tug/oidc"
}
variable "oidc_base_url" {
  type    = string
  default = ""
}
variable "opa_decision_url" {
  type        = string
  default     = ""
  description = "Optional OPA Data API URL for Nomad job decisions. An empty value disables OPA."
}
variable "admission_json" {
  type        = string
  default     = ""
  nullable    = false
  description = "Trusted JSON rules for job mutation and image verification."
}
variable "admission_policies" {
  type = object({
    sigstore_binary_verification = optional(object({
      image = string
      signers = map(object({
        certificate_identity        = optional(string)
        certificate_identity_regexp = optional(string)
        certificate_oidc_issuer     = string
      }))
    }))
  })
  default     = {}
  nullable    = false
  description = "Opt-in built-in admission policies. Sigstore binary verification uses a digest-pinned Cosign image and named trusted signers."

  validation {
    condition = var.admission_policies.sigstore_binary_verification == null ? true : try(
      can(regex("^[a-z0-9.:-]+/[a-z0-9._/-]+@sha256:[0-9a-f]{64}$", var.admission_policies.sigstore_binary_verification.image)) && length(var.admission_policies.sigstore_binary_verification.signers) > 0,
      false
    )
    error_message = "Sigstore binary verification requires a Cosign image with a registry and SHA-256 digest and at least one trusted signer."
  }

  validation {
    condition = var.admission_policies.sigstore_binary_verification == null ? true : alltrue([
      for name, signer in var.admission_policies.sigstore_binary_verification.signers : try(
        can(regex("^[a-zA-Z0-9][a-zA-Z0-9_.-]*$", name)) &&
        ((signer.certificate_identity != null) != (signer.certificate_identity_regexp != null)) &&
        (signer.certificate_identity == null || can(regex("^[^[:space:][:cntrl:]]+$", signer.certificate_identity))) &&
        (signer.certificate_identity_regexp == null || (signer.certificate_identity_regexp != "" && can(regexall(signer.certificate_identity_regexp, "")))) &&
        can(regex("^https://[^[:space:][:cntrl:]?#@]+$", signer.certificate_oidc_issuer)) &&
        !strcontains(jsonencode(signer), "$${"),
        false
      )
    ])
    error_message = "Each Sigstore signer needs a name, one literal identity or identity regexp, and a literal HTTPS OIDC issuer."
  }
}
variable "artifact_pins" {
  type = list(object({
    release_prefix = string
    version        = string
    sha256         = map(string)
  }))
  default     = []
  nullable    = false
  description = "Release artifact versions and SHA-256 digests to apply to jobs before planning and registration."
}
variable "nomad_job_regions" {
  type = map(object({
    address                = string
    namespace              = optional(string, "default")
    credential_secret_path = string
  }))
  default     = {}
  description = "Optional regional Nomad job clients. Each credential endpoint must return secret_id."

  validation {
    condition     = alltrue([for region in keys(var.nomad_job_regions) : can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]*$", region))])
    error_message = "Nomad job region names must begin with a letter or number and use letters, numbers, underscores, or hyphens."
  }
}
variable "projects_hcl" {
  type    = string
  default = ""
}
variable "http_expose" {
  type        = bool
  default     = true
  description = "Map the HTTP port to the host and register the service."
}
variable "allocation_readiness_port" {
  type        = number
  default     = null
  description = "Allocation port for a Nomad HTTP /readyz check when http_expose is false."

  validation {
    condition = var.allocation_readiness_port == null ? true : (
      var.allocation_readiness_port >= 1 &&
      var.allocation_readiness_port <= 65535 &&
      var.allocation_readiness_port == floor(var.allocation_readiness_port)
    )
    error_message = "allocation_readiness_port must be an integer from 1 to 65535."
  }
}
variable "http_listen_address" {
  type        = string
  default     = null
  description = "Address for the HTTP listener, including port. Defaults to all interfaces on http_port."
}
variable "extra_network_hcl" {
  type        = string
  default     = ""
  description = "Additional trusted HCL inside the controller group's network block."
}
variable "extra_tasks_hcl" {
  type        = string
  default     = ""
  description = "Additional trusted task blocks in the controller group."
}
variable "http_port" {
  type    = number
  default = 8080
}
variable "cpu" {
  type    = number
  default = 500
}
variable "memory_mb" {
  type    = number
  default = 768
}
variable "job_id" {
  type    = string
  default = "tug-controller"
}
