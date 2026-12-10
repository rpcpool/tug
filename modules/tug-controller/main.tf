# SPDX-License-Identifier: MPL-2.0
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    nomad = {
      source  = "hashicorp/nomad"
      version = ">= 2.3.0, < 3.0.0"
    }
  }
}

locals {
  nomad_event_namespaces = [for namespace in var.nomad_event_namespaces : try(trimspace(namespace), "")]

  binary_verification_json = var.binary_verification == null ? "" : jsonencode({
    image = var.binary_verification.image
    signers = {
      for name, signer in var.binary_verification.signers : name => {
        for field, value in signer : field => value if value != null
      }
    }
  })
}

resource "nomad_job" "tug" {
  jobspec = templatefile("${path.module}/job.nomad.hcl.tftpl", {
    job_id                  = var.job_id
    namespace               = var.namespace
    datacenters             = var.datacenters
    node_pool               = var.node_pool
    http_expose             = var.http_expose
    http_listen_address     = coalesce(var.http_listen_address, ":${var.http_port}")
    extra_network_hcl       = var.extra_network_hcl
    extra_tasks_hcl         = var.extra_tasks_hcl
    http_port               = var.http_port
    image                   = var.image
    nomad_address           = var.nomad_address
    nomad_region            = var.nomad_region
    nomad_var_namespace     = coalesce(var.nomad_var_namespace, var.namespace)
    nomad_workload_identity = var.nomad_workload_identity
    nomad_event_namespace   = coalesce(trimspace(var.nomad_event_namespace), "*")
    nomad_event_namespaces  = local.nomad_event_namespaces
    nomad_job_regions       = var.nomad_job_regions
    vault_policies          = var.vault_policies
    vault_role              = var.vault_role
    nomad_token_path        = var.nomad_token_secret_path
    bootstrap_repo          = var.bootstrap_repo
    applications_hcl        = var.applications_hcl
    bootstrap_path          = var.bootstrap_path
    bootstrap_revision      = var.bootstrap_revision
    git_ssh                 = var.git_ssh
    oidc_issuer_url         = var.oidc_issuer_url
    oidc_client_id          = var.oidc_client_id
    oidc_allowed_groups     = var.oidc_allowed_groups
    oidc_secret_path        = var.oidc_secret_path
    oidc_base_url           = var.oidc_base_url
    admission_json          = var.admission_json
    artifact_pins           = var.artifact_pins
    binary_verification     = local.binary_verification_json
    opa_decision_url        = var.opa_decision_url
    projects_hcl            = var.projects_hcl
    cpu                     = var.cpu
    memory_mb               = var.memory_mb

    allocation_readiness_port = var.allocation_readiness_port
  })

  lifecycle {
    precondition {
      condition     = var.allocation_readiness_port == null || !var.http_expose
      error_message = "Set http_expose to false when using allocation_readiness_port."
    }

    precondition {
      condition     = (var.bootstrap_repo != "") != (var.applications_hcl != "")
      error_message = "Set exactly one of bootstrap_repo and applications_hcl."
    }

    precondition {
      condition     = trimspace(var.nomad_event_namespace) == "" || length(local.nomad_event_namespaces) == 0
      error_message = "Set only one of nomad_event_namespace and nomad_event_namespaces."
    }

    precondition {
      condition     = !contains(local.nomad_event_namespaces, "*") || length(toset(local.nomad_event_namespaces)) == 1
      error_message = "The Nomad event namespace wildcard must be used alone."
    }
  }
}
