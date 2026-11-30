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

resource "nomad_job" "tug" {
  jobspec = templatefile("${path.module}/job.nomad.hcl.tftpl", {
    job_id           = var.job_id
    datacenters      = var.datacenters
    http_port        = var.http_port
    image            = var.image
    nomad_address    = var.nomad_address
    vault_policies   = var.vault_policies
    nomad_token_path = var.nomad_token_secret_path
    bootstrap_repo   = var.bootstrap_repo
    bootstrap_path   = var.bootstrap_path
    oidc_issuer_url  = var.oidc_issuer_url
    oidc_client_id   = var.oidc_client_id
    oidc_secret_path = var.oidc_secret_path
    oidc_base_url    = var.oidc_base_url
    projects_hcl     = var.projects_hcl
    cpu              = var.cpu
    memory_mb        = var.memory_mb
  })
}
