terraform {
  required_providers {
    nomad = {
      source  = "hashicorp/nomad"
      version = ">= 2.3.0, < 3.0.0"
    }
  }
}

provider "nomad" {
  address   = var.nomad_address
  secret_id = var.provider_token
}

module "tug" {
  source = "../../modules/tug-controller"

  image                   = "ghcr.io/rpcpool/tug:v0.1.0"
  datacenters             = ["dc1"]
  bootstrap_repo          = var.bootstrap_repo
  bootstrap_path          = "apps"
  nomad_address           = var.nomad_address
  vault_policies          = ["tug-controller"]
  nomad_token_secret_path = "nomad/creds/tug-controller"
  oidc_issuer_url         = var.oidc_issuer_url
  oidc_client_id          = var.oidc_client_id
  oidc_secret_path        = "secret/data/tug/oidc"
  oidc_base_url           = var.oidc_base_url
  projects_hcl            = file("${path.module}/projects.hcl")
}
