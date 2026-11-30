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
variable "bootstrap_repo" {
  type        = string
  description = "Git repository containing Tug app specs."
}
variable "bootstrap_path" {
  type    = string
  default = "."
}
variable "nomad_address" {
  type        = string
  description = "Nomad API address reachable from Tug."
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
  type    = string
  default = ""
}
variable "oidc_secret_path" {
  type    = string
  default = "secret/data/tug/oidc"
}
variable "oidc_base_url" {
  type    = string
  default = ""
}
variable "projects_hcl" {
  type    = string
  default = ""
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
