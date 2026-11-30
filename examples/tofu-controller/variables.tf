variable "nomad_address" {
  type = string
}
variable "provider_token" {
  type      = string
  sensitive = true
}
variable "bootstrap_repo" {
  type = string
}
variable "oidc_issuer_url" {
  type = string
}
variable "oidc_client_id" {
  type = string
}
variable "oidc_base_url" {
  type = string
}
