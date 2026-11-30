quota "guestbook-quota" {
  description = "Resource limits for the guestbook namespace"

  limit {
    region = "global"
    region_limit {
      cpu    = 2000
      memory = 2048
    }
  }
}
