application "guestbook" {
  source {
    repo_url        = "/integration/repo"
    path            = "guestbook-app"
    target_revision = "HEAD"
    poll_interval   = "1s"
  }

  destination {
    namespace = "default"
  }

  sync_policy {
    automated   = true
    prune       = true
    adopt       = false
    allow_empty = false
  }
}
