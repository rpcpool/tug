application "guestbook" {
  namespace   = "default"
  project     = "default"
  description = "Sample Guestbook application deployed to Nomad by tug"

  source {
    repo_url        = "https://github.com/example/guestbook-nomad.git"
    path            = "manifests"
    target_revision = "main"
    poll_interval   = "1m"
  }

  destination {
    namespace = "guestbook"
    region    = "global"
  }

  sync_policy {
    automated = true
    prune     = true
    self_heal = true
  }
}
