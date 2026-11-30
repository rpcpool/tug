application_set "samples" {
  generator {
    git {
      repo_url    = "/integration/repo"
      directories = ["catalog/*"]
    }
  }

  template {
    name = "{{ .path_basename }}"
    source {
      repo_url = "/integration/repo"
      path     = "{{ .path }}"
    }
    destination {
      namespace = "{{ .path_basename }}"
    }
    sync_policy {
      automated = true
    }
  }
}
