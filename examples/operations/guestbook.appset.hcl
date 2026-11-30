application_set "guestbook" {
  template {
    name = "guestbook-{{ .environment }}"

    source {
      repo_url        = "https://github.com/example/guestbook-nomad.git"
      path            = "manifests"
      target_revision = "{{ .revision }}"
    }

    destination {
      namespace = "guestbook-{{ .environment }}"
    }

    sync_policy {
      automated = true
    }
  }

  generator {
    list {
      elements = [
        { environment = "dev", revision = "main" },
        { environment = "staging", revision = "staging" },
      ]
    }
  }
}
