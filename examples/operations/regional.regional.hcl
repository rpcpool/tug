regional_deployment "checkout" {
  template {
    project = "commerce"

    source {
      repo_url        = "https://github.com/example/checkout-nomad.git"
      path            = "manifests"
      target_revision = "main"
    }

    destination {
      namespace = "checkout"
    }

    sync_policy {
      automated = true
    }
  }

  target "us-east" {
    variables = { replicas = "2" }
  }

  target "eu-west" {
    variables = { replicas = "3" }
  }

  rollout {
    group "canary" {
      regions = ["us-east"]
    }

    group "production" {
      regions      = ["eu-west"]
      max_parallel = 1
    }
  }
}
