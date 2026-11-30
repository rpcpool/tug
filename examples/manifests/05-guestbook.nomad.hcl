job "guestbook" {
  namespace   = "guestbook"
  region      = "global"
  datacenters = ["dc1"]
  type        = "service"

  group "web" {
    count = 2

    task "server" {
      driver = "docker"

      config {
        image = "ghcr.io/example/guestbook:v1.0.0"
        ports = ["http"]
      }

      resources {
        cpu    = 250
        memory = 256
      }
    }
  }
}
