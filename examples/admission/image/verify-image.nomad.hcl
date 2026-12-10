job "verify-image" {
  datacenters = ["dc1"]

  group "main" {
    task "pause" {
      driver = "docker"
      config {
        image = "registry.k8s.io/pause@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"
      }
    }
  }
}
