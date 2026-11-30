job "after" {
  datacenters = ["dc1"]
  type        = "batch"

  group "after" {
    task "after" {
      driver = "raw_exec"

      config {
        command = "/bin/sh"
        args    = ["-c", "echo guestbook after sync"]
      }

      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
