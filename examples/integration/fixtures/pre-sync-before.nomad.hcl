job "before" {
  datacenters = ["dc1"]
  type        = "batch"

  group "before" {
    task "before" {
      driver = "raw_exec"

      config {
        command = "/bin/sh"
        args    = ["-c", "echo guestbook before sync"]
      }

      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
