job "guestbook" {
  datacenters = ["dc1"]
  type        = "service"

  update {
    health_check      = "task_states"
    min_healthy_time  = "1s"
    healthy_deadline  = "30s"
    progress_deadline = "60s"
  }

  group "guestbook" {
    count = 1

    task "guestbook" {
      driver = "raw_exec"

      config {
        command = "/bin/sh"
        args    = ["-c", "echo guestbook ready; exec sleep 3600"]
      }

      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
