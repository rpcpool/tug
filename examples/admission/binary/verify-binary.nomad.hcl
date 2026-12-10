job "verify-binary" {
  type        = "batch"
  datacenters = ["dc1"]

  group "main" {
    task "gitsign" {
      driver = "exec"
      user   = "nobody"

      artifact {
        source      = "https://github.com/sigstore/gitsign/releases/download/v0.18.0/gitsign_0.18.0_linux_amd64"
        destination = "local/gitsign"
        mode        = "file"
        chown       = true
      }

      config {
        command = "local/gitsign"
        args    = ["--version"]
      }
    }
  }
}
