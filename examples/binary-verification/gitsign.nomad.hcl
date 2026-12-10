job "gitsign-version" {
  type        = "batch"
  datacenters = ["dc1"]

  constraint {
    attribute = "${attr.cpu.arch}"
    value     = "amd64"
  }

  meta = {
    "tug.sigstore" = jsonencode([{
      group       = "main"
      task        = "gitsign"
      binary_path = "local/gitsign"
      bundle_path = "local/gitsign.bundle"
      sha256      = "2bc625472a08fea3bb6a57982c7d8b4978d1032251d305ceef3bf2ded0ca4483"
      signer      = "gitsign-release"
    }])
  }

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

      artifact {
        source      = "https://github.com/sigstore/gitsign/releases/download/v0.18.0/gitsign_0.18.0_linux_amd64.bundle"
        destination = "local/gitsign.bundle"
        mode        = "file"
      }

      config {
        command = "local/gitsign"
        args    = ["--version"]
      }
    }
  }
}
