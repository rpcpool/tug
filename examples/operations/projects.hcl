project "commerce" {
  sources     = ["https://github.com/example/checkout-nomad.git"]
  kinds       = ["Job", "Variable"]
  view_groups = ["commerce-observers"]
  sync_groups = ["commerce-deployers"]
  # public_read = true # Expose status without sign-in when --anonymous-read is enabled.

  destination {
    region    = "us-east"
    namespace = "checkout"
  }

  destination {
    region    = "eu-west"
    namespace = "checkout"
  }
}
