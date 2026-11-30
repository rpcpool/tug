project "production" {
  sources = ["https://github.com/example/platform-apps.git"]
  kinds = ["Job", "Namespace", "Variable"]
  view_groups = ["production-viewers"]
  sync_groups = ["production-deployers"]
  destination {
    region = "global"
    namespace = "production"
  }
}
