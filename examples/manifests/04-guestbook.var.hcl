variable "nomad/jobs/guestbook" {
  namespace = "guestbook"
  items = {
    APP_ENV   = "production"
    LOG_LEVEL = "info"
  }
}
