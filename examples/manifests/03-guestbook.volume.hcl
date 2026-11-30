volume "guestbook-data" {
  name         = "guestbook-data"
  namespace    = "guestbook"
  type         = "csi"
  plugin_id    = "nfs"
  capacity_min = 1073741824
  capacity_max = 5368709120

  capability {
    access_mode     = "single-node-writer"
    attachment_mode = "file-system"
  }
}
