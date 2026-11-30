if (window.EventSource) {
  const stream = new EventSource("/events/status");
  stream.addEventListener("status", () => {
    document.body.dispatchEvent(new Event("tug-status"));
  });
  stream.addEventListener("session-ended", () => {
    stream.close();
    window.location.assign("/auth/login");
  });
  window.addEventListener("pagehide", () => stream.close());
  window.addEventListener("pageshow", (event) => {
    if (event.persisted) window.location.reload();
  });
}
