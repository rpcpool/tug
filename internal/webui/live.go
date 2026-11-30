package webui

import (
	"fmt"
	"net/http"
	"time"
)

type statusChanges interface{ Changes() <-chan struct{} }

func streamStatus(changes statusChanges, auth *OIDC, allowAnonymous, scoped bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controller := http.NewResponseController(w)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache, no-store")
		w.Header().Set("X-Accel-Buffering", "no")

		send := func(message string) error {
			_ = controller.SetWriteDeadline(time.Now().Add(10 * time.Second))
			defer controller.SetWriteDeadline(time.Time{})
			if _, err := fmt.Fprint(w, message); err != nil {
				return err
			}
			return controller.Flush()
		}

		var changed <-chan struct{}
		if !scoped {
			changed = changes.Changes()
		}
		if err := send("event: status\ndata: {}\n\n"); err != nil {
			return
		}
		ping := time.NewTicker(15 * time.Second)
		defer ping.Stop()
		for {
			message := ": keepalive\n\n"
			select {
			case <-r.Context().Done():
				return
			case <-ping.C:
				// Scoped clients refresh filtered status on a fixed interval.
				if scoped {
					message = "event: status\ndata: {}\n\n"
				}
			case <-changed:
				changed = changes.Changes()
				message = "event: status\ndata: {}\n\n"
			}
			if auth != nil && !allowAnonymous && auth.Identity(r) == "" {
				_ = send("event: session-ended\ndata: {}\n\n")
				return
			}
			if err := send(message); err != nil {
				return
			}
		}
	})
}
