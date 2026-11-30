package webui

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/store"
)

func TestStatusStreamRefreshesAfterWrite(t *testing.T) {
	st := store.NewObservableStatusStore(store.NewMemoryStore())
	mux := http.NewServeMux()
	Register(mux, st, nil)
	server := httptest.NewServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal("expected status stream")
	}
	scanner := bufio.NewScanner(response.Body)
	nextEvent := func() {
		t.Helper()
		for scanner.Scan() {
			if scanner.Text() == "event: status" {
				return
			}
		}
		t.Fatalf("expected status event: %v", scanner.Err())
	}
	nextEvent()
	status := store.ApplicationStatus{Namespace: "default", Application: "web", SyncStatus: store.SyncStatusSynced}
	if err := st.PutStatus(ctx, status); err != nil {
		t.Fatal(err)
	}
	nextEvent()
	before := st.Changes()
	status.UpdatedAt = time.Now()
	if err := st.PutStatus(ctx, status); err != nil {
		t.Fatal(err)
	}
	if st.Changes() != before {
		t.Fatal("timestamp-only status write sent an update")
	}
	if err := st.DeleteStatus(ctx, status.Namespace, status.Application); err != nil {
		t.Fatal(err)
	}
	nextEvent()
}

func TestScopedStatusStreamDoesNotRevealOtherProjectWrites(t *testing.T) {
	st := store.NewObservableStatusStore(store.NewMemoryStore())
	mux := http.NewServeMux()
	Register(mux, st, nil, Access{
		AnonymousRead: true,
		CanView:       func(context.Context, store.ApplicationStatus, []string) bool { return false },
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	reader := bufio.NewReader(response.Body)
	for _, want := range []string{"event: status\n", "data: {}\n", "\n"} {
		if line, err := reader.ReadString('\n'); err != nil || line != want {
			t.Fatalf("unexpected stream prelude %q: %v", line, err)
		}
	}
	if err := st.PutStatus(ctx, store.ApplicationStatus{Namespace: "default", Application: "private", Project: "private"}); err != nil {
		t.Fatal(err)
	}
	event := make(chan string, 1)
	go func() {
		line, _ := reader.ReadString('\n')
		event <- line
	}()
	select {
	case line := <-event:
		t.Fatalf("private write sent a status event: %q", line)
	case <-time.After(100 * time.Millisecond):
	}
}
