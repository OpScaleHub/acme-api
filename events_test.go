package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

func TestOrderEventsReachTheStream(t *testing.T) {
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	defer s.Shutdown()
	t.Setenv("NATS_URL", s.ClientURL())
	jsMu.Lock()
	jsc = nil
	jsMu.Unlock()

	ctx := context.Background()
	publish(ctx, orderEvent{ID: 7, Status: "paid", Email: "a@b.c", Total: 1299, At: time.Now()})
	publish(ctx, orderEvent{ID: 7, Status: "packed", At: time.Now()})

	rec := httptest.NewRecorder()
	events(rec, httptest.NewRequest("GET", "/events", nil))
	var out struct {
		Queue  string `json:"queue"`
		Stream struct {
			Messages uint64 `json:"messages"`
			Subjects uint64 `json:"subjects"`
		} `json:"stream"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err, rec.Body.String())
	}
	if out.Queue != "connected" || out.Stream.Messages != 2 || out.Stream.Subjects != 2 {
		t.Fatalf("events: %s", rec.Body.String())
	}
}
