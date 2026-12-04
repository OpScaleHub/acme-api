package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A failed connection is not remembered: the next call tries again (the
// database of a UAT copy may still be restoring when the app starts).
func TestDBRetriesAfterAFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Setenv("DATABASE_URL", "postgres://app:x@127.0.0.1:1/app?connect_timeout=1")
	if _, err := db(ctx); err == nil {
		t.Fatal("expected a connection error")
	}
	t.Setenv("DATABASE_URL", "")
	if _, err := db(ctx); err == nil || !strings.Contains(err.Error(), "no DATABASE_URL") {
		t.Fatalf("second call reused the first result: %v", err)
	}
}
