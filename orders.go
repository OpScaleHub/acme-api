package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
)

// Orders are the demo's real data: kept in the app's PostgreSQL
// (needs.postgres), so backups and restored copies (UAT, previews) carry them.
var (
	poolOnce sync.Once
	pool     *pgxpool.Pool
	poolErr  error
)

func db(ctx context.Context) (*pgxpool.Pool, error) {
	poolOnce.Do(func() {
		url := os.Getenv("DATABASE_URL")
		if url == "" {
			poolErr = fmt.Errorf("no DATABASE_URL")
			return
		}
		if pool, poolErr = pgxpool.New(context.Background(), url); poolErr != nil {
			return
		}
		// Schema and seed, once per start, in one transaction; an advisory
		// lock keeps replicas starting together from racing.
		tx, err := pool.Begin(ctx)
		if err != nil {
			poolErr = err
			return
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err = tx.Exec(ctx, `select pg_advisory_xact_lock(4242)`); err == nil {
			if err = migrate(ctx, tx); err == nil {
				err = tx.Commit(ctx)
			}
		}
		poolErr = err
	})
	return pool, poolErr
}

var items = []string{"coffee beans", "mug", "grinder", "filter papers", "kettle"}

type order struct {
	ID   int64     `json:"id"`
	Item string    `json:"item"`
	Qty  int       `json:"qty"`
	At   time.Time `json:"at"`
}

// orders: GET lists the latest orders and the total; POST places one.
func orders(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "orders "+r.Method)
	defer span.End()
	p, err := db(ctx)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	if r.Method == http.MethodPost {
		var o order
		err := p.QueryRow(ctx, `insert into orders(item, qty) values ($1, $2) returning id, item, qty, at`,
			items[rand.IntN(len(items))], 1+rand.IntN(3)).Scan(&o.ID, &o.Item, &o.Qty, &o.At)
		if err != nil {
			span.RecordError(err)
			http.Error(w, "couldn't place the order", http.StatusInternalServerError)
			return
		}
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(o)
		return
	}
	var total int64
	_ = p.QueryRow(ctx, `select count(*) from orders`).Scan(&total)
	rows, err := p.Query(ctx, `select id, item, qty, at from orders order by id desc limit 5`)
	if err != nil {
		http.Error(w, "couldn't read orders", http.StatusInternalServerError)
		return
	}
	defer rows.Close()
	latest := []order{}
	for rows.Next() {
		var o order
		if rows.Scan(&o.ID, &o.Item, &o.Qty, &o.At) == nil {
			latest = append(latest, o)
		}
	}
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"total": total, "latest": latest})
}
