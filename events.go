package main

// Order events on the message queue HVO gives the app (hvo.yaml
// needs.queue): every status change is published to the ORDERS stream
// (shop.orders.<status>), and a durable consumer turns paid orders into
// loyalty points. HVO hands the connection over as NATS_URL plus
// NATS_USER_JWT/NATS_USER_SEED (the app's own account on the shared
// server); without needs.queue the shop runs as before.

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
)

const (
	streamName   = "ORDERS"
	loyaltyGroup = "loyalty"
)

type orderEvent struct {
	ID     int64     `json:"id"`
	Status string    `json:"status"`
	Email  string    `json:"email,omitempty"`
	Total  int       `json:"totalCents,omitempty"`
	At     time.Time `json:"at"`
}

var (
	jsMu sync.Mutex
	jsc  jetstream.JetStream
)

// queue connects once (retrying on later calls) and makes sure the stream
// exists: file storage, a week of history, 256 MiB at most (the account's
// storage is capped by needs.queue.storage).
func queue(ctx context.Context) jetstream.JetStream {
	jsMu.Lock()
	defer jsMu.Unlock()
	if jsc != nil {
		return jsc
	}
	url := os.Getenv("NATS_URL")
	if url == "" {
		return nil
	}
	opts := []nats.Option{nats.Name("acme-api"), nats.MaxReconnects(-1)}
	if j, s := os.Getenv("NATS_USER_JWT"), os.Getenv("NATS_USER_SEED"); j != "" && s != "" {
		opts = append(opts, nats.UserJWTAndSeed(j, s))
	}
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		log.Printf("queue: %v", err)
		return nil
	}
	js, err := jetstream.New(nc)
	if err == nil {
		_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
			Name: streamName, Subjects: []string{"shop.orders.>"}, Storage: jetstream.FileStorage,
			MaxAge: 7 * 24 * time.Hour, MaxBytes: 256 << 20,
		})
	}
	if err != nil {
		log.Printf("queue: %v", err)
		nc.Close()
		return nil
	}
	jsc = js
	return jsc
}

// publish is best effort: the order stands without its event.
func publish(ctx context.Context, e orderEvent) {
	js := queue(ctx)
	if js == nil {
		return
	}
	ctx, span := tracer.Start(ctx, "publish shop.orders."+e.Status)
	defer span.End()
	b, _ := json.Marshal(e)
	if _, err := js.Publish(ctx, "shop.orders."+e.Status, b); err != nil {
		span.RecordError(err)
		log.Printf("queue: order %d %s not published: %v", e.ID, e.Status, err)
	}
}

// loyalty consumes paid orders: one point per dollar, at most once per
// order (the order id is the key), acknowledged after the database write.
func loyalty(ctx context.Context) {
	for ctx.Err() == nil {
		if js := queue(ctx); js != nil {
			if err := consumeLoyalty(ctx, js); err != nil {
				log.Printf("loyalty: %v", err)
			}
		}
		time.Sleep(15 * time.Second)
	}
}

func consumeLoyalty(ctx context.Context, js jetstream.JetStream) error {
	p, err := db(ctx)
	if err != nil {
		return err
	}
	if _, err := p.Exec(ctx, `create table if not exists loyalty (email text primary key, points int not null default 0,
		orders int not null default 0, updated_at timestamptz not null default now());
		create table if not exists loyalty_orders (order_id bigint primary key)`); err != nil {
		return err
	}
	c, err := js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Durable: loyaltyGroup, FilterSubject: "shop.orders.paid", AckPolicy: jetstream.AckExplicitPolicy,
		MaxDeliver: 10, AckWait: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	cc, err := c.Consume(func(m jetstream.Msg) {
		var e orderEvent
		if json.Unmarshal(m.Data(), &e) != nil || e.Email == "" {
			_ = m.Term()
			return
		}
		ctx, span := tracer.Start(context.Background(), "loyalty points")
		defer span.End()
		span.SetAttributes(attribute.Int64("order.id", e.ID))
		tx, err := p.Begin(ctx)
		if err != nil {
			_ = m.Nak()
			return
		}
		defer func() { _ = tx.Rollback(ctx) }()
		tag, err := tx.Exec(ctx, `insert into loyalty_orders(order_id) values ($1) on conflict do nothing`, e.ID)
		if err == nil && tag.RowsAffected() == 1 {
			_, err = tx.Exec(ctx, `insert into loyalty(email, points, orders) values ($1, $2, 1)
				on conflict (email) do update set points = loyalty.points + $2, orders = loyalty.orders + 1, updated_at = now()`,
				strings.ToLower(e.Email), e.Total/100)
		}
		if err == nil {
			err = tx.Commit(ctx)
		}
		if err != nil {
			span.RecordError(err)
			_ = m.Nak()
			return
		}
		_ = m.Ack()
	})
	if err != nil {
		return err
	}
	<-ctx.Done()
	cc.Stop()
	return nil
}

// loyaltyPoints: GET /loyalty?email=
func loyaltyPoints(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	email := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("email")))
	out := map[string]any{"email": email, "points": 0, "orders": 0}
	if p, err := db(ctx); err == nil && email != "" {
		var pts, n int
		if p.QueryRow(ctx, `select points, orders from loyalty where email = $1`, email).Scan(&pts, &n) == nil {
			out["points"], out["orders"] = pts, n
		}
	}
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// events: GET /events, what the queue holds and how far loyalty is behind.
func events(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := map[string]any{"queue": "not configured"}
	if js := queue(ctx); js != nil {
		out["queue"] = "connected"
		if s, err := js.Stream(ctx, streamName); err == nil {
			if info, err := s.Info(ctx); err == nil {
				out["stream"] = map[string]any{"messages": info.State.Msgs, "bytes": info.State.Bytes,
					"subjects": info.State.NumSubjects, "first": info.State.FirstTime, "last": info.State.LastTime}
			}
			if c, err := s.Consumer(ctx, loyaltyGroup); err == nil {
				if ci, err := c.Info(ctx); err == nil {
					out["loyalty"] = map[string]any{"pending": ci.NumPending, "unacked": ci.NumAckPending, "delivered": ci.Delivered.Consumer}
				}
			}
		}
	}
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
