package main

// The ACME coffee shop: a catalog, checkout, fulfilment and stats, on the
// services HVO gives the app (PostgreSQL, Redis, a bucket). Each request is
// several traced steps, so traces, insights and replays have real journeys
// to show: checkout reserves stock in a transaction, prices the cart,
// charges a (simulated) payment provider and compensates when it declines,
// writes a receipt to the bucket, and a worker moves orders along.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/mail"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// --- schema and seed --------------------------------------------------------

// migrate brings the schema up to date. Additive only: older rows (the
// first demo's orders: item, qty, at) stay valid.
const schema = `
create table if not exists products (
  id serial primary key, sku text unique not null, name text not null,
  description text not null default '', category text not null default 'coffee',
  price_cents int not null, stock int not null default 0, emoji text not null default '☕');
create table if not exists orders (
  id bigserial primary key, item text not null, qty int not null, at timestamptz not null default now());
alter table orders add column if not exists email text;
alter table orders add column if not exists status text not null default 'delivered';
alter table orders add column if not exists subtotal_cents int not null default 0;
alter table orders add column if not exists discount_cents int not null default 0;
alter table orders add column if not exists tax_cents int not null default 0;
alter table orders add column if not exists total_cents int not null default 0;
alter table orders add column if not exists discount_code text;
alter table orders add column if not exists payment_ref text;
alter table orders add column if not exists updated_at timestamptz not null default now();
create table if not exists order_items (
  order_id bigint references orders(id) on delete cascade, product_id int references products(id),
  qty int not null, price_cents int not null, primary key (order_id, product_id));
create table if not exists order_events (
  id bigserial primary key, order_id bigint references orders(id) on delete cascade,
  status text not null, note text not null default '', at timestamptz not null default now());
create index if not exists orders_status on orders(status, updated_at);
create index if not exists orders_email on orders(email, id desc);
`

var seedProducts = []struct {
	SKU, Name, Description, Category, Emoji string
	Price, Stock                            int
}{
	{"BEAN-ETH", "Ethiopia Yirgacheffe", "Floral, citrus, light roast. 250 g whole beans.", "coffee", "🫘", 1450, 40},
	{"BEAN-COL", "Colombia Huila", "Caramel and red apple, medium roast. 250 g.", "coffee", "🫘", 1290, 55},
	{"BEAN-SUM", "Sumatra Mandheling", "Earthy, cocoa, dark roast. 250 g.", "coffee", "🫘", 1350, 30},
	{"BEAN-DEC", "Swiss Water Decaf", "Chocolate and nuts, no caffeine. 250 g.", "coffee", "🫘", 1390, 25},
	{"MUG-01", "Stoneware mug", "350 ml, handmade, dishwasher safe.", "gear", "☕", 1800, 20},
	{"GRD-01", "Hand grinder", "Conical burrs, 40 click settings.", "gear", "⚙️", 6900, 8},
	{"KTL-01", "Gooseneck kettle", "1 l, precise pour, stovetop.", "gear", "🫖", 4500, 12},
	{"FLT-100", "Filter papers ×100", "For V60-style drippers.", "gear", "📄", 600, 80},
	{"DRP-01", "Ceramic dripper", "Size 02, white.", "gear", "🔻", 2400, 15},
	{"SUB-M", "Monthly subscription", "A new single origin every month, roasted to order.", "subscription", "📦", 1990, 999},
}

func migrate(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, schema); err != nil {
		return err
	}
	for _, p := range seedProducts {
		if _, err := tx.Exec(ctx, `insert into products(sku, name, description, category, emoji, price_cents, stock)
			values ($1,$2,$3,$4,$5,$6,$7) on conflict (sku) do nothing`,
			p.SKU, p.Name, p.Description, p.Category, p.Emoji, p.Price, p.Stock); err != nil {
			return err
		}
	}
	return nil
}

// --- pricing (pure, unit tested) -------------------------------------------

const taxRate = 0.09 // 9 % sales tax

// discounts are the codes the shop accepts: percent off the subtotal.
var discounts = map[string]int{"WELCOME10": 10, "COFFEE20": 20}

type line struct {
	ProductID int    `json:"productId"`
	Qty       int    `json:"qty"`
	Name      string `json:"name,omitempty"`
	Price     int    `json:"priceCents,omitempty"`
}

type quote struct {
	Subtotal, Discount, Tax, Total int
	Code                           string
}

var errBadCode = errors.New("unknown discount code")

// price: subtotal, discount (rounded down), 9 % tax on the discounted
// amount (rounded half up), total. Cents throughout.
func price(lines []line, code string) (quote, error) {
	q := quote{}
	for _, l := range lines {
		q.Subtotal += l.Price * l.Qty
	}
	if code = strings.ToUpper(strings.TrimSpace(code)); code != "" {
		pct, ok := discounts[code]
		if !ok {
			return q, errBadCode
		}
		q.Code, q.Discount = code, q.Subtotal*pct/100
	}
	q.Tax = int(float64(q.Subtotal-q.Discount)*taxRate + 0.5)
	q.Total = q.Subtotal - q.Discount + q.Tax
	return q, nil
}

// --- Redis cache ------------------------------------------------------------

var (
	rdbOnce sync.Once
	rdb     *redis.Client
)

func cacheClient() *redis.Client {
	rdbOnce.Do(func() {
		if raw := os.Getenv("REDIS_URL"); raw != "" {
			if opt, err := redis.ParseURL(raw); err == nil {
				rdb = redis.NewClient(opt)
			}
		}
	})
	return rdb
}

const catalogKey = "shop:catalog:v1"

func forgetCatalog(ctx context.Context) {
	if c := cacheClient(); c != nil {
		c.Del(ctx, catalogKey)
	}
}

// --- catalog ----------------------------------------------------------------

type product struct {
	ID          int    `json:"id"`
	SKU         string `json:"sku"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Category    string `json:"category"`
	Emoji       string `json:"emoji"`
	Price       int    `json:"priceCents"`
	Stock       int    `json:"stock"`
}

// products: the catalog, from Redis when it's there (30 s), else Postgres.
func products(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "list products")
	defer span.End()
	if c := cacheClient(); c != nil {
		_, cs := tracer.Start(ctx, "cache get catalog")
		raw, err := c.Get(ctx, catalogKey).Bytes()
		cs.SetAttributes(attribute.Bool("cache.hit", err == nil))
		cs.End()
		if err == nil {
			w.Header().Set("content-type", "application/json")
			w.Header().Set("x-cache", "hit")
			_, _ = w.Write(raw)
			return
		}
	}
	p, err := db(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	rows, err := p.Query(ctx, `select id, sku, name, description, category, emoji, price_cents, stock from products order by category, id`)
	if err != nil {
		fail(w, span, http.StatusInternalServerError, "couldn't read products", err)
		return
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (product, error) {
		var x product
		err := row.Scan(&x.ID, &x.SKU, &x.Name, &x.Description, &x.Category, &x.Emoji, &x.Price, &x.Stock)
		return x, err
	})
	if err != nil {
		fail(w, span, http.StatusInternalServerError, "couldn't read products", err)
		return
	}
	body, _ := json.Marshal(map[string]any{"products": list})
	if c := cacheClient(); c != nil {
		_, cs := tracer.Start(ctx, "cache set catalog")
		c.Set(ctx, catalogKey, body, 30*time.Second)
		cs.End()
	}
	w.Header().Set("content-type", "application/json")
	w.Header().Set("x-cache", "miss")
	_, _ = w.Write(body)
}

// --- checkout ---------------------------------------------------------------

type checkoutRequest struct {
	Email    string `json:"email"`
	Items    []line `json:"items"`
	Code     string `json:"discountCode"`
	Customer string `json:"customer,omitempty"` // "shopper" for simulated traffic
}

type orderView struct {
	ID       int64       `json:"id"`
	Email    string      `json:"email,omitempty"`
	Status   string      `json:"status"`
	Items    []line      `json:"items"`
	Subtotal int         `json:"subtotalCents"`
	Discount int         `json:"discountCents"`
	Tax      int         `json:"taxCents"`
	Total    int         `json:"totalCents"`
	Code     string      `json:"discountCode,omitempty"`
	Payment  string      `json:"paymentRef,omitempty"`
	At       time.Time   `json:"at"`
	Events   []eventView `json:"events,omitempty"`
	Receipt  string      `json:"receipt,omitempty"`
}

type eventView struct {
	Status string    `json:"status"`
	Note   string    `json:"note,omitempty"`
	At     time.Time `json:"at"`
}

// errDeclined: the payment provider said no (about 1 in 25 charges).
var errDeclined = errors.New("card declined by the payment provider")

// chargeCard is the payment provider: 80-400 ms, declines about 4 %, and
// is slow (1.5-2.5 s) about 3 % of the time.
var chargeCard = func(ctx context.Context, email string, cents int) (string, error) {
	_, span := tracer.Start(ctx, "payment provider charge", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	span.SetAttributes(attribute.Int("payment.amount_cents", cents))
	d := 80 + rand.IntN(320)
	if rand.IntN(100) < 3 {
		d = 1500 + rand.IntN(1000)
	}
	select {
	case <-time.After(time.Duration(d) * time.Millisecond):
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if rand.IntN(100) < 4 {
		span.SetStatus(codes.Error, errDeclined.Error())
		return "", errDeclined
	}
	return fmt.Sprintf("pay_%x", rand.Int64()), nil
}

func checkout(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "checkout")
	defer span.End()
	var req checkoutRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&req); err != nil {
		fail(w, span, http.StatusBadRequest, "body: {email, items: [{productId, qty}], discountCode}", nil)
		return
	}
	if _, err := mail.ParseAddress(req.Email); err != nil || len(req.Items) == 0 || len(req.Items) > 20 {
		fail(w, span, http.StatusBadRequest, "an email address and 1-20 items, please", nil)
		return
	}
	span.SetAttributes(attribute.Int("cart.lines", len(req.Items)), attribute.String("customer.kind", req.Customer))
	p, err := db(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}

	// 1. Reserve stock: lock the products, check, decrement, in one
	// transaction with the order itself.
	tx, err := p.Begin(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	rctx, rs := tracer.Start(ctx, "reserve stock")
	lines := make([]line, 0, len(req.Items))
	for _, it := range req.Items {
		if it.Qty < 1 || it.Qty > 10 {
			rs.End()
			fail(w, span, http.StatusBadRequest, "quantities are 1-10", nil)
			return
		}
		l := line{ProductID: it.ProductID, Qty: it.Qty}
		var stock int
		err := tx.QueryRow(rctx, `select name, price_cents, stock from products where id = $1 for update`, it.ProductID).Scan(&l.Name, &l.Price, &stock)
		if errors.Is(err, pgx.ErrNoRows) {
			rs.End()
			fail(w, span, http.StatusBadRequest, fmt.Sprintf("no product %d", it.ProductID), nil)
			return
		}
		if err != nil {
			rs.End()
			fail(w, span, http.StatusInternalServerError, "couldn't reserve stock", err)
			return
		}
		if stock < it.Qty {
			rs.SetAttributes(attribute.String("out_of_stock", l.Name))
			rs.End()
			fail(w, span, http.StatusConflict, fmt.Sprintf("only %d × %s left", stock, l.Name), nil)
			return
		}
		if _, err := tx.Exec(rctx, `update products set stock = stock - $1 where id = $2`, it.Qty, it.ProductID); err != nil {
			rs.End()
			fail(w, span, http.StatusInternalServerError, "couldn't reserve stock", err)
			return
		}
		lines = append(lines, l)
	}
	rs.End()

	// 2. Price the cart.
	_, ps := tracer.Start(ctx, "price cart")
	q, err := price(lines, req.Code)
	ps.SetAttributes(attribute.Int("order.total_cents", q.Total), attribute.String("discount.code", q.Code))
	ps.End()
	if err != nil {
		fail(w, span, http.StatusBadRequest, err.Error(), nil)
		return
	}

	// 3. Charge. A decline rolls the reservation back (the deferred
	// Rollback): nothing was written.
	ref, err := chargeCard(ctx, req.Email, q.Total)
	if err != nil {
		log.Printf("error: checkout for %d cents: %v", q.Total, err)
		fail(w, span, http.StatusPaymentRequired, "the payment was declined; your cart is unchanged", err)
		return
	}

	// 4. Record the order, its lines and its first event.
	_, rec := tracer.Start(ctx, "record order")
	totalQty := 0
	for _, l := range lines {
		totalQty += l.Qty
	}
	summary := lines[0].Name
	if len(lines) > 1 {
		summary = fmt.Sprintf("%s +%d more", lines[0].Name, len(lines)-1)
	}
	var id int64
	var at time.Time
	err = tx.QueryRow(ctx, `insert into orders(item, qty, email, status, subtotal_cents, discount_cents, tax_cents, total_cents, discount_code, payment_ref)
		values ($1,$2,$3,'paid',$4,$5,$6,$7,nullif($8,''),$9) returning id, at`,
		summary, totalQty, strings.ToLower(req.Email), q.Subtotal, q.Discount, q.Tax, q.Total, q.Code, ref).Scan(&id, &at)
	if err == nil {
		for _, l := range lines {
			if _, err = tx.Exec(ctx, `insert into order_items(order_id, product_id, qty, price_cents) values ($1,$2,$3,$4)`, id, l.ProductID, l.Qty, l.Price); err != nil {
				break
			}
		}
	}
	if err == nil {
		_, err = tx.Exec(ctx, `insert into order_events(order_id, status, note) values ($1, 'paid', $2)`, id, "payment "+ref)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	rec.End()
	if err != nil {
		// Charged but not recorded: refund (simulated) and say so.
		log.Printf("error: order not recorded after charge %s, refunded: %v", ref, err)
		fail(w, span, http.StatusInternalServerError, "we couldn't record the order; the charge was refunded", err)
		return
	}
	forgetCatalog(ctx)
	span.SetAttributes(attribute.Int64("order.id", id))
	publish(ctx, orderEvent{ID: id, Status: "paid", Email: strings.ToLower(req.Email), Total: q.Total, At: at})

	// 5. Receipt in the bucket (best effort: the order stands without it).
	v := orderView{ID: id, Email: strings.ToLower(req.Email), Status: "paid", Items: lines, Subtotal: q.Subtotal,
		Discount: q.Discount, Tax: q.Tax, Total: q.Total, Code: q.Code, Payment: ref, At: at}
	if key, err := writeReceipt(ctx, v); err == nil {
		v.Receipt = key
	} else {
		log.Printf("receipt for order %d not stored: %v", id, err)
	}
	log.Printf("order %d placed: %d items, %d cents", id, totalQty, q.Total)
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(v)
}

// --- receipts (bucket) ------------------------------------------------------

var (
	s3Once   sync.Once
	s3Client *minio.Client
	s3Bucket string
)

func bucket() (*minio.Client, string) {
	s3Once.Do(func() {
		endpoint := os.Getenv("S3_ENDPOINT")
		if endpoint == "" {
			endpoint = os.Getenv("AWS_ENDPOINT_URL")
		}
		s3Bucket = os.Getenv("S3_BUCKET")
		u, err := url.Parse(endpoint)
		if endpoint == "" || s3Bucket == "" || err != nil {
			return
		}
		s3Client, _ = minio.New(u.Host, &minio.Options{
			Creds:  credentials.NewStaticV4(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), ""),
			Secure: u.Scheme == "https", Region: os.Getenv("AWS_REGION"), BucketLookup: minio.BucketLookupPath,
		})
	})
	return s3Client, s3Bucket
}

func receiptKey(id int64) string { return fmt.Sprintf("receipts/%d.json", id) }

func writeReceipt(ctx context.Context, v orderView) (string, error) {
	ctx, span := tracer.Start(ctx, "store receipt")
	defer span.End()
	c, b := bucket()
	if c == nil {
		return "", errors.New("no bucket")
	}
	body, _ := json.MarshalIndent(v, "", "  ")
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := c.PutObject(ctx, b, receiptKey(v.ID), bytes.NewReader(body), int64(len(body)), minio.PutObjectOptions{ContentType: "application/json"})
	if err != nil {
		span.RecordError(err)
		return "", err
	}
	return receiptKey(v.ID), nil
}

// --- orders: one, a customer's, receipt -------------------------------------

// orderRoutes serves /orders/{id} and /orders/{id}/receipt.
func orderRoutes(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/orders/"), "/")
	idPart, sub, _ := strings.Cut(rest, "/")
	id, err := strconv.ParseInt(idPart, 10, 64)
	if err != nil || id < 1 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if sub == "receipt" {
		receipt(w, r, id)
		return
	}
	ctx, span := tracer.Start(r.Context(), "get order")
	defer span.End()
	p, err := db(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	v, err := loadOrder(ctx, p, id)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "no such order", http.StatusNotFound)
		return
	}
	if err != nil {
		fail(w, span, http.StatusInternalServerError, "couldn't read the order", err)
		return
	}
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func loadOrder(ctx context.Context, p querier, id int64) (orderView, error) {
	v := orderView{ID: id}
	var email, code, ref *string
	err := p.QueryRow(ctx, `select email, status, subtotal_cents, discount_cents, tax_cents, total_cents, discount_code, payment_ref, at
		from orders where id = $1`, id).Scan(&email, &v.Status, &v.Subtotal, &v.Discount, &v.Tax, &v.Total, &code, &ref, &v.At)
	if err != nil {
		return v, err
	}
	v.Email, v.Code, v.Payment = deref(email), deref(code), deref(ref)
	rows, err := p.Query(ctx, `select i.product_id, p.name, i.qty, i.price_cents from order_items i join products p on p.id = i.product_id where order_id = $1`, id)
	if err == nil {
		for rows.Next() {
			var l line
			if rows.Scan(&l.ProductID, &l.Name, &l.Qty, &l.Price) == nil {
				v.Items = append(v.Items, l)
			}
		}
		rows.Close()
	}
	rows, err = p.Query(ctx, `select status, note, at from order_events where order_id = $1 order by id`, id)
	if err == nil {
		for rows.Next() {
			var e eventView
			if rows.Scan(&e.Status, &e.Note, &e.At) == nil {
				v.Events = append(v.Events, e)
			}
		}
		rows.Close()
	}
	return v, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func receipt(w http.ResponseWriter, r *http.Request, id int64) {
	ctx, span := tracer.Start(r.Context(), "get receipt")
	defer span.End()
	c, b := bucket()
	if c == nil {
		http.Error(w, "no bucket", http.StatusServiceUnavailable)
		return
	}
	obj, err := c.GetObject(ctx, b, receiptKey(id), minio.GetObjectOptions{})
	if err == nil {
		_, err = obj.Stat()
	}
	if err != nil {
		http.Error(w, "no receipt for that order", http.StatusNotFound)
		return
	}
	defer obj.Close()
	w.Header().Set("content-type", "application/json")
	_, _ = io.Copy(w, obj)
}

// customerOrders: GET /customers/orders?email= — a customer's last 20.
func customerOrders(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "customer orders")
	defer span.End()
	email := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("email")))
	if _, err := mail.ParseAddress(email); err != nil {
		http.Error(w, "email=, please", http.StatusBadRequest)
		return
	}
	p, err := db(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	rows, err := p.Query(ctx, `select id from orders where email = $1 order by id desc limit 20`, email)
	if err != nil {
		fail(w, span, http.StatusInternalServerError, "couldn't read orders", err)
		return
	}
	ids, _ := pgx.CollectRows(rows, pgx.RowTo[int64])
	out := []orderView{}
	for _, id := range ids {
		if v, err := loadOrder(ctx, p, id); err == nil {
			out = append(out, v)
		}
	}
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"orders": out})
}

// --- stats ------------------------------------------------------------------

func stats(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "shop stats")
	defer span.End()
	p, err := db(ctx)
	if err != nil {
		fail(w, span, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	out := map[string]any{}
	var revenue, ordersToday int
	_ = p.QueryRow(ctx, `select coalesce(sum(total_cents),0), count(*) from orders where at > now() - interval '24 hours' and email is not null`).Scan(&revenue, &ordersToday)
	out["revenue24hCents"], out["orders24h"] = revenue, ordersToday
	byStatus := map[string]int{}
	if rows, err := p.Query(ctx, `select status, count(*) from orders where email is not null group by status`); err == nil {
		for rows.Next() {
			var s string
			var n int
			if rows.Scan(&s, &n) == nil {
				byStatus[s] = n
			}
		}
		rows.Close()
	}
	out["byStatus"] = byStatus
	type top struct {
		Name string `json:"name"`
		Qty  int    `json:"qty"`
	}
	tops := []top{}
	if rows, err := p.Query(ctx, `select p.name, sum(i.qty) q from order_items i join products p on p.id = i.product_id
		join orders o on o.id = i.order_id where o.at > now() - interval '7 days' group by p.name order by q desc limit 5`); err == nil {
		for rows.Next() {
			var t top
			if rows.Scan(&t.Name, &t.Qty) == nil {
				tops = append(tops, t)
			}
		}
		rows.Close()
	}
	out["topProducts7d"] = tops
	low := []map[string]any{}
	if rows, err := p.Query(ctx, `select name, stock from products where stock < 10 order by stock`); err == nil {
		for rows.Next() {
			var n string
			var s int
			if rows.Scan(&n, &s) == nil {
				low = append(low, map[string]any{"name": n, "stock": s})
			}
		}
		rows.Close()
	}
	out["lowStock"] = low
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// --- worker: fulfilment and restock -----------------------------------------

// The worker runs in every replica; FOR UPDATE SKIP LOCKED makes each order
// move once. paid → packed (20 s) → shipped (60 s) → delivered (3 min).
var steps = []struct {
	from, to, note string
	after          time.Duration
}{
	{"paid", "packed", "packed at the roastery", 20 * time.Second},
	{"packed", "shipped", "handed to the courier", 60 * time.Second},
	{"shipped", "delivered", "delivered", 3 * time.Minute},
}

func worker(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p, err := db(ctx)
		if err != nil {
			continue
		}
		for _, s := range steps {
			advance(ctx, p, s.from, s.to, s.note, s.after)
		}
		restock(ctx, p)
	}
}

type txStarter interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

func advance(ctx context.Context, p txStarter, from, to, note string, after time.Duration) {
	ctx, span := tracer.Start(ctx, "fulfil "+from+" → "+to, trace.WithNewRoot())
	defer span.End()
	tx, err := p.Begin(ctx)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `select id from orders where status = $1 and updated_at < now() - $2::interval
		order by id limit 20 for update skip locked`, from, fmt.Sprintf("%d seconds", int(after.Seconds())))
	if err != nil {
		span.RecordError(err)
		return
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil || len(ids) == 0 {
		return
	}
	for _, id := range ids {
		if _, err := tx.Exec(ctx, `update orders set status = $1, updated_at = now() where id = $2`, to, id); err != nil {
			span.RecordError(err)
			return
		}
		if _, err := tx.Exec(ctx, `insert into order_events(order_id, status, note) values ($1,$2,$3)`, id, to, note); err != nil {
			span.RecordError(err)
			return
		}
	}
	if err := tx.Commit(ctx); err == nil {
		span.SetAttributes(attribute.Int("orders", len(ids)))
		log.Printf("%d orders %s", len(ids), to)
		for _, id := range ids {
			publish(ctx, orderEvent{ID: id, Status: to, At: time.Now().UTC()})
		}
	}
}

// restock tops up anything under 5 by 20, as the roastery would.
func restock(ctx context.Context, p querier) {
	var n int
	if err := p.QueryRow(ctx, `with r as (update products set stock = stock + 20 where stock < 5 returning 1) select count(*) from r`).Scan(&n); err == nil && n > 0 {
		log.Printf("restocked %d products", n)
		forgetCatalog(ctx)
	}
}

// --- helpers ----------------------------------------------------------------

// fail answers with a JSON error and marks the span; err (if any) is the
// cause for the trace and logs, msg is what the customer sees.
func fail(w http.ResponseWriter, span trace.Span, status int, msg string, err error) {
	if err != nil {
		span.RecordError(err)
	}
	if status >= 500 || status == http.StatusPaymentRequired {
		span.SetStatus(codes.Error, msg)
	}
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
