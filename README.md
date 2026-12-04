# hvo-demo

A small Go web app that shows what [HVO](https://github.com/OpScaleLab/hvo)
gives every app: build from source (no Dockerfile), dev → prod with one
approval, PR previews, Postgres, Redis and a bucket, traces, logs, browser
vitals and session replay. Everything it needs from the platform is in
[`hvo.yaml`](hvo.yaml).

Live: <https://hvo-demo.nalyx.dev> (signed-in HVO users can browse it read
only in the portal).

## Use it as a starter

1. **Use this template → Create a new repository** (public, or private with
   the HVO GitHub App installed).
2. In the HVO portal: **Add app** → paste your repository URL → **Register**.
3. Watch the steps on the app page. The first build takes a few minutes;
   your copy goes live on `dev-hvo-demo-<company>.nalyx.dev`, then
   `hvo-demo-<company>.nalyx.dev` after you approve prod.

No edits are needed: the host `hvo-demo.nalyx.dev` belongs to OpScale's
copy, so HVO assigns yours, and the greeting secrets are `optionalSecrets`
(the sealed ones here are OpScale's and are skipped in your copy). To use
your own name, set `expose.host` to a free `<name>.nalyx.dev` or a host
under your verified domain.

## Secrets

`GREETING` comes from Secret `hvo-demo-config`, `SEALED_GREETING` from a
[Keyfold](https://github.com/OpScaleLab/hvo) sealed secret committed under
`.hvo/secrets/<env>/`. Both are optional; reseal for your own namespace
(`team-<company>-<team>-<env>`) to show them in your copy.

## The shop

ACME's coffee shop API, on the services in `hvo.yaml`:

| Endpoint | What it does |
|---|---|
| `GET /products` | the catalog (PostgreSQL, cached 30 s in Redis: `x-cache: hit/miss`) |
| `POST /checkout` | `{email, items: [{productId, qty}], discountCode}`: reserves stock in a transaction, prices (codes `WELCOME10`, `COFFEE20`; 9 % tax), charges a simulated payment provider (about 4 % declines, which undo the reservation), records the order, stores a receipt in the bucket |
| `GET /orders/{id}` | an order with its lines and timeline |
| `GET /orders/{id}/receipt` | the receipt from the bucket |
| `GET /customers/orders?email=` | a customer's last 20 orders |
| `GET /stats` | revenue and orders in 24 h, orders by status, top products, low stock |
| `GET /events` | the message queue: messages in the ORDERS stream and how far the loyalty consumer is behind |
| `GET /loyalty?email=` | loyalty points (one per dollar), added by the queue consumer for each paid order |
| `GET/POST /orders` | the first demo's endpoints, kept for older storefronts |

A worker in every replica moves orders paid → packed → shipped → delivered
(`FOR UPDATE SKIP LOCKED`, so each moves once) and restocks anything under
5. Each step is a span, so a checkout shows as one trace across the
storefront, this API, the database, the cache and the bucket.

## Message queue (`needs.queue`)

Every order status change is published to the `ORDERS` stream (`shop.orders.paid`, `.packed`, `.shipped`, `.delivered`). A durable consumer (`loyalty`) reads paid orders and adds loyalty points, once per order, acknowledging after the database write. The app connects with `NATS_URL` and its own account (`NATS_USER_JWT`, `NATS_USER_SEED`) on HVO's shared server; no other app can see these subjects.
