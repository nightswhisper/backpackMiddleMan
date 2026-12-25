# backpack.tf snapshot proxy

A tiny service that:

1. Holds one websocket open to `wss://ws.backpack.tf/events`.
2. Caches active listings in **Postgres**, so they survive restarts.
3. Answers `GET /api/classifieds/listings/snapshot?sku=...&appid=440` with the same JSON shape backpack.tf returns.
4. Rate-limits its own seeds to 6 per minute. Cache hits are unlimited.

Your pricer only needs its base URL pointed at this service. No other code changes.

## Rate limiting

- Cache hit (SKU already stored) → instant, no limit. Response has `X-Cache: HIT`.
- Cache miss (needs real backpack.tf seed) → limited to 6 per minute.
  If the limit is hit, the request **waits** until a seed slot is free, then seeds and returns.
  Your pricer just sees a slower response; it does not get an error.
  Response has `X-Cache: MISS`.

## Storage

- Tables `proxy_skus` and `proxy_listings` are created on first start.
- Only SKUs that have been requested are stored. No SKU cap and no expiry.
- After an hour with no new item, stored items are re-fetched one by one (2 per minute).
- Only changes are written to the database, batched every `FLUSH_SECONDS` (default 300).
- `/health` returns `{ ok, skus, seedsInLastMinute, rssMB, heapMB, ws }`.

## Deploy on Render (free, no card)

1. Go to [render.com](https://render.com) and sign up (GitHub or email, no card).
2. Push this folder to a public GitHub repo.
3. In the Render dashboard: **New → Web Service**.
4. Connect the repo. Settings:
   - **Runtime**: Node
   - **Build command**: `npm install`
   - **Start command**: `npm start`
   - **Instance type**: Free
5. Add two environment variables:
   - `BPTF_TOKEN`: your backpack.tf user token
   - `DATABASE_URL`: your Aiven service URI, ending in `?sslmode=require` (never commit it)
6. Deploy. When the logs say `websocket open` and `snapshot proxy listening`, it is ready.

## Point the pricer at it

Change the base URL your pricer uses for snapshots from:

```
https://backpack.tf/api/classifieds/listings/snapshot
```

to:

```
https://YOUR-SERVICE.onrender.com/api/classifieds/listings/snapshot
```

Everything else stays the same. You can run the pricer at a high speed (e.g. 30/min); the proxy will protect the real 6/min limit.

## Notes

- Stored listings are kept across restarts. Socket events missed while the service was down are not recovered.
- `/health` shows current SKU count, seeds used in the last minute, and memory.
