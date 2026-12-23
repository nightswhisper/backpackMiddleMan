# backpack.tf snapshot proxy

A tiny service that:

1. Holds one websocket open to `wss://ws.backpack.tf/events`.
2. Caches active listings by the same SKU string the snapshot API uses.
3. Answers `GET /api/classifieds/listings/snapshot?sku=...&appid=440` with the same JSON shape backpack.tf returns.

Your pricer only needs its base URL pointed at this service. No other code changes.

## Deploy on Render (free, no card)

1. Go to [render.com](https://render.com) and sign up (GitHub or email, no card).
2. Push this folder to a public GitHub repo (or use Render's "public Git repo" option).
3. In the Render dashboard: **New → Web Service**.
4. Connect the repo. Settings:
   - **Runtime**: Node
   - **Build command**: `npm install`
   - **Start command**: `npm start`
   - **Instance type**: Free
5. Add one environment variable:
   - Key: `BPTF_TOKEN`
   - Value: your backpack.tf user token (the same one your pricer uses today)
6. Deploy. When the logs say `websocket open` and `snapshot proxy listening`, it is ready.

Render free stays awake because the backpack.tf socket is constantly sending messages. You get 750 free hours a month, which is enough for one always-on service.

## Point the pricer at it

Change the base URL your pricer uses for snapshots from:

```
https://backpack.tf/api/classifieds/listings/snapshot
```

to:

```
https://YOUR-SERVICE.onrender.com/api/classifieds/listings/snapshot
```

Everything else (query params, response parsing) stays the same.

## Notes

- The first request for a SKU is a cache miss. The service calls the real snapshot API once (using your token), stores the result, and the websocket keeps it updated after that.
- If the service restarts, the in-memory cache is empty and the next request for each SKU seeds again. That is fine; it just uses a few of your 6/min snapshot calls.
- `/health` returns `{ ok, skus, ws }` so you can check it is alive.
