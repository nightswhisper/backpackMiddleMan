// backpack.tf snapshot proxy
//
// Keeps one websocket open to wss://ws.backpack.tf/events.
// Caches active listings in POSTGRES so they survive restarts. Only SKUs that
// have been requested are stored.
//
// GET /api/classifieds/listings/snapshot?sku=...&appid=440 returns the
// same JSON shape as backpack.tf, so your pricer only needs a URL change.
//
// Rate limiting:
// - Cache hits are unlimited and instant.
// - Cache misses (seeds from real backpack.tf) are limited to 6 per minute.
//   If the limit is hit, the request WAITS until a seed slot is free,
//   then seeds and returns. The pricer just sees a slower response.
//
// On the first request for a SKU nothing is stored yet, so the service
// fetches once from the real snapshot API (using BPTF_TOKEN), saves it,
// and the websocket keeps it fresh after that.
//
// - No SKU cap and no expiry.
// - If no new item has been requested for an hour, stored items are re-fetched
//   one at a time (2 per minute), oldest first.
// - To save bandwidth, only changed listings are written to the database, and
//   socket changes are sent in one batch every FLUSH_SECONDS (default 300).
//   Responses include changes still waiting, so they are not out of date.

const express = require("express");
const WebSocket = require("ws");
const { Pool } = require("pg");

const PORT = process.env.PORT || 10000;
const BPTF_TOKEN = process.env.BPTF_TOKEN || "";
const WS_URL = "wss://ws.backpack.tf/events";
const SNAPSHOT_URL = "https://backpack.tf/api/classifieds/listings/snapshot";

const SEEDS_PER_MINUTE = 6;
const REFRESHES_PER_MINUTE = 2;
const FLUSH_SECONDS = Number(process.env.FLUSH_SECONDS) || 300;
const SEED_WINDOW_MS = 60 * 1000;
const IDLE_BEFORE_REFRESH_MS = 60 * 60 * 1000;
let lastNewItemAt = Date.now();

if (!process.env.DATABASE_URL) {
  console.error("DATABASE_URL is not set");
  process.exit(1);
}
// Aiven signs with its own CA. This makes pg treat sslmode=require the way psql
// does (encrypted, certificate not verified) instead of rejecting it.
const dbUrl = new URL(process.env.DATABASE_URL);
if (dbUrl.searchParams.get("sslmode") === "require") dbUrl.searchParams.set("uselibpqcompat", "true");
const pool = new Pool({ connectionString: dbUrl.toString(), max: 3 });
pool.on("error", (err) => console.error("db pool error", err.message));

// --- seed rate limiter (simple sliding window) ---
const seedTimestamps = [];

function pruneSeeds() {
  const cutoff = Date.now() - SEED_WINDOW_MS;
  while (seedTimestamps.length && seedTimestamps[0] < cutoff) {
    seedTimestamps.shift();
  }
}

async function waitForSeedSlot() {
  while (true) {
    pruneSeeds();
    if (seedTimestamps.length < SEEDS_PER_MINUTE) {
      seedTimestamps.push(Date.now());
      return;
    }
    // wait until the oldest seed falls out of the window
    const waitMs = Math.max(100, seedTimestamps[0] + SEED_WINDOW_MS - Date.now() + 50);
    await new Promise(r => setTimeout(r, waitMs));
  }
}

// --- database helpers ---

function listingKey(l) {
  if (!l) return "empty";
  if (l.id != null && l.id !== "") return "id:" + String(l.id);
  // Snapshot listings often have no id. Key them by content so they do not collapse.
  const c = l.currencies ? JSON.stringify(l.currencies) : "";
  return ["fp", l.steamid || "", l.intent || "", l.timestamp || "", l.price || "", l.bump || "", c].join("|");
}

const tracked = new Set(); // SKUs in the database, so other events cost no query
let pending = new Map();   // socket changes not yet written
let writing = null;
let inflight = new Map();  // changes being written right now

// Postgres rejects NUL characters and broken surrogate pairs.
function clean(_k, v) {
  return typeof v === "string" ? v.replace(/\u0000/g, "").toWellFormed() : v;
}

// What the pricer reads from a listing. Bumps and timestamps are ignored, so a
// re-posted listing with the same content is not written again.
function sameAs(l) {
  const c = l.currencies || {};
  const currencies = Object.keys(c).sort().filter((k) => c[k]).map((k) => k + ":" + c[k]).join(",");
  return [l.steamid, l.intent, currencies, clean("", l.details || "")].join("|");
}

const written = new Map(); // sku -> (key -> sameAs) for rows the socket wrote

function toRow(sku, key, listing) {
  return { sku, key: clean("", key), data: listing };
}

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS proxy_skus (
      sku text PRIMARY KEY,
      appid integer NOT NULL,
      created_at bigint NOT NULL
    );
    CREATE TABLE IF NOT EXISTS proxy_listings (
      sku text NOT NULL,
      key text NOT NULL,
      data jsonb NOT NULL,
      position bigserial,
      PRIMARY KEY (sku, key)
    );
    ALTER TABLE proxy_skus ADD COLUMN IF NOT EXISTS synced_at bigint NOT NULL DEFAULT 0;`);
  const r = await pool.query("SELECT sku FROM proxy_skus");
  r.rows.forEach((row) => tracked.add(row.sku));
  console.log("loaded", tracked.size, "skus from database");
  // remember what is stored, so re-posts are not written again after a restart
  const s = await pool.query("SELECT sku, key, data FROM proxy_listings WHERE key LIKE 'id:%'");
  for (const { sku, key, data } of s.rows) {
    if (!written.has(sku)) written.set(sku, new Map());
    written.get(sku).set(key, sameAs(data));
  }
}

const INSERT_LISTINGS = `
  INSERT INTO proxy_listings (sku, key, data)
  SELECT sku, key, data FROM jsonb_to_recordset($1::jsonb) AS t(sku text, key text, data jsonb)
  ON CONFLICT (sku, key) DO UPDATE SET data = EXCLUDED.data`;

// Makes the stored rows match a snapshot, sending only the differences.
async function save(sku, entry) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `INSERT INTO proxy_skus (sku, appid, created_at, synced_at) VALUES ($1, $2, $3, $4)
       ON CONFLICT (sku) DO UPDATE SET appid = EXCLUDED.appid,
         created_at = EXCLUDED.created_at, synced_at = EXCLUDED.synced_at`,
      [sku, entry.appid, Math.floor(entry.createdAt), Date.now()]);
    const old = await client.query("SELECT key, data FROM proxy_listings WHERE sku = $1", [sku]);
    const unused = new Map(); // sameAs -> keys of stored rows
    for (const { key, data } of old.rows) {
      const same = sameAs(data);
      if (!unused.has(same)) unused.set(same, []);
      unused.get(same).push(key);
    }
    const add = [];
    const kept = new Map();
    for (const [key, l] of entry.listings) {
      const match = unused.get(sameAs(l));
      if (match && match.length) {
        const stored = match.shift(); // already stored
        if (stored.startsWith("id:")) kept.set(stored, sameAs(l));
      } else add.push(toRow(sku, key, l));
    }
    const drop = [].concat(...unused.values());
    if (drop.length) await client.query("DELETE FROM proxy_listings WHERE sku = $1 AND key = ANY($2)", [sku, drop]);
    if (add.length) await client.query(INSERT_LISTINGS, [JSON.stringify(add, clean)]);
    await client.query("COMMIT");
    written.set(sku, kept);
    tracked.add(sku);
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

// Writes the socket changes collected since the last flush in one transaction.
async function writePending() {
  if (!pending.size) return;
  const batch = pending;
  pending = new Map();
  inflight = batch;
  const ops = Array.from(batch.values());
  ops.forEach((o) => written.get(o.sku)?.delete(o.key));
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");
    // Snapshot listings have no id but socket ones do, so remove the seeded
    // copy first. Otherwise the same listing shows up twice.
    await client.query(
      `DELETE FROM proxy_listings l
       USING jsonb_to_recordset($1::jsonb) AS t(sku text, steamid text, intent text, item text)
       WHERE l.sku = t.sku AND l.key LIKE 'fp|%'
         AND l.data->>'steamid' = t.steamid AND l.data->>'intent' = t.intent
         AND (t.intent <> 'sell' OR t.item IS NULL OR l.data->'item'->>'id' IS NULL
              OR l.data->'item'->>'id' = t.item)`,
      [JSON.stringify(ops.map(({ sku, steamid, intent, item }) => ({ sku, steamid, intent, item })), clean)]);
    const gone = ops.filter((o) => !o.data).map(({ sku, key }) => ({ sku, key }));
    if (gone.length) {
      await client.query(
        `DELETE FROM proxy_listings l
         USING jsonb_to_recordset($1::jsonb) AS t(sku text, key text)
         WHERE l.sku = t.sku AND l.key = t.key`,
        [JSON.stringify(gone, clean)]);
    }
    const rows = ops.filter((o) => o.data).map(({ sku, key, data }) => ({ sku, key, data }));
    if (rows.length) await client.query(INSERT_LISTINGS, [JSON.stringify(rows, clean)]);
    await client.query("COMMIT");
    for (const { sku, key, data } of rows) {
      if (!written.has(sku)) written.set(sku, new Map());
      written.get(sku).set(key, sameAs(data));
    }
  } catch (err) {
    console.error("db write failed, will retry:", err.message);
    if (client) await client.query("ROLLBACK").catch(() => {});
    for (const [k, op] of pending) batch.set(k, op); // newer changes win
    pending = batch;
  } finally {
    inflight = new Map();
    if (client) client.release();
  }
}

function flush() {
  if (!writing) writing = writePending().finally(() => { writing = null; });
  return writing;
}

function listingsToMap(list) {
  const map = new Map();
  list.forEach((l, i) => {
    let key = listingKey(l);
    if (map.has(key)) key = key + "#" + i;
    map.set(key, l);
  });
  return map;
}

function skuOf(item) {
  if (!item) return null;
  return item.name || item.marketName || item.baseName || null;
}

// Socket listings carry a lot the pricer never reads (seller profile, images,
// price data). Keep a snapshot-style listing with only the useful fields.
function slim(l) {
  const item = l.item || {};
  const attributes = (Array.isArray(item.attributes) ? item.attributes : [])
    .filter((a) => a && a.defindex != null)
    .map(({ defindex, float_value, value }) => ({
      defindex, float_value, value: typeof value === "object" ? undefined : value,
    }));
  return {
    id: l.id,
    steamid: l.steamid,
    intent: l.intent,
    currencies: l.currencies,
    details: l.details,
    offers: l.tradeOffersPreferred ? 1 : 0,
    buyout: l.buyoutOnly ? 1 : 0,
    price: l.value && l.value.raw,
    timestamp: l.listedAt,
    bump: l.bumpedAt,
    item: {
      id: item.id,
      defindex: item.defindex,
      name: item.name,
      quality: item.quality && item.quality.id !== undefined ? item.quality.id : item.quality,
      attributes: attributes.length ? attributes : undefined,
    },
  };
}

function queue(listing, gone) {
  const sku = skuOf(listing && listing.item);
  if (!sku || !tracked.has(sku)) return;
  const key = clean("", listingKey(listing));
  const id = sku + "\n" + key;
  // nothing the pricer reads has changed since we last wrote it
  // This also cancels a waiting change, such as a delete followed by a re-post.
  if (!gone && written.get(sku)?.get(key) === sameAs(listing)) {
    pending.delete(id);
    return;
  }
  const item = listing.item.id;
  pending.set(id, {
    ...toRow(sku, key, gone ? null : slim(listing)),
    steamid: listing.steamid,
    intent: listing.intent,
    item: item == null ? null : String(item),
  });
}

// Socket items name the killstreak effect and sheen differently from snapshot
// items. Add the snapshot-style attributes the pricer reads.
function addKitAttributes(item) {
  if (!item) return;
  const attributes = Array.isArray(item.attributes) ? item.attributes : [];
  const add = (defindex, value) => {
    if (value != null && !attributes.some((a) => Number(a.defindex) === defindex)) {
      attributes.push({ defindex, float_value: value });
    }
  };
  add(2013, item.killstreaker && item.killstreaker.id);
  add(2014, item.sheen && item.sheen.id);
  add(2025, item.killstreakTier);
  if (attributes.length) item.attributes = attributes;
}

function upsert(listing) {
  addKitAttributes(listing.item);
  queue(listing, listing.status && listing.status !== "active");
}

function remove(listing) {
  queue(listing, true);
}

// Applies changes not yet in the database to the rows read from it.
function overlay(rows, ops) {
  for (const op of ops) {
    rows = rows.filter(({ key, data }) => !(key.startsWith("fp|")
      && String(data.steamid) === String(op.steamid) && data.intent === op.intent
      && (op.intent !== "sell" || op.item == null || data.item?.id == null || String(data.item.id) === op.item)));
    const i = rows.findIndex((r) => r.key === op.key);
    if (!op.data) {
      if (i >= 0) rows.splice(i, 1);
    } else if (i >= 0) rows[i] = { key: op.key, data: op.data };
    else rows.push({ key: op.key, data: op.data });
  }
  return rows;
}

async function snapshotResponse(sku) {
  // taken before reading, so a flush in between cannot hide a change
  const waiting = [...inflight.values(), ...pending.values()].filter((o) => o.sku === sku);
  const meta = await pool.query("SELECT appid, created_at FROM proxy_skus WHERE sku = $1", [sku]);
  if (!meta.rows.length) return null;
  const r = await pool.query("SELECT key, data FROM proxy_listings WHERE sku = $1 ORDER BY position", [sku]);
  return {
    // backpack.tf snapshots have no listing id, so leave it out
    listings: overlay(r.rows, waiting).map(({ data: { id, ...listing } }) => listing),
    appid: meta.rows[0].appid,
    sku,
    createdAt: Number(meta.rows[0].created_at),
  };
}

// --- hourly-idle refresh ---

async function fetchSnapshot(sku, appid) {
  const url = new URL(SNAPSHOT_URL);
  url.searchParams.set("token", BPTF_TOKEN);
  url.searchParams.set("sku", sku);
  url.searchParams.set("appid", String(appid));
  return fetch(url, { signal: AbortSignal.timeout(20000) });
}

let refreshing = false;

async function refreshOne() {
  if (refreshing || !BPTF_TOKEN || Date.now() - lastNewItemAt < IDLE_BEFORE_REFRESH_MS) return;
  pruneSeeds();
  if (seedTimestamps.length >= SEEDS_PER_MINUTE) return;
  refreshing = true;
  let sku;
  try {
    const next = await pool.query("SELECT sku, appid FROM proxy_skus ORDER BY synced_at LIMIT 1");
    if (!next.rows.length) return;
    sku = next.rows[0].sku;
    const appid = next.rows[0].appid;
    seedTimestamps.push(Date.now());
    const r = await fetchSnapshot(sku, appid);
    if (!r.ok) throw new Error("upstream status " + r.status);
    const body = await r.json();
    if (!Array.isArray(body.listings)) throw new Error("upstream sent no listings");
    await save(sku, {
      appid,
      createdAt: body.createdAt || Math.floor(Date.now() / 1000),
      listings: listingsToMap(body.listings),
    });
    console.log("[REFRESH OK]", sku, "listings:", body.listings.length);
  } catch (err) {
    console.log("[REFRESH FAIL]", sku, err.message);
    // send it to the back of the queue so one bad item cannot block the rest
    if (sku) await pool.query("UPDATE proxy_skus SET synced_at = $2 WHERE sku = $1", [sku, Date.now()]).catch(() => {});
  } finally {
    refreshing = false;
  }
}

// --- websocket ---

let ws;
let reconnectDelay = 1000;

function connect() {
  ws = new WebSocket(WS_URL);

  ws.on("open", () => {
    console.log("websocket open");
    reconnectDelay = 1000;
  });

  ws.on("message", (raw) => {
    let events;
    try {
      events = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!Array.isArray(events)) events = [events];
    for (const e of events) {
      if (!e || !e.payload) continue;
      if (e.event === "listing-update") upsert(e.payload);
      else if (e.event === "listing-delete") remove(e.payload);
    }
  });

  ws.on("close", () => {
    console.log("websocket closed, reconnecting in", reconnectDelay, "ms");
    setTimeout(connect, reconnectDelay);
    reconnectDelay = Math.min(reconnectDelay * 2, 30000);
  });

  ws.on("error", (err) => {
    console.error("websocket error", err.message);
  });
}

// --- http ---

const app = express();

app.get("/health", (_req, res) => {
  const mem = process.memoryUsage();
  pruneSeeds();
  res.json({
    ok: true,
    skus: tracked.size,
    seedsInLastMinute: seedTimestamps.length,
    rssMB: Math.round(mem.rss / 1024 / 1024),
    heapMB: Math.round(mem.heapUsed / 1024 / 1024),
    ws: ws && ws.readyState === WebSocket.OPEN ? "open" : "closed",
  });
});

app.get("/api/classifieds/listings/snapshot", async (req, res) => {
  const sku = req.query.sku;
  const appid = Number(req.query.appid) || 440;
  if (!sku) return res.status(400).json({ error: "missing sku" });

  console.log("[req]", sku);

  let cached;
  try {
    cached = await snapshotResponse(sku);
  } catch (err) {
    console.error("db read failed", err.message);
    return res.status(502).json({ error: "database read failed" });
  }
  if (cached) {
    const n = (cached.listings || []).length;
    console.log("[HIT]", sku, "listings:", n);
    res.set("X-Cache", "HIT");
    return res.json(cached);
  }
  console.log("[MISS]", sku, "will seed");

  // cache miss: only seed if we have a free slot. Otherwise return a clear rate-limit signal.
  if (!BPTF_TOKEN) {
    return res.status(503).json({ error: "no cache and no BPTF_TOKEN to seed" });
  }

  lastNewItemAt = Date.now(); // pauses the refresh so new items get the slots
  pruneSeeds();
  if (seedTimestamps.length >= SEEDS_PER_MINUTE) {
    res.set("Retry-After", "60");
    return res.status(429).json({
      error: "RATE_LIMIT",
      retryAfterSeconds: 60,
      message: "seed rate limit reached (6/min), wait 60 seconds and retry this same item"
    });
  }
  seedTimestamps.push(Date.now());

  try {
    console.log("[SEED REQ]", sku);
    const r = await fetchSnapshot(sku, appid);
    if (!r.ok) {
      console.log("[SEED FAIL]", sku, "upstream status", r.status);
      // upstream error (including 429) — still a failed seed, tell pricer to wait and retry
      res.set("Retry-After", "60");
      return res.status(429).json({
        error: "RATE_LIMIT",
        retryAfterSeconds: 60,
        message: "upstream seed failed, wait 60 seconds and retry this same item",
        upstreamStatus: r.status
      });
    }
    const body = await r.json();
    const listings = body.listings || [];
    const sample = listings.slice(0, 3).map(l => ({
      id: l.id,
      status: l.status,
      intent: l.intent,
      price: l.price,
      currencies: l.currencies,
      steamid: l.steamid,
      hasDetails: !!l.details
    }));
    console.log("[SEED RESP]", sku, "upstream listings:", listings.length, "sample:", JSON.stringify(sample));

    // Store every listing backpack.tf returned. No status or id filtering here.
    // The pricer does its own filtering (own bots, bait, etc.).
    const entry = {
      listings: listingsToMap(listings),
      appid,
      sku,
      createdAt: body.createdAt || Math.floor(Date.now() / 1000),
    };
    console.log("[SEED OK]", sku, "listings from upstream:", listings.length, "stored:", entry.listings.size);
    await save(sku, entry);

    res.set("X-Cache", "MISS");
    return res.json((await snapshotResponse(sku)) || body);
  } catch (err) {
    console.error("seed failed", err.message);
    return res.status(502).json({ error: "seed failed" });
  }
});

// Render sends SIGTERM before a restart or deploy: write what is pending.
process.once("SIGTERM", async () => {
  await writing;
  await flush();
  process.exit(0);
});

initDb()
  .then(() => {
    connect();
    setInterval(refreshOne, SEED_WINDOW_MS / REFRESHES_PER_MINUTE);
    setInterval(flush, FLUSH_SECONDS * 1000);
    app.listen(PORT, () => {
      console.log("snapshot proxy listening on", PORT, "(database cache + 6/min seed limit)");
    });
  })
  .catch((err) => {
    console.error("database startup failed:", err.message);
    process.exit(1);
  });
