// backpack.tf snapshot proxy
//
// Keeps one websocket open to wss://ws.backpack.tf/events.
// Caches active listings on DISK (one JSON file per SKU) so memory stays flat
// on Render free (512 MB). Only SKUs that have been requested are stored.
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
// On the first request for a SKU the file does not exist, so the service
// fetches once from the real snapshot API (using BPTF_TOKEN), writes the file,
// and the websocket keeps that file fresh after that.
//
// Memory control:
// - Almost nothing is kept in RAM. Data lives in ./data/<sku>.json
// - No SKU cap and no expiry. A requested SKU stays on disk and the
//   websocket keeps its listings current.

const fs = require("fs");
const path = require("path");
const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;
const BPTF_TOKEN = process.env.BPTF_TOKEN || "";
const WS_URL = "wss://ws.backpack.tf/events";
const SNAPSHOT_URL = "https://backpack.tf/api/classifieds/listings/snapshot";

const DATA_DIR = path.join(__dirname, "data");

const SEEDS_PER_MINUTE = 6;
const SEED_WINDOW_MS = 60 * 1000;

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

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

// --- disk helpers ---

function safeName(sku) {
  return encodeURIComponent(sku).replace(/%/g, "_");
}

function filePath(sku) {
  return path.join(DATA_DIR, safeName(sku) + ".json");
}

function listingKey(l) {
  if (!l) return "empty";
  if (l.id != null && l.id !== "") return "id:" + String(l.id);
  // Snapshot listings often have no id. Key them by content so they do not collapse.
  const c = l.currencies ? JSON.stringify(l.currencies) : "";
  return ["fp", l.steamid || "", l.intent || "", l.timestamp || "", l.price || "", l.bump || "", c].join("|");
}

function listingsToMap(list) {
  const map = new Map();
  (list || []).forEach((l, i) => {
    let key = listingKey(l);
    if (map.has(key)) key = key + "#" + i;
    map.set(key, l);
  });
  return map;
}

function load(sku) {
  const p = filePath(sku);
  if (!fs.existsSync(p)) return null;
  try {
    const raw = fs.readFileSync(p, "utf8");
    const entry = JSON.parse(raw);
    // v1 files were rewritten with every listing collapsed onto id=undefined.
    if (entry.v !== 2) return null;
    entry.listings = listingsToMap(entry.listings);
    return entry;
  } catch (err) {
    console.error("load failed", sku, err.message);
    return null;
  }
}

function save(sku, entry) {
  const toWrite = {
    v: 2,
    sku: entry.sku,
    appid: entry.appid,
    createdAt: entry.createdAt,
    lastAccess: entry.lastAccess || Date.now(),
    listings: Array.from(entry.listings.values()),
  };
  fs.writeFileSync(filePath(sku), JSON.stringify(toWrite));
}

function skuOf(item) {
  if (!item) return null;
  return item.marketName || item.name || item.baseName || null;
}

function upsert(listing) {
  const sku = skuOf(listing && listing.item);
  if (!sku) return;
  const entry = load(sku);
  if (!entry) return;
  const key = listingKey(listing);
  if (listing.status && listing.status !== "active") {
    entry.listings.delete(key);
  } else {
    entry.listings.set(key, listing);
  }
  save(sku, entry);
}

function remove(listing) {
  const sku = skuOf(listing && listing.item);
  if (!sku) return;
  const entry = load(sku);
  if (!entry) return;
  entry.listings.delete(listingKey(listing));
  save(sku, entry);
}

function snapshotResponse(sku) {
  const entry = load(sku);
  if (!entry) return null;
  entry.lastAccess = Date.now();
  save(sku, entry);
  return {
    listings: Array.from(entry.listings.values()),
    appid: entry.appid,
    sku: entry.sku,
    createdAt: entry.createdAt,
  };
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

connect();

// --- http ---

const app = express();

app.get("/health", (_req, res) => {
  const mem = process.memoryUsage();
  const skus = fs.readdirSync(DATA_DIR).filter(f => f.endsWith(".json")).length;
  pruneSeeds();
  res.json({
    ok: true,
    skus,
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

  const cached = snapshotResponse(sku);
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
    const url = new URL(SNAPSHOT_URL);
    url.searchParams.set("token", BPTF_TOKEN);
    url.searchParams.set("sku", sku);
    url.searchParams.set("appid", String(appid));
    const safeUrl = url.toString().replace(/token=[^&]+/, "token=REDACTED");
    console.log("[SEED REQ]", safeUrl);
    const r = await fetch(url);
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
      listings: new Map(),
      appid,
      sku,
      createdAt: body.createdAt || Math.floor(Date.now() / 1000),
      lastAccess: Date.now(),
    };
    listings.forEach((listing) => {
      const key = listingKey(listing);
      if (entry.listings.has(key)) {
        entry.listings.set(key + "#" + entry.listings.size, listing);
      } else {
        entry.listings.set(key, listing);
      }
    });
    console.log("[SEED OK]", sku, "listings from upstream:", listings.length, "stored:", entry.listings.size);
    save(sku, entry);

    res.set("X-Cache", "MISS");
    return res.json(snapshotResponse(sku) || body);
  } catch (err) {
    console.error("seed failed", err.message);
    return res.status(502).json({ error: "seed failed" });
  }
});

app.listen(PORT, () => {
  console.log("snapshot proxy listening on", PORT, "(disk cache + 6/min seed limit)");
});
