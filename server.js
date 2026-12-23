// backpack.tf snapshot proxy
//
// Keeps one websocket open to wss://ws.backpack.tf/events.
// Caches active listings by the same SKU string the snapshot API uses.
// GET /api/classifieds/listings/snapshot?sku=...&appid=440 returns the
// same JSON shape as backpack.tf, so your pricer only needs a URL change.
//
// On the first request for a SKU the cache is empty, so the service
// fetches once from the real snapshot API (using BPTF_TOKEN), stores it,
// and the websocket keeps it fresh after that.

const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;
const BPTF_TOKEN = process.env.BPTF_TOKEN || "";
const WS_URL = "wss://ws.backpack.tf/events";
const SNAPSHOT_URL = "https://backpack.tf/api/classifieds/listings/snapshot";

// sku -> { listings: Map<id, listing>, appid, sku, createdAt }
const cache = new Map();

function skuOf(item) {
  if (!item) return null;
  // snapshot SKU is the name as it appears on the stats page.
  // websocket item usually carries marketName or name.
  return item.marketName || item.name || item.baseName || null;
}

function upsert(listing) {
  const sku = skuOf(listing && listing.item);
  if (!sku) return;
  let entry = cache.get(sku);
  if (!entry) {
    entry = { listings: new Map(), appid: listing.appid || 440, sku, createdAt: Math.floor(Date.now() / 1000) };
    cache.set(sku, entry);
  }
  // keep only active listings
  if (listing.status && listing.status !== "active") {
    entry.listings.delete(listing.id);
    return;
  }
  entry.listings.set(listing.id, listing);
}

function remove(listing) {
  const sku = skuOf(listing && listing.item);
  if (!sku) return;
  const entry = cache.get(sku);
  if (entry) entry.listings.delete(listing.id);
}

function snapshotResponse(sku) {
  const entry = cache.get(sku);
  if (!entry) return null;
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
  res.json({ ok: true, skus: cache.size, ws: ws && ws.readyState === WebSocket.OPEN ? "open" : "closed" });
});

app.get("/api/classifieds/listings/snapshot", async (req, res) => {
  const sku = req.query.sku;
  const appid = Number(req.query.appid) || 440;
  if (!sku) return res.status(400).json({ error: "missing sku" });

  const cached = snapshotResponse(sku);
  if (cached) return res.json(cached);

  // cache miss: seed from the real API once, then the websocket keeps it fresh
  if (!BPTF_TOKEN) {
    return res.status(503).json({ error: "no cache and no BPTF_TOKEN to seed" });
  }

  try {
    const url = new URL(SNAPSHOT_URL);
    url.searchParams.set("token", BPTF_TOKEN);
    url.searchParams.set("sku", sku);
    url.searchParams.set("appid", String(appid));
    const r = await fetch(url);
    if (!r.ok) return res.status(r.status).json({ error: "upstream snapshot failed", status: r.status });
    const body = await r.json();
    // store every listing from the seed so later websocket updates have a base
    const listings = body.listings || [];
    for (const listing of listings) upsert(listing);
    // mark the entry so we don't re-seed
    if (!cache.has(sku)) {
      cache.set(sku, { listings: new Map(), appid, sku, createdAt: body.createdAt || Math.floor(Date.now() / 1000) });
    }
    return res.json(snapshotResponse(sku) || body);
  } catch (err) {
    console.error("seed failed", err.message);
    return res.status(502).json({ error: "seed failed" });
  }
});

app.listen(PORT, () => {
  console.log("snapshot proxy listening on", PORT);
});
