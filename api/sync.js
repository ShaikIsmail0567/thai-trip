// Group sync for Thailand Trip Ledger.
// POST { group, entries: [...], rates? }  ->  { entries: [...all for this group], rates, serverTime }
// Storage: Upstash Redis (add it in Vercel → Storage; it sets the env vars below automatically).
const crypto = require("crypto");

const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const MAX_ENTRIES = 3000;
const CURS = ["THB", "INR", "USD", "PEARL"];

async function redis(commands) {
  const r = await fetch(URL_ + "/pipeline", {
    method: "POST",
    headers: { Authorization: "Bearer " + TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(commands),
  });
  if (!r.ok) throw new Error("storage " + r.status);
  const out = await r.json();
  for (const x of out) if (x && x.error) throw new Error("storage: " + x.error);
  return out.map(x => x.result);
}

const num = v => (Number.isFinite(+v) ? +v : 0);
const str = (v, n) => String(v == null ? "" : v).slice(0, n);
function clean(e) {
  if (!e || typeof e.id !== "string" || !/^[A-Za-z0-9_-]{1,40}$/.test(e.id) || !Array.isArray(e.split)) return null;
  return {
    id: e.id, kind: e.kind === "topup" ? "topup" : "spend", amount: Math.max(0, num(e.amount)),
    cur: CURS.includes(e.cur) ? e.cur : "THB", pearls: Math.max(0, num(e.pearls)),
    desc: str(e.desc, 80), cat: str(e.cat, 30), payer: str(e.payer, 30), method: str(e.method, 30),
    split: e.split.slice(0, 20).map(s => str(s, 30)),
    parts: Array.isArray(e.parts) ? e.parts.slice(0, 10).filter(p => p && Array.isArray(p.split)).map(p => ({
      label: str(p.label, 30), amount: Math.max(0, num(p.amount)), split: p.split.slice(0, 20).map(s => str(s, 30)) })) : [], date: str(e.date, 10),
    createdAt: num(e.createdAt), updatedAt: num(e.updatedAt), deleted: !!e.deleted, by: str(e.by, 30),
    history: cleanHistory(e.history),
  };
}
function cleanHistory(h) {
  if (!Array.isArray(h)) return [];
  const out = h.slice(-40).filter(ev => ev && ["created", "edited", "deleted", "restored"].includes(ev.act)).map(ev => {
    const o = { at: num(ev.at), by: str(ev.by, 30), act: ev.act };
    if (ev.undo) o.undo = true;
    if (Array.isArray(ev.ch)) o.ch = ev.ch.slice(0, 12).filter(c => c && typeof c.f === "string").map(c => ({ f: str(c.f, 12), from: c.from, to: c.to }));
    return o;
  });
  return JSON.stringify(out).length <= 20000 ? out : out.slice(-10);
}
function cleanRates(r) {
  if (!r || !(num(r.inrPerThb) > 0) || !(num(r.inrPerUsd) > 0)) return null;
  return { inrPerThb: num(r.inrPerThb), inrPerUsd: num(r.inrPerUsd), thbPerPearl: Math.max(0, num(r.thbPerPearl)), updatedAt: num(r.updatedAt) };
}

module.exports = async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Cache-Control", "no-store");
  if (req.method === "OPTIONS") return res.status(204).end();
  if (req.method !== "POST") return res.status(405).json({ error: "POST only" });
  if (!URL_ || !TOKEN) return res.status(500).json({ error: "Storage not connected. In Vercel, add Upstash Redis under Storage and redeploy." });

  let body = req.body;
  if (typeof body === "string") { try { body = JSON.parse(body); } catch { body = null; } }
  const group = body && typeof body.group === "string" ? body.group.trim() : "";
  if (!/^[A-Za-z0-9-]{6,64}$/.test(group)) return res.status(400).json({ error: "Group code must be 6-64 letters, numbers or dashes." });
  const key = "ttl:" + crypto.createHash("sha256").update(group.toLowerCase()).digest("hex").slice(0, 32);

  try {
    const [flat, ratesRaw] = await redis([["HGETALL", key + ":exp"], ["GET", key + ":rates"]]);
    const stored = {};
    for (let i = 0; i + 1 < (flat || []).length; i += 2) { try { stored[flat[i]] = JSON.parse(flat[i + 1]); } catch {} }

    const writes = [];
    const incoming = Array.isArray(body.entries) ? body.entries.slice(0, 1000) : [];
    let count = Object.keys(stored).length;
    for (const raw of incoming) {
      const e = clean(raw); if (!e) continue;
      const cur = stored[e.id];
      if (cur && num(cur.updatedAt) >= e.updatedAt) continue;
      if (!cur) { if (count >= MAX_ENTRIES) continue; count++; }
      stored[e.id] = e;
      writes.push(["HSET", key + ":exp", e.id, JSON.stringify(e)]);
    }
    let rates = null; try { rates = ratesRaw ? JSON.parse(ratesRaw) : null; } catch {}
    const inRates = cleanRates(body.rates);
    if (inRates && (!rates || inRates.updatedAt > num(rates.updatedAt))) { rates = inRates; writes.push(["SET", key + ":rates", JSON.stringify(rates)]); }
    if (writes.length) await redis(writes);

    return res.status(200).json({ entries: Object.values(stored), rates, serverTime: Date.now() });
  } catch (err) {
    return res.status(502).json({ error: "Could not reach storage. Try again in a minute." });
  }
};
