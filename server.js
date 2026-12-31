/**
 * StreamFlow Non-Cloudflare Node.js Stream Proxy (v1.0)
 * Zero external dependencies — runs on Node.js 18/20+ (Render, Koyeb, Railway, HuggingFace Spaces).
 * Bypasses Cloudflare-to-Cloudflare / Worker IP blocks for MX Player, VLC & Browser streams.
 */
const http = require("http");
const { Readable } = require("stream");

const PORT = Number(process.env.PORT || 7860);
const DEFAULT_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

function setCors(res, extra = {}) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, HEAD, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Range, If-Range, Accept, Origin");
  res.setHeader("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges");
  res.setHeader("Access-Control-Max-Age", "86400");
  for (const [k, v] of Object.entries(extra)) {
    if (v !== undefined && v !== null && v !== "") res.setHeader(k, String(v));
  }
}

function sendJson(res, status, data) {
  setCors(res, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.writeHead(status);
  res.end(JSON.stringify(data));
}

function decodeExtraHeaders(raw) {
  if (!raw) return {};
  try {
    let b64 = String(raw).replace(/-/g, "+").replace(/_/g, "/");
    while (b64.length % 4) b64 += "=";
    const obj = JSON.parse(Buffer.from(b64, "base64").toString("utf8"));
    return obj && typeof obj === "object" ? obj : {};
  } catch (_) {
    return {};
  }
}

function getPublicOrigin(req) {
  const proto = String(req.headers["x-forwarded-proto"] || "https").split(",")[0].trim();
  const host = String(req.headers["x-forwarded-host"] || req.headers.host || `localhost:${PORT}`).split(",")[0].trim();
  return `${proto}://${host}`;
}

async function readBody(req, maxBytes = 1024 * 1024) {
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > maxBytes) throw new Error("Body too large");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

async function fetchTimed(target, init, ms = 16000) {
  const ac = new AbortController();
  const tid = setTimeout(() => ac.abort(), ms);
  try {
    const r = await fetch(target, { ...init, redirect: init.redirect || "follow", signal: ac.signal });
    clearTimeout(tid);
    return r;
  } catch (e) {
    clearTimeout(tid);
    throw e;
  }
}

async function handleNet(req, res) {
  let payload;
  try {
    payload = JSON.parse(await readBody(req));
  } catch (_) {
    return sendJson(res, 400, { proxyError: "Invalid JSON" });
  }
  const target = String(payload?.url || "").trim();
  if (!/^https?:\/\//i.test(target)) return sendJson(res, 400, { proxyError: "Invalid URL" });

  const method = String(payload.method || "GET").toUpperCase();
  const redirectMode = payload.redirect === "manual" ? "manual" : "follow";
  const buildHdrs = (autoRef = false) => {
    const h = {
      "User-Agent": DEFAULT_UA,
      Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
      "Accept-Language": "en-IN,en-US;q=0.9,en;q=0.8,hi;q=0.7"
    };
    if (payload.headers && typeof payload.headers === "object") {
      for (const [k, v] of Object.entries(payload.headers)) {
        const lk = String(k).toLowerCase();
        if (lk === "host" || lk === "content-length" || lk === "connection") continue;
        if (v != null) h[k] = String(v);
      }
    }
    if (autoRef && !h.Referer && !h.referer) {
      try {
        h.Referer = new URL(target).origin + "/";
      } catch (_) {}
    }
    return h;
  };

  try {
    const makeInit = (headers) => {
      const init = { method, headers, redirect: redirectMode };
      if (method !== "GET" && method !== "HEAD" && payload.body !== undefined) {
        init.body = typeof payload.body === "string" ? payload.body : JSON.stringify(payload.body);
      }
      return init;
    };
    let r = await fetchTimed(target, makeInit(buildHdrs(false)), 16000);
    if (r.status === 403 && method === "GET") {
      try { await r.body?.cancel?.(); } catch (_) {}
      r = await fetchTimed(target, makeInit(buildHdrs(true)), 12000);
    }
    const bodyText = await r.text();
    const resHeaders = {};
    r.headers.forEach((v, k) => { resHeaders[k.toLowerCase()] = v; });
    return sendJson(res, 200, {
      ok: r.ok,
      status: r.status,
      statusText: r.statusText || "",
      url: r.url || target,
      headers: resHeaders,
      body: bodyText
    });
  } catch (e) {
    return sendJson(res, 502, { proxyError: String(e?.message || e) });
  }
}

async function handleProxy(req, res, urlObj) {
  const target = String(urlObj.searchParams.get("url") || "").trim();
  if (!/^https?:\/\//i.test(target)) return sendJson(res, 400, { error: "Invalid url" });

  const referer = String(urlObj.searchParams.get("referer") || "").trim();
  const originH = String(urlObj.searchParams.get("origin") || "").trim();
  const uaH = String(urlObj.searchParams.get("ua") || "").trim();
  const cookieH = String(urlObj.searchParams.get("cookie") || "").trim();
  const hdrParam = String(urlObj.searchParams.get("hdr") || "").trim();
  const extraHdrs = decodeExtraHeaders(hdrParam);

  const isHead = req.method === "HEAD";
  const isExtPlayer = urlObj.searchParams.get("ext") === "1";
  const forceSeg = urlObj.searchParams.get("seg") === "1";
  const forceHls = urlObj.searchParams.get("hls") === "1";
  const isPlaylist = !forceSeg && /\.m3u8(\?|$)/i.test(target);
  const isSegment = forceSeg || (!forceHls && /\.(ts|m4s|aac|vtt|key)(\?|$)/i.test(target));
  const range = req.headers.range;
  const ifRange = req.headers["if-range"];

  const headers = {
    "User-Agent": uaH || DEFAULT_UA,
    Accept: "*/*",
    "Accept-Language": "en-IN,en-US;q=0.9,en;q=0.8",
    "Accept-Encoding": "identity"
  };
  for (const [k, v] of Object.entries(extraHdrs)) {
    const lk = String(k).toLowerCase();
    if (!v || lk === "host" || lk === "content-length" || lk === "connection" || lk === "accept-encoding") continue;
    headers[k] = String(v);
  }
  if (referer) headers.Referer = referer;
  if (originH) headers.Origin = originH;
  if (cookieH) headers.Cookie = cookieH;
  if (range) headers.Range = range;
  if (ifRange) headers["If-Range"] = ifRange;

  try {
    let upstream = await fetchTimed(target, { method: isHead ? "HEAD" : "GET", headers }, isSegment ? 20000 : 15000);

    // Smart 403 retry sequence for Indian CDNs & WAF rules
    if (upstream.status === 403 && (headers.Origin || headers.Referer)) {
      try { await upstream.body?.cancel?.(); } catch (_) {}
      delete headers.Origin;
      delete headers.Referer;
      upstream = await fetchTimed(target, { method: isHead ? "HEAD" : "GET", headers }, 12000);
    }
    if (upstream.status === 403) {
      try { await upstream.body?.cancel?.(); } catch (_) {}
      try {
        headers.Referer = new URL(target).origin + "/";
        delete headers.Origin;
        upstream = await fetchTimed(target, { method: isHead ? "HEAD" : "GET", headers }, 12000);
      } catch (_) {}
    }
    if ((upstream.status === 403 || upstream.status === 416) && headers.Range) {
      try { await upstream.body?.cancel?.(); } catch (_) {}
      delete headers.Range;
      delete headers["If-Range"];
      upstream = await fetchTimed(target, { method: isHead ? "HEAD" : "GET", headers }, 12000);
    }

    // Emulate HEAD via tiny Range GET when upstream rejects HEAD (critical for MX Player & VLC!)
    if (isHead && !upstream.ok) {
      try { await upstream.body?.cancel?.(); } catch (_) {}
      const gh = { ...headers, Range: "bytes=0-1" };
      const rGet = await fetchTimed(target, { method: "GET", headers: gh }, 10000);
      try { await rGet.body?.cancel?.(); } catch (_) {}
      if (rGet.ok || rGet.status === 206) {
        const rCt = (rGet.headers.get("content-type") || "").toLowerCase();
        const finCt = (/\.mkv(\?|$)/i.test(target) || rCt.includes("matroska"))
          ? (isExtPlayer ? "video/x-matroska" : "video/webm")
          : (rCt && !rCt.includes("octet-stream") ? rCt : (isPlaylist || forceHls ? "application/vnd.apple.mpegurl" : "video/mp4"));
        const cr = rGet.headers.get("content-range") || "";
        const mTot = cr.match(/\/(\d+)$/);
        const totalLen = mTot ? mTot[1] : rGet.headers.get("content-length");
        setCors(res, {
          "Content-Type": finCt,
          "Content-Length": totalLen || undefined,
          "Accept-Ranges": "bytes",
          "Cache-Control": "no-store"
        });
        res.writeHead(200);
        return res.end();
      }
    }

    const ct = (upstream.headers.get("content-type") || "application/octet-stream").toLowerCase();
    const ce = (upstream.headers.get("content-encoding") || "").toLowerCase();
    const isVideoFile = /\.(mp4|mkv|webm|avi|mov)(\?|$)/i.test(target) || ct.startsWith("video/");

    let normalizedCt = "";
    if (upstream.ok && !ct.includes("text/html") && !ct.includes("application/json")) {
      if (/\.mkv(\?|$)/i.test(target) || ct.includes("matroska")) {
        normalizedCt = isExtPlayer ? "video/x-matroska" : "video/webm";
      } else if (ct.includes("octet-stream") || ct === "") {
        if (/\.mp4(\?|$)/i.test(target)) normalizedCt = "video/mp4";
        else if (/\.webm(\?|$)/i.test(target)) normalizedCt = "video/webm";
      }
    }

    const outHdrs = { "Cache-Control": isSegment ? "public, max-age=3600" : "no-store" };
    const copyKeys = ce && ce !== "identity"
      ? ["content-type", "content-range", "accept-ranges", "etag", "last-modified"]
      : ["content-type", "content-length", "content-range", "accept-ranges", "etag", "last-modified"];
    for (const k of copyKeys) {
      const v = upstream.headers.get(k);
      if (v) outHdrs[k] = v;
    }
    if (normalizedCt) outHdrs["content-type"] = normalizedCt;
    if (!outHdrs["accept-ranges"]) outHdrs["accept-ranges"] = "bytes";

    if (isHead || !upstream.ok || !upstream.body) {
      setCors(res, outHdrs);
      res.writeHead(upstream.status);
      if (isHead || !upstream.body) return res.end();
      const nodeStream = Readable.fromWeb(upstream.body);
      req.on("close", () => nodeStream.destroy());
      return nodeStream.pipe(res);
    }

    // Rewrite HLS .m3u8 manifests so all variants & segments route through this Node proxy
    if (!isSegment && !isVideoFile && !range && (forceHls || isPlaylist || ct.includes("mpegurl") || ct.includes("m3u8"))) {
      const text = await upstream.text();
      if (text.trimStart().startsWith("#EXTM3U") || text.includes("#EXT-X-")) {
        const base = new URL(upstream.url || target);
        const pubOrigin = getPublicOrigin(req);
        const tail = `${referer ? `&referer=${encodeURIComponent(referer)}` : ""}${originH ? `&origin=${encodeURIComponent(originH)}` : ""}${uaH ? `&ua=${encodeURIComponent(uaH)}` : ""}${cookieH ? `&cookie=${encodeURIComponent(cookieH)}` : ""}${hdrParam ? `&hdr=${encodeURIComponent(hdrParam)}` : ""}`;
        const isMaster = text.includes("#EXT-X-STREAM-INF") && !text.includes("#EXTINF:");
        const wrap = (u, mode = "seg") => {
          try {
            const abs = new URL(u, base).href;
            const flag = mode === "hls" ? "&hls=1" : "&seg=1";
            const extFlag = isExtPlayer ? "&ext=1" : "";
            const pSuf = mode === "hls" ? "/proxy/index.m3u8" : "/proxy/seg.ts";
            return `${pubOrigin}${pSuf}?url=${encodeURIComponent(abs)}${flag}${extFlag}${tail}`;
          } catch (_) {
            return u;
          }
        };
        const rewritten = text.split(/\r?\n/).map((line) => {
          const t = line.trim();
          if (!t) return line;
          if (t.startsWith("#")) {
            const uriMode = t.startsWith("#EXT-X-MEDIA") ? "hls" : "seg";
            return line
              .replace(/URI=(["'])([^"']+)\1/g, (_, q, u) => `URI=${q}${wrap(u, uriMode)}${q}`)
              .replace(/URI=([^"',\s]+)/g, (_, u) => `URI="${wrap(u, uriMode)}"`);
          }
          return wrap(t, isMaster ? "hls" : "seg");
        }).join("\n");
        delete outHdrs["content-length"];
        outHdrs["content-type"] = "application/vnd.apple.mpegurl";
        setCors(res, outHdrs);
        res.writeHead(200);
        return res.end(rewritten);
      }
      setCors(res, outHdrs);
      res.writeHead(upstream.status);
      return res.end(text);
    }

    // Direct zero-copy binary video streaming (handles 2GB+ MKV files with minimal RAM!)
    setCors(res, outHdrs);
    res.writeHead(upstream.status);
    const nodeStream = Readable.fromWeb(upstream.body);
    req.on("close", () => nodeStream.destroy());
    nodeStream.on("error", () => { try { res.end(); } catch (_) {} });
    nodeStream.pipe(res);
  } catch (e) {
    if (!res.headersSent) sendJson(res, 502, { error: String(e?.message || e) });
    else try { res.end(); } catch (_) {}
  }
}

const server = http.createServer(async (req, res) => {
  if (req.method === "OPTIONS") {
    setCors(res);
    res.writeHead(204);
    return res.end();
  }
  const urlObj = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  const path = urlObj.pathname;

  if (path === "/" || path === "/health") {
    return sendJson(res, 200, { ok: true, service: "StreamFlow Node Proxy", version: "1.0", node: process.version });
  }
  if (path === "/proxy" || path.startsWith("/proxy/") || path === "/api/proxy" || path.startsWith("/api/proxy/")) {
    return handleProxy(req, res, urlObj);
  }
  if ((path === "/net" || path === "/api/net") && req.method === "POST") {
    return handleNet(req, res);
  }
  return sendJson(res, 404, { ok: false, error: "Not found" });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`StreamFlow Node Proxy running on port ${PORT}`);
});
