// @ts-check
// Ink Explorer public RPC gateway: one listener per network on 127.0.0.1, published through a
// Cloudflare tunnel. Logs only totals; never an address, a request or a response.
//
//   GET  /          landing page (endpoints, limits, live status)
//   GET  /privacy   privacy policy, generated from the same settings the code enforces
//   GET  /health    JSON status; 200 while either our node or a history provider can serve
//   POST /          JSON-RPC (single call or batch)
//   WS   /          JSON-RPC over WebSocket, with eth_subscribe
import http from "node:http";
import { isIP } from "node:net";
import { pathToFileURL } from "node:url";
import { LIMITS, NETWORKS, POLICY_VERSION } from "./config.mjs";
import { ClientKeys, ClientLimits } from "./limits.mjs";
import { landingPage, privacyPage, securityHeaders } from "./pages.mjs";
import { ERR, parsePayload, rpcError, weightOf } from "./policy.mjs";
import { RpcCore, Stats } from "./rpc.mjs";
import { Upstreams } from "./upstream.mjs";
import { SocketHub } from "./ws.mjs";

/**
 * Writes one line for the journal. `<6>`/`<4>` are syslog priorities (info, warning) that journald reads.
 * @param {number} level
 * @param {string} message
 */
const log = (level, message) => process.stdout.write(`<${level}>${message}\n`);

const CORS = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "POST, GET, OPTIONS",
  "access-control-allow-headers": "content-type, accept, origin, x-requested-with",
  "access-control-expose-headers": "retry-after, x-rpc-served-by",
  "access-control-max-age": "86400",
};

/**
 * What a rate limit applies to. An IPv6 client usually holds a whole /64, so limits apply to that
 * prefix (otherwise rotating through addresses would lift them).
 * @param {string} address
 * @returns {string} the IPv4 address, or the normalised IPv6 /64 prefix
 */
export function limitKeyOf(address) {
  if (isIP(address) !== 6) return address;
  if (address.toLowerCase().startsWith("::ffff:")) return address.slice(7);
  const [head, tail = ""] = address.split("::");
  const left = head ? head.split(":") : [];
  const right = tail ? tail.split(":") : [];
  const groups = address.includes("::") ? [...left, ...new Array(8 - left.length - right.length).fill("0"), ...right] : left;
  return groups.slice(0, 4).map(g => (Number.parseInt(g, 16) || 0).toString(16)).join(":") + "::/64";
}

/**
 * Requests arrive from cloudflared on this host; Cloudflare puts the visitor's address in
 * CF-Connecting-IP. The header is trusted only from loopback, so nobody reaching the port another
 * way can pick their own key. The result is hashed at once by ClientKeys and never kept.
 * @param {import("node:http").IncomingMessage} req
 * @returns {string}
 */
export function clientAddress(req) {
  const peer = req.socket.remoteAddress || "";
  const fromLoopback = peer === "127.0.0.1" || peer === "::1" || peer === "::ffff:127.0.0.1";
  const header = req.headers["cf-connecting-ip"];
  if (fromLoopback && typeof header === "string" && isIP(header.trim())) return limitKeyOf(header.trim());
  return limitKeyOf(peer);
}

/**
 * Sends a complete answer: JSON (objects) or plain text (strings), never cached, CORS open.
 * @param {import("node:http").ServerResponse} res
 * @param {number} status
 * @param {unknown} body
 * @param {Record<string, string | number>} [headers]
 */
function send(res, status, body, headers = {}) {
  const text = typeof body === "string" ? body : JSON.stringify(body);
  res.writeHead(status, {
    "content-type": typeof body === "string" && headers["content-type"] === undefined ? "text/plain; charset=utf-8" : "application/json",
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    ...CORS,
    ...headers,
    "content-length": Buffer.byteLength(text),
  });
  res.end(text);
}

/**
 * Reads a request body up to `limit` bytes. Past the limit it rejects with status 413 but keeps
 * draining the socket, so the client still receives the 413 instead of a reset connection.
 * @param {import("node:http").IncomingMessage} req
 * @param {number} limit
 * @returns {Promise<string>}
 */
function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    const declared = Number(req.headers["content-length"] || 0);
    if (declared > limit) return reject(Object.assign(new Error("too large"), { status: 413 }));
    /** @type {Buffer[]} */
    const chunks = [];
    let size = 0;
    let over = false;
    req.on("data", chunk => {
      if (over) return; // keep draining so the 413 can still be delivered
      size += chunk.length;
      if (size > limit) {
        over = true;
        chunks.length = 0;
        reject(Object.assign(new Error("too large"), { status: 413 }));
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (!over) resolve(Buffer.concat(chunks).toString("utf8"));
    });
    req.on("error", reject);
  });
}

/**
 * Builds the HTTP + WebSocket server of one network. Nothing listens until `server.listen()`, so the
 * tests can inject fake upstreams and fixed limits.
 * @param {import("./config.mjs").Network} net
 * @param {{ keys?: ClientKeys, limits?: ClientLimits, upstreams?: Upstreams, stats?: Stats }} [options]
 */
export function createGateway(net, { keys = new ClientKeys(), limits = new ClientLimits(), upstreams, stats = new Stats() } = {}) {
  const up = upstreams || new Upstreams(net);
  const core = new RpcCore(up, { stats });
  const hub = new SocketHub(net, core, limits, { log });
  const startedAt = Date.now();

  /** Status for /health and the landing page. Contains no client data. */
  function health() {
    return {
      service: "Ink Explorer RPC",
      network: net.name,
      chainId: net.chainId,
      status: up.healthy ? "ok" : up.providers.some(p => p.coolUntil <= Date.now()) ? "degraded" : "down",
      node: up.describe(),
      websocketConnections: hub.open,
      uptimeSeconds: Math.round((Date.now() - startedAt) / 1000),
      privacyPolicy: `https://${net.host}/privacy`,
      policyVersion: POLICY_VERSION,
      limits: {
        callsPerSecond: LIMITS.perSecond, burst: LIMITS.burst, batchItems: LIMITS.batchItems,
        logsBlockRange: LIMITS.logsBlockRange, bodyBytes: LIMITS.bodyBytes,
      },
    };
  }

  /**
   * @param {import("node:http").IncomingMessage} req
   * @param {import("node:http").ServerResponse} res
   */
  async function onRequest(req, res) {
    const url = new URL(req.url || "/", "http://localhost");
    const path = url.pathname;
    if (req.method === "OPTIONS") {
      // Browser apps may add their own headers (client version, tracing…): accept what they announce.
      const asked = req.headers["access-control-request-headers"];
      const allow = typeof asked === "string" && /^[\w\-, ]{1,512}$/.test(asked) ? asked : CORS["access-control-allow-headers"];
      res.writeHead(204, { ...CORS, "access-control-allow-headers": allow, vary: "access-control-request-headers", "cache-control": "no-store", "content-length": 0 });
      return res.end();
    }
    if (req.method === "GET" || req.method === "HEAD") {
      if (path === "/health") {
        const h = health();
        const serving = up.healthy || h.node.historyProviders.some(p => p.available);
        return send(res, serving ? 200 : 503, h, serving ? {} : { "retry-after": "30" });
      }
      if (path === "/" || path === "/privacy") {
        const page = path === "/" ? landingPage(net) : privacyPage(net);
        const headers = { ...securityHeaders(page.nonce), "content-type": "text/html; charset=utf-8", "content-length": Buffer.byteLength(page.html) };
        res.writeHead(200, headers);
        return res.end(req.method === "HEAD" ? undefined : page.html);
      }
      if (path === "/robots.txt") return send(res, 200, "User-agent: *\nAllow: /\n", { "content-type": "text/plain; charset=utf-8" });
      return send(res, 404, "Not found\n", { "content-type": "text/plain; charset=utf-8" });
    }
    if (req.method !== "POST") return send(res, 405, rpcError(null, ERR.invalidRequest, "Use POST for JSON-RPC"), { allow: "GET, POST, OPTIONS" });
    if (path !== "/") return send(res, 404, rpcError(null, ERR.invalidRequest, "JSON-RPC is served at /"));

    const key = keys.keyOf(clientAddress(req));
    let text;
    try {
      text = await readBody(req, LIMITS.bodyBytes);
    } catch (error) {
      return send(res, /** @type {any} */ (error).status || 400, rpcError(null, ERR.limit, `Request body is limited to ${LIMITS.bodyBytes} bytes`), { connection: "close" });
    }
    const parsed = parsePayload(text);
    if (parsed.error) {
      stats.refused++;
      return send(res, 200, parsed.error);
    }
    const cost = parsed.calls.reduce((sum, call) => sum + weightOf(call?.method), 0);
    const wait = limits.take(key, cost);
    if (wait) {
      stats.limited += parsed.calls.length;
      const error = rpcError(null, ERR.limit, `Rate limit reached, retry in ${wait}s`, { retryAfter: wait });
      const body = parsed.batch ? parsed.calls.map(c => ({ ...error, id: c?.id ?? null })) : { ...error, id: parsed.calls[0]?.id ?? null };
      return send(res, 429, body, { "retry-after": String(wait) });
    }
    const entry = limits.entry(key);
    if (entry.inFlight >= LIMITS.clientInFlight) {
      stats.limited += parsed.calls.length;
      return send(res, 429, rpcError(parsed.calls[0]?.id, ERR.limit, "Too many requests in flight"), { "retry-after": "1" });
    }
    entry.inFlight++;
    try {
      /** @type {import("./rpc.mjs").Trace} */
      const trace = {};
      const answers = await core.handle(parsed.calls, { trace });
      const servedBy = trace.history ? (trace.local ? "mixed" : "history") : trace.local ? "node" : "gateway";
      if (!answers.length) {
        res.writeHead(204, { ...CORS, "cache-control": "no-store", "content-length": 0 });
        return res.end();
      }
      return send(res, 200, parsed.batch ? answers : answers[0], { "x-rpc-served-by": servedBy });
    } finally {
      entry.inFlight--;
    }
  }

  const server = http.createServer({ requestTimeout: 60_000, headersTimeout: 20_000, keepAliveTimeout: 120_000 }, (req, res) => {
    onRequest(req, res).catch(() => {
      stats.failed++;
      if (!res.headersSent) send(res, 500, rpcError(null, ERR.internal, "Internal error"));
      else res.destroy();
    });
  });
  server.on("upgrade", (req, socket, head) => {
    socket.on("error", () => {});
    const url = new URL(req.url || "/", "http://localhost");
    if (url.pathname !== "/" || String(req.headers.upgrade).toLowerCase() !== "websocket") {
      socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
      return;
    }
    hub.upgrade(req, socket, head, keys.keyOf(clientAddress(req)));
  });
  // No logging of client errors: Node's default would only reply 400 and close.
  server.on("clientError", (error, socket) => {
    if (socket.writable) socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
  });
  return { server, up, core, hub, stats, health };
}

async function main() {
  const gateways = Object.values(NETWORKS).map(net => ({ net, ...createGateway(net) }));
  for (const g of gateways) {
    await g.up.start();
    await new Promise(resolve => g.server.listen(g.net.port, "127.0.0.1", () => resolve(undefined)));
    log(6, `${g.net.key}: listening on 127.0.0.1:${g.net.port} for ${g.net.host} (node ${g.up.healthy ? "healthy" : "not ready"})`);
  }
  const health = new Map(gateways.map(g => [g.net.key, g.up.healthy]));
  setInterval(() => {
    for (const g of gateways) {
      if (health.get(g.net.key) !== g.up.healthy) {
        health.set(g.net.key, g.up.healthy);
        log(g.up.healthy ? 6 : 4, `${g.net.key}: own node ${g.up.healthy ? "healthy again" : "unhealthy, history providers take over"}`);
      }
    }
  }, 5000).unref();
  // Totals every 10 minutes: no address, method parameters or wallet ever appear here.
  setInterval(() => {
    for (const g of gateways) {
      const s = g.stats;
      if (s.calls) log(6, `${g.net.key}: ${s.calls} calls in 10 min (node ${s.local}, history ${s.history}, refused ${s.refused}, rate-limited ${s.limited}, failed ${s.failed}), ${g.hub.open} sockets open`);
      s.reset();
    }
  }, 10 * 60_000).unref();
  const stop = () => {
    for (const g of gateways) g.server.close();
    setTimeout(() => process.exit(0), 2000).unref();
  };
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);
}

// Run only when started directly (`node src/server.mjs`), not when imported by the tests.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) main();
