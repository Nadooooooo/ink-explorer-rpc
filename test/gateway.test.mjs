import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, test } from "node:test";
import { LIMITS } from "../src/config.mjs";
import { ClientKeys, ClientLimits, Gate, GateBusy } from "../src/limits.mjs";
import { landingPage, privacyPage } from "../src/pages.mjs";
import { blockNumberOf, checkCall, isPrunedError, isUpstreamTrouble, parsePayload } from "../src/policy.mjs";
import { RpcCore } from "../src/rpc.mjs";
import { clientAddress, createGateway, limitKeyOf } from "../src/server.mjs";
import { Upstreams, postJson, readingNow } from "../src/upstream.mjs";
import WebSocket, { WebSocketServer } from "ws";

const HEAD = 64_000_000;
const OLD = HEAD - 50_000;

// A fake JSON-RPC server: `handler(call)` returns a response object (or throws to send HTTP 500).
function fakeNode(handler) {
  const seen = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", c => (body += c));
    req.on("end", () => {
      const payload = JSON.parse(body);
      const one = call => {
        seen.push({ method: call.method, params: call.params, headers: req.headers });
        return { jsonrpc: "2.0", id: call.id, ...handler(call, req) };
      };
      try {
        const out = Array.isArray(payload) ? payload.map(one) : one(payload);
        if (out?.status) {
          res.writeHead(out.status);
          return res.end();
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(out));
      } catch {
        res.writeHead(500);
        res.end("boom");
      }
    });
  });
  return new Promise(resolve => server.listen(0, "127.0.0.1", () => resolve({ server, seen, url: `http://127.0.0.1:${server.address().port}` })));
}

function localHandler(call) {
  const now = Math.floor(Date.now() / 1000);
  switch (call.method) {
    case "eth_getBlockByNumber":
      if (call.params[0] === "latest") return { result: { number: "0x" + HEAD.toString(16), timestamp: "0x" + now.toString(16) } };
      return { result: { number: call.params[0] } };
    case "eth_blockNumber":
      return { result: "0x" + HEAD.toString(16) };
    case "eth_getBalance":
      return Number.parseInt(call.params[1], 16) < HEAD - 10_064
        ? { error: { code: 4444, message: "pruned history unavailable: requested 1, earliest available 2" } }
        : { result: "0x1" };
    case "eth_getTransactionReceipt":
      return { result: call.params[0] === "0xrecent" ? { status: "0x1" } : null };
    case "eth_getTransactionByHash":
      if (call.params[0] === "0xlookupfails") throw new Error("node busy");
      if (call.params[0] === "0xold") return { result: { blockNumber: "0x" + OLD.toString(16) } };
      if (call.params[0] === "0xrecent") return { result: { blockNumber: "0x" + (HEAD - 5).toString(16) } };
      return { result: null };
    case "eth_newBlockFilter":
      return { result: "0xfilter" };
    default:
      return { result: `local:${call.method}` };
  }
}

describe("policy", () => {
  test("block numbers and tags", () => {
    assert.equal(blockNumberOf("latest", 10), 10);
    assert.equal(blockNumberOf("earliest", 10), 0);
    assert.equal(blockNumberOf("0x10", 99), 16);
    assert.equal(blockNumberOf("0x" + "a".repeat(64), 9), null);
    assert.equal(blockNumberOf(undefined, 7), 7);
  });

  test("allowlist, WebSocket-only methods and shapes", () => {
    const ctx = { websocket: false, head: HEAD };
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "eth_call", params: [{}, "latest"] }, ctx), null);
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "debug_traceTransaction", params: [] }, ctx).error.code, -32601);
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "admin_addPeer" }, ctx).error.code, -32601);
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "eth_subscribe", params: ["newHeads"] }, ctx).error.code, -32601);
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "eth_subscribe", params: ["newHeads"] }, { ...ctx, websocket: true }), null);
    assert.equal(checkCall({ jsonrpc: "2.0", id: 1, method: "eth_subscribe", params: ["x"] }, { ...ctx, websocket: true }).error.code, -32602);
    assert.equal(checkCall({ jsonrpc: "2.0", id: {}, method: "eth_chainId" }, ctx).error.code, -32600);
    assert.equal(checkCall({ jsonrpc: "1.0", id: 1, method: "eth_chainId" }, ctx).error.code, -32600);
    assert.equal(checkCall({ id: 1, method: "eth_chainId", params: {} }, ctx).error.code, -32602);
    assert.equal(checkCall(null, ctx).error.code, -32600);
    assert.equal(checkCall({ id: 1, method: "eth_chainId" }, ctx), null, "jsonrpc field is optional");
  });

  test("eth_getLogs range limit", () => {
    const ctx = { websocket: false, head: HEAD };
    const logs = filter => checkCall({ jsonrpc: "2.0", id: 1, method: "eth_getLogs", params: [filter] }, ctx);
    assert.equal(logs({ fromBlock: "0x1", toBlock: "0x" + LIMITS.logsBlockRange.toString(16) }), null);
    assert.equal(logs({ fromBlock: "0x1", toBlock: "0x" + (LIMITS.logsBlockRange + 1).toString(16) }).error.code, -32005);
    assert.equal(logs({ fromBlock: "earliest" }).error.code, -32005);
    assert.equal(logs({ fromBlock: "0x" + (HEAD - 100).toString(16) }), null);
    assert.equal(logs({ blockHash: "0x" + "b".repeat(64) }), null);
    // Nodes read a null blockHash as "none": it must not skip the range check.
    assert.equal(logs({ blockHash: null, fromBlock: "earliest", toBlock: "latest" }).error.code, -32005);
    assert.equal(logs({ blockHash: "0x12" }).error.code, -32602);
    assert.equal(logs({ blockHash: "0x" + "b".repeat(64), fromBlock: "0x1" }).error.code, -32602);
    assert.equal(logs({ fromBlock: "pending-ish" }).error.code, -32602);
  });

  test("raw transactions are checked", () => {
    const ctx = { websocket: false, head: HEAD };
    const send = raw => checkCall({ jsonrpc: "2.0", id: 1, method: "eth_sendRawTransaction", params: [raw] }, ctx);
    assert.equal(send("0x02f8"), null);
    assert.equal(send("hello").error.code, -32602);
    assert.equal(send("0x" + "00".repeat(LIMITS.rawTxBytes + 1)).error.code, -32005);
  });

  test("payload parsing", () => {
    assert.equal(parsePayload("{").error.error.code, -32700);
    assert.equal(parsePayload("[]").error.error.code, -32600);
    assert.equal(parsePayload(JSON.stringify(new Array(LIMITS.batchItems + 1).fill({}))).error.error.code, -32005);
    assert.deepEqual(parsePayload('{"id":1}'), { batch: false, calls: [{ id: 1 }] });
  });

  test("heavy calls are capped per batch", () => {
    const batch = n => JSON.stringify(new Array(n).fill({ jsonrpc: "2.0", id: 1, method: "eth_getLogs", params: [{}] }));
    assert.equal(parsePayload(batch(LIMITS.heavyPerBatch)).batch, true);
    assert.equal(parsePayload(batch(LIMITS.heavyPerBatch + 1)).error.error.code, -32005);
  });

  test("only real overload pauses a history provider", () => {
    assert.equal(isUpstreamTrouble({ error: { code: -32005, message: "query returned more than 10000 results" } }), false);
    assert.equal(isUpstreamTrouble({ error: { code: -32000, message: "execution reverted" } }), false);
    assert.equal(isUpstreamTrouble({ error: { code: -32005, message: "rate limit exceeded" } }), true);
    assert.equal(isUpstreamTrouble({ error: { code: 429, message: "slow down" } }), true);
    assert.equal(isUpstreamTrouble({ error: { code: -32603, message: "You have exceeded your compute units capacity" } }), true);
  });

  test("pruned errors are recognised", () => {
    assert.equal(isPrunedError({ error: { message: "pruned history unavailable: requested 5" } }), true);
    assert.equal(isPrunedError({ error: { message: "execution reverted" } }), false);
    assert.equal(isPrunedError({ result: null }), false);
  });
});

describe("limits", () => {
  test("token bucket refills over time", () => {
    let t = 0;
    const limits = new ClientLimits({ perSecond: 10, burst: 20, now: () => t });
    assert.equal(limits.take("a", 20), 0);
    assert.equal(limits.take("a", 1), 1);
    t += 1000;
    assert.equal(limits.take("a", 10), 0);
    assert.equal(limits.take("b", 5), 0, "clients are independent");
    assert.ok(limits.take("a", 999) > 0, "a cost above the burst is refused");
    clearInterval(limits.timer);
  });

  test("idle clients are forgotten", () => {
    let t = 0;
    const limits = new ClientLimits({ idleMs: 1000, now: () => t });
    limits.take("a", 1);
    t = 5000;
    limits.sweep();
    assert.equal(limits.size(), 0);
    clearInterval(limits.timer);
  });

  test("client keys are hashed and change when the key rotates", () => {
    let t = 0;
    const keys = new ClientKeys({ rotateMs: 1000, now: () => t });
    const first = keys.keyOf("203.0.113.7");
    assert.equal(keys.keyOf("203.0.113.7"), first, "stable within a period");
    assert.ok(!first.includes("203"), "the address is not visible in the key");
    assert.notEqual(keys.keyOf("203.0.113.8"), first);
    t = 1000;
    assert.notEqual(keys.keyOf("203.0.113.7"), first, "a new period gives an unrelated key");
  });

  test("gate bounds concurrency and gives up after the wait", async () => {
    const gate = new Gate(1, { waitMs: 50, maxQueue: 1 });
    let release;
    const first = gate.run(() => new Promise(r => (release = r)));
    const second = gate.run(async () => "second");
    await assert.rejects(gate.run(async () => "third"), GateBusy, "queue full");
    await assert.rejects(second, GateBusy, "waited too long");
    release("first");
    assert.equal(await first, "first");
    assert.equal(await gate.run(async () => "again"), "again");
  });
});

describe("routing", () => {
  let local, archiveA, archiveB, archiveBehaviour;
  before(async () => {
    local = await fakeNode(localHandler);
    archiveBehaviour = { a: "ok" };
    archiveA = await fakeNode(call => {
      if (archiveBehaviour.a === "429") return { status: 429 };
      if (archiveBehaviour.a === "limit") return { error: { code: -32005, message: "rate limit exceeded" } };
      if (archiveBehaviour.a === "empty") return {}; // neither result nor error
      if (archiveBehaviour.a === "null") return { result: null }; // does not keep that far back
      return { result: `archiveA:${call.method}` };
    });
    archiveB = await fakeNode(call => {
      if (archiveBehaviour.b === "down") return { status: 503 };
      if (archiveBehaviour.b === "null") return { result: null };
      return { result: `archiveB:${call.method}` };
    });
  });
  after(() => [local, archiveA, archiveB].forEach(n => n.server.close()));

  async function core({ localUrl = local.url } = {}) {
    const up = new Upstreams({ localHttp: localUrl, archive: [archiveA.url, archiveB.url] });
    await up.checkLocal();
    return new RpcCore(up);
  }

  test("recent calls stay on our node, in one batch", async () => {
    const c = await core();
    local.seen.length = 0;
    const out = await c.handle([
      { jsonrpc: "2.0", id: 1, method: "eth_blockNumber" },
      { jsonrpc: "2.0", id: "x", method: "eth_getBalance", params: ["0xabc", "latest"] },
    ]);
    assert.deepEqual(out.map(r => r.id), [1, "x"]);
    assert.equal(out[1].result, "0x1");
    assert.equal(local.seen.length, 2);
  });

  test("pruned state goes to the first history provider, without client headers", async () => {
    const c = await core();
    archiveA.seen.length = 0;
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 9, method: "eth_getBalance", params: ["0xabc", "0x1"] }]);
    assert.equal(r.result, "archiveA:eth_getBalance");
    assert.equal(r.id, 9);
    const headers = archiveA.seen[0].headers;
    assert.equal(headers["x-forwarded-for"], undefined);
    assert.equal(headers["cf-connecting-ip"], undefined);
    assert.equal(headers["user-agent"], "ink-explorer-rpc/1.0");
  });

  test("old receipts are fetched from history, unknown hashes never leave our node", async () => {
    const c = await core();
    archiveA.seen.length = 0;
    const [old] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getTransactionReceipt", params: ["0xold"] }]);
    assert.equal(old.result, "archiveA:eth_getTransactionReceipt");
    const [unknown] = await c.handle([{ jsonrpc: "2.0", id: 2, method: "eth_getTransactionReceipt", params: ["0xunknown"] }]);
    assert.equal(unknown.result, null);
    const [recent] = await c.handle([{ jsonrpc: "2.0", id: 3, method: "eth_getTransactionReceipt", params: ["0xrecent"] }]);
    assert.deepEqual(recent.result, { status: "0x1" });
    assert.equal(archiveA.seen.length, 1, "only the old receipt went out");
  });

  test("a rate-limited provider is skipped for the next one", async () => {
    const c = await core();
    archiveBehaviour.a = "429";
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }]);
    assert.equal(r.result, "archiveB:eth_getBalance");
    archiveBehaviour.a = "ok";
  });

  test("a provider answering with a rate-limit error is skipped too", async () => {
    const c = await core();
    archiveBehaviour.a = "limit";
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }]);
    assert.equal(r.result, "archiveB:eth_getBalance");
    archiveBehaviour.a = "ok";
  });

  test("an answer with neither result nor error is a provider failure, not null", async () => {
    const c = await core();
    archiveBehaviour.a = "empty";
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }]);
    assert.equal(r.result, "archiveB:eth_getBalance");
    archiveBehaviour.a = "ok";
  });

  test("an old receipt our node knows is never answered null by a provider that lacks it", async () => {
    const c = await core();
    archiveBehaviour.a = "null";
    const [next] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getTransactionReceipt", params: ["0xold"] }]);
    assert.equal(next.result, "archiveB:eth_getTransactionReceipt", "the next provider is asked");
    archiveBehaviour.b = "null";
    const [none] = await c.handle([{ jsonrpc: "2.0", id: 2, method: "eth_getTransactionReceipt", params: ["0xold"] }]);
    assert.equal(none.result, undefined);
    assert.equal(none.error.code, -32000, "no provider had it: an error, not 'not mined'");
    archiveBehaviour.a = "ok";
    archiveBehaviour.b = "ok";
  });

  test("a null receipt is not passed on when the check of its age fails", async () => {
    const c = await core();
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getTransactionReceipt", params: ["0xlookupfails"] }]);
    assert.equal(r.error.code, -32000);
  });

  test("malformed upstream answers become errors", async () => {
    const reply = (body, status = 200) => async () => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
    // A single result for a whole batch answers none of its calls.
    const lone = new Upstreams({ localHttp: "http://node.invalid", archive: [] }, { fetchImpl: reply({ jsonrpc: "2.0", id: 0, result: "0x5" }) });
    const answers = await lone.local([{ jsonrpc: "2.0", id: 0, method: "eth_chainId" }, { jsonrpc: "2.0", id: 1, method: "eth_blockNumber" }]);
    assert.deepEqual(answers.map(a => a.error?.code), [-32603, -32603]);
    // A provider's own error page with an HTTP error status is a failure, not an answer.
    const page = new Upstreams({ localHttp: "http://node.invalid", archive: ["https://history.invalid"] }, { fetchImpl: reply({ message: "Bad Gateway" }, 502) });
    await assert.rejects(page.archive({ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }), /no history provider/);
  });

  test("answers read at the same time share one memory budget", async () => {
    const reply = async () => new Response(JSON.stringify({ jsonrpc: "2.0", id: 1, result: "0x" + "a".repeat(64) }));
    assert.equal((await postJson("http://node.invalid", {}, { fetchImpl: reply })).result.length, 66);
    assert.equal(readingNow(), 0, "nothing stays counted after an answer");
    const budget = LIMITS.readingBytes;
    LIMITS.readingBytes = 16;
    try {
      await assert.rejects(postJson("http://node.invalid", {}, { fetchImpl: reply }), GateBusy);
    } finally {
      LIMITS.readingBytes = budget;
    }
    assert.equal(readingNow(), 0, "nor after a refusal");
  });

  test("when every provider fails the client gets a clear error", async () => {
    const c = await core();
    archiveBehaviour.a = "429";
    archiveBehaviour.b = "down";
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }]);
    assert.equal(r.error.code, -32000);
    archiveBehaviour.a = "ok";
    archiveBehaviour.b = "ok";
  });

  test("an oversized answer is the client's error, not a reason to use history", async () => {
    const huge = await fakeNode(call => (call.method === "eth_getBlockByNumber" && call.params[0] === "latest"
      ? localHandler(call) : { result: "y".repeat(LIMITS.responseBytes + 1) }));
    const c = await core({ localUrl: huge.url });
    archiveA.seen.length = 0;
    const [r] = await c.handle([{ jsonrpc: "2.0", id: 1, method: "eth_getBlockByNumber", params: ["0x1", true] }]);
    assert.equal(r.error.code, -32005);
    assert.match(r.error.message, /too large/);
    assert.equal(archiveA.seen.length, 0);
    huge.server.closeAllConnections();
    huge.server.close();
  });

  test("our node down: reads go to history, filters wait", async () => {
    const c = await core({ localUrl: "http://127.0.0.1:9" });
    assert.equal(c.up.healthy, false);
    const out = await c.handle([
      { jsonrpc: "2.0", id: 1, method: "eth_blockNumber" },
      { jsonrpc: "2.0", id: 2, method: "eth_newBlockFilter" },
    ]);
    assert.equal(out[0].result, "archiveA:eth_blockNumber");
    assert.equal(out[1].error.code, -32000);
  });

  test("notifications get no answer, refused calls keep their id", async () => {
    const c = await core();
    const out = await c.handle([
      { jsonrpc: "2.0", method: "eth_blockNumber" },
      { jsonrpc: "2.0", id: 5, method: "trace_block", params: ["latest"] },
    ]);
    assert.equal(out.length, 1);
    assert.equal(out[0].id, 5);
    assert.equal(out[0].error.code, -32601);
  });
});

describe("HTTP gateway", () => {
  let local, archive, gw, base;
  const captured = [];
  const realWrite = process.stdout.write.bind(process.stdout);
  before(async () => {
    local = await fakeNode(localHandler);
    archive = await fakeNode(call => ({ result: `archive:${call.method}` }));
    const net = { key: "test", name: "Test", chainId: 57073, host: "rpc.example.test", localHttp: local.url, localWs: "ws://127.0.0.1:9", archive: [archive.url], explorer: "https://inkexplorer.xyz" };
    const up = new Upstreams(net);
    await up.checkLocal();
    gw = createGateway(net, { upstreams: up, limits: new ClientLimits({ perSecond: 1, burst: 30 }) });
    await new Promise(r => gw.server.listen(0, "127.0.0.1", r));
    base = `http://127.0.0.1:${gw.server.address().port}`;
    process.stdout.write = (chunk, ...rest) => {
      captured.push(String(chunk));
      return realWrite(chunk, ...rest);
    };
  });
  after(() => {
    process.stdout.write = realWrite;
    gw.server.close();
    clearInterval(gw.hub.heartbeat);
    local.server.close();
    archive.server.close();
  });

  const post = (body, headers = {}) => fetch(base + "/", { method: "POST", headers: { "content-type": "application/json", ...headers }, body: typeof body === "string" ? body : JSON.stringify(body) });

  test("CORS preflight and headers", async () => {
    const pre = await fetch(base + "/", { method: "OPTIONS", headers: { origin: "https://chainlist.org", "access-control-request-method": "POST", "access-control-request-headers": "content-type, x-client-version" } });
    assert.equal(pre.status, 204);
    assert.equal(pre.headers.get("access-control-allow-origin"), "*");
    assert.equal(pre.headers.get("access-control-allow-headers"), "content-type, x-client-version");
    const res = await post({ jsonrpc: "2.0", id: 1, method: "eth_chainId" }, { origin: "https://chainlist.org", "cf-connecting-ip": "198.51.100.1" });
    assert.equal(res.headers.get("access-control-allow-origin"), "*");
    assert.equal(res.headers.get("cache-control"), "no-store");
    assert.equal((await res.json()).id, 1);
  });

  test("oversized bodies are refused with 413", async () => {
    const res = await post("x".repeat(LIMITS.bodyBytes + 10), { "cf-connecting-ip": "198.51.100.2" });
    assert.equal(res.status, 413);
  });

  test("rate limit answers 429 with Retry-After, per client", async () => {
    const ip = { "cf-connecting-ip": "198.51.100.3" };
    const batch = new Array(30).fill(0).map((_, i) => ({ jsonrpc: "2.0", id: i, method: "eth_chainId" }));
    assert.equal((await post(batch, ip)).status, 200);
    const limited = await post({ jsonrpc: "2.0", id: 1, method: "eth_chainId" }, ip);
    assert.equal(limited.status, 429);
    assert.ok(Number(limited.headers.get("retry-after")) >= 1);
    assert.equal((await limited.json()).error.code, -32005);
    const other = await post({ jsonrpc: "2.0", id: 1, method: "eth_chainId" }, { "cf-connecting-ip": "198.51.100.4" });
    assert.equal(other.status, 200, "another client is not affected");
  });

  test("IPv6 clients are limited per /64", () => {
    assert.equal(limitKeyOf("2001:db8:1:2:aaaa::1"), "2001:db8:1:2::/64");
    assert.equal(limitKeyOf("2001:db8:1:2:bbbb:cccc:dddd:eeee"), "2001:db8:1:2::/64");
    assert.equal(limitKeyOf("2001:db8::5"), "2001:db8:0:0::/64");
    assert.equal(limitKeyOf("::ffff:203.0.113.5"), "203.0.113.5");
    assert.equal(limitKeyOf("203.0.113.5"), "203.0.113.5");
  });

  test("an oversized chunked body still gets its 413", async () => {
    const big = "x".repeat(LIMITS.bodyBytes + 10);
    const stream = new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode(big)); c.close(); } });
    const res = await fetch(base + "/", { method: "POST", body: stream, duplex: "half", headers: { "content-type": "application/json", "cf-connecting-ip": "198.51.100.20" } });
    assert.equal(res.status, 413);
  });

  test("the client address header is only trusted from this host", () => {
    const fake = (peer, header) => ({ socket: { remoteAddress: peer }, headers: header ? { "cf-connecting-ip": header } : {} });
    assert.equal(clientAddress(fake("127.0.0.1", "203.0.113.9")), "203.0.113.9");
    assert.equal(clientAddress(fake("10.0.0.5", "203.0.113.9")), "10.0.0.5");
    assert.equal(clientAddress(fake("127.0.0.1", "not-an-ip")), "127.0.0.1");
  });

  test("pages are self-contained, strict and untransformable", async () => {
    for (const path of ["/", "/privacy"]) {
      const res = await fetch(base + path);
      assert.equal(res.status, 200);
      const csp = res.headers.get("content-security-policy");
      assert.match(csp, /default-src 'none'/);
      assert.match(res.headers.get("cache-control"), /no-transform/);
      assert.equal(res.headers.get("referrer-policy"), "no-referrer");
      const html = await res.text();
      assert.doesNotMatch(html, /<script[^>]+src=|<link[^>]+stylesheet|@import|googleapis|google-analytics|googletagmanager|cloudflareinsights|beacon\.min\.js|<iframe|<img[^>]+src="http/i);
      assert.doesNotMatch(html, / style="/, "inline style attributes would break the CSP");
      for (const m of html.matchAll(/<(script|style) nonce="([^"]+)"/g)) assert.ok(csp.includes(m[2]));
    }
    const healthRes = await fetch(base + "/health");
    assert.equal(healthRes.status, 200);
    const health = await healthRes.json();
    assert.equal(health.status, "ok");
    assert.equal(health.chainId, 57073);
  });

  test("nothing about the client reaches the output", async () => {
    await post({ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0x1234567890abcdef1234567890abcdef12345678", "latest"] }, { "cf-connecting-ip": "192.0.2.77", "user-agent": "secret-agent" });
    await post("{broken", { "cf-connecting-ip": "192.0.2.77" });
    const output = captured.join("");
    assert.doesNotMatch(output, /192\.0\.2\.77|1234567890abcdef|secret-agent/);
  });

  test("refusals are marked as answered by the gateway", async () => {
    const res = await post({ jsonrpc: "2.0", id: 1, method: "admin_peers" }, { "cf-connecting-ip": "198.51.100.30" });
    assert.equal(res.headers.get("x-rpc-served-by"), "gateway");
  });

  test("history requests carry an honest served-by header", async () => {
    const res = await post({ jsonrpc: "2.0", id: 1, method: "eth_getBalance", params: ["0xabc", "0x1"] }, { "cf-connecting-ip": "198.51.100.9" });
    assert.equal(res.headers.get("x-rpc-served-by"), "history");
    assert.equal((await res.json()).result, "archive:eth_getBalance");
  });
});

test("page builders do not throw for both networks", () => {
  for (const key of ["ink", "ink-sepolia"]) {
    const net = { key, name: key, chainId: 1, host: "h", archive: ["https://ink.drpc.org"], explorer: "https://inkexplorer.xyz" };
    assert.ok(landingPage(net).html.length > 1000);
    assert.ok(privacyPage(net).html.includes("HMAC-SHA256"));
  }
});

describe("WebSocket gateway", () => {
  let local, archive, node, gw, base;
  const nodeSockets = new Set();
  before(async () => {
    local = await fakeNode(localHandler);
    archive = await fakeNode(call => ({ result: `archive:${call.method}` }));
    // A fake node socket: answers eth_subscribe with an id and pushes one notification for it.
    node = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    node.on("connection", socket => {
      nodeSockets.add(socket);
      socket.on("close", () => nodeSockets.delete(socket));
      socket.on("message", data => {
        const call = JSON.parse(String(data));
        if (call.method === "eth_subscribe") {
          const id = "0xsub" + call.id;
          socket.send(JSON.stringify({ jsonrpc: "2.0", id: call.id, result: id }));
          setTimeout(() => socket.send(JSON.stringify({ jsonrpc: "2.0", method: "eth_subscription", params: { subscription: id, result: { number: "0x1" } } })), 10);
        } else if (call.method === "eth_unsubscribe") {
          socket.send(JSON.stringify({ jsonrpc: "2.0", id: call.id, result: true }));
        }
      });
    });
    await new Promise(r => node.on("listening", r));
    const net = { key: "test", name: "Test", chainId: 57073, host: "rpc.example.test", localHttp: local.url, localWs: `ws://127.0.0.1:${node.address().port}`, archive: [archive.url], explorer: "https://inkexplorer.xyz" };
    const up = new Upstreams(net);
    await up.checkLocal();
    gw = createGateway(net, { upstreams: up });
    await new Promise(r => gw.server.listen(0, "127.0.0.1", r));
    base = `ws://127.0.0.1:${gw.server.address().port}/`;
  });
  after(() => {
    gw.server.close();
    clearInterval(gw.hub.heartbeat);
    node.close();
    local.server.close();
    archive.server.close();
  });

  // Opens a client socket and collects every message it receives.
  async function open() {
    const socket = new WebSocket(base);
    const inbox = [];
    const waiters = [];
    socket.on("message", data => {
      inbox.push(JSON.parse(String(data)));
      waiters.splice(0).forEach(w => w());
    });
    await new Promise((resolve, reject) => socket.once("open", resolve).once("error", reject));
    const next = async (predicate = () => true) => {
      for (;;) {
        const i = inbox.findIndex(predicate);
        if (i >= 0) return inbox.splice(i, 1)[0];
        await new Promise((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("no message")), 3000);
          waiters.push(() => { clearTimeout(timer); resolve(); });
        });
      }
    };
    return { socket, next, send: body => socket.send(JSON.stringify(body)) };
  }

  test("plain calls use the same path as HTTP", async () => {
    const c = await open();
    c.send([{ jsonrpc: "2.0", id: 1, method: "eth_chainId" }, { jsonrpc: "2.0", id: 2, method: "debug_traceTransaction", params: [] }]);
    const answer = await c.next();
    assert.equal(answer[0].result, "local:eth_chainId");
    assert.equal(answer[1].error.code, -32601);
    c.socket.close();
  });

  test("subscriptions are forwarded, notified and removed", async () => {
    const c = await open();
    c.send({ jsonrpc: "2.0", id: "s", method: "eth_subscribe", params: ["newHeads"] });
    const subscribed = await c.next(m => m.id === "s");
    assert.match(subscribed.result, /^0xsub/);
    const note = await c.next(m => m.method === "eth_subscription");
    assert.equal(note.params.subscription, subscribed.result);
    c.send({ jsonrpc: "2.0", id: "u", method: "eth_unsubscribe", params: [subscribed.result] });
    assert.equal((await c.next(m => m.id === "u")).result, true);
    c.send({ jsonrpc: "2.0", id: "bad", method: "eth_subscribe", params: ["everything"] });
    assert.equal((await c.next(m => m.id === "bad")).error.code, -32602);
    c.socket.close();
  });

  test("binary frames are refused without closing the socket", async () => {
    const c = await open();
    c.socket.send(Buffer.from([1, 2, 3]), { binary: true });
    assert.equal((await c.next()).error.code, -32700);
    c.send({ jsonrpc: "2.0", id: 9, method: "eth_blockNumber" });
    assert.ok((await c.next(m => m.id === 9)).result);
    c.socket.close();
  });

  test("a socket holds at most the allowed number of subscriptions", async () => {
    const c = await open();
    for (let i = 0; i < LIMITS.subscriptionsPerSocket; i++) {
      c.send({ jsonrpc: "2.0", id: i, method: "eth_subscribe", params: ["newHeads"] });
      await c.next(m => m.id === i);
    }
    c.send({ jsonrpc: "2.0", id: "over", method: "eth_subscribe", params: ["newHeads"] });
    assert.equal((await c.next(m => m.id === "over")).error.code, -32005);
    c.socket.close();
  });

  test("one batch cannot open more subscriptions than allowed", async () => {
    const c = await open();
    const extra = 5;
    c.send(Array.from({ length: LIMITS.subscriptionsPerSocket + extra }, (_, i) => ({ jsonrpc: "2.0", id: i, method: "eth_subscribe", params: ["newHeads"] })));
    const answers = await c.next(m => Array.isArray(m));
    assert.equal(answers.filter(a => typeof a.result === "string").length, LIMITS.subscriptionsPerSocket);
    assert.equal(answers.filter(a => a.error?.code === -32005).length, extra);
    c.socket.close();
  });

  test("an internal failure answers the client and keeps the process alive", async () => {
    const c = await open();
    const original = gw.core.handleAligned;
    gw.core.handleAligned = async () => { throw new Error("unexpected"); };
    try {
      c.send({ jsonrpc: "2.0", id: 1, method: "eth_chainId" });
      assert.equal((await c.next()).error.code, -32603);
    } finally {
      gw.core.handleAligned = original;
    }
    c.send({ jsonrpc: "2.0", id: 2, method: "eth_chainId" });
    assert.equal((await c.next(m => m.id === 2)).result, "local:eth_chainId");
    c.socket.close();
  });

  test("a node restart closes the client socket with 1012 so it reconnects", async () => {
    const c = await open();
    c.send({ jsonrpc: "2.0", id: 1, method: "eth_subscribe", params: ["newHeads"] });
    await c.next(m => m.id === 1);
    const closed = new Promise(resolve => c.socket.once("close", code => resolve(code)));
    for (const socket of nodeSockets) socket.terminate();
    assert.equal(await closed, 1012);
  });
});
