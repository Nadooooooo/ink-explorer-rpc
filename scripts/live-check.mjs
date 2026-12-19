// @ts-check
// End-to-end check of a deployed endpoint, as any user would see it.
//   node scripts/live-check.mjs https://rpc.inkexplorer.xyz 57073
import WebSocket from "ws";

const [base = "https://rpc.inkexplorer.xyz", chainArg = "57073", ...flags] = process.argv.slice(2);
const chainId = Number(chainArg);
const checkRateLimit = flags.includes("--rate-limit");
const results = [];
const timings = [];

async function call(method, params = [], { raw = false, headers = {} } = {}) {
  const started = performance.now();
  const response = await fetch(base + "/", {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(Array.isArray(method) ? method : { jsonrpc: "2.0", id: 1, method, params }),
  });
  timings.push(performance.now() - started);
  const body = await response.json();
  return raw ? { response, body } : body;
}

async function check(name, fn) {
  try {
    const detail = await fn();
    results.push({ name, ok: true, detail });
  } catch (error) {
    results.push({ name, ok: false, detail: error instanceof Error ? error.message : String(error) });
  }
}

function must(condition, message) {
  if (!condition) throw new Error(message);
}

const hex = n => "0x" + n.toString(16);

await check("chain id", async () => {
  const r = await call("eth_chainId");
  must(Number.parseInt(r.result, 16) === chainId, `got ${r.result}`);
  return r.result;
});

let head = 0;
await check("latest block is fresh", async () => {
  const r = await call("eth_getBlockByNumber", ["latest", false]);
  head = Number.parseInt(r.result.number, 16);
  const age = Math.round(Date.now() / 1000 - Number.parseInt(r.result.timestamp, 16));
  must(age < 30, `head is ${age}s old`);
  return `block ${head}, ${age}s old`;
});

await check("batch of 10", async () => {
  const batch = Array.from({ length: 10 }, (_, i) => ({ jsonrpc: "2.0", id: i, method: i % 2 ? "eth_gasPrice" : "eth_blockNumber" }));
  const r = await call(batch);
  must(Array.isArray(r) && r.length === 10 && r.every(x => x.result), "incomplete batch");
  return "10/10";
});

await check("eth_call (L1Block.number)", async () => {
  const r = await call("eth_call", [{ to: "0x4200000000000000000000000000000000000015", data: "0x8381f58a" }, "latest"]);
  must(/^0x[0-9a-f]+$/.test(r.result), JSON.stringify(r).slice(0, 120));
  return `L1 block ${Number.parseInt(r.result, 16)}`;
});

await check("eth_estimateGas", async () => {
  const r = await call("eth_estimateGas", [{ from: "0x4200000000000000000000000000000000000011", to: "0x4200000000000000000000000000000000000011", value: "0x0" }]);
  must(Number.parseInt(r.result, 16) >= 21000, JSON.stringify(r).slice(0, 120));
  return r.result;
});

await check("recent logs (100 blocks)", async () => {
  const r = await call("eth_getLogs", [{ fromBlock: hex(head - 100), toBlock: hex(head) }]);
  must(Array.isArray(r.result), JSON.stringify(r).slice(0, 120));
  return `${r.result.length} logs`;
});

await check("logs range above the limit is refused", async () => {
  const r = await call("eth_getLogs", [{ fromBlock: hex(head - 20_000), toBlock: hex(head) }]);
  must(r.error?.code === -32005, JSON.stringify(r).slice(0, 120));
  return r.error.message;
});

await check("old state through history", async () => {
  const { response, body } = await call("eth_getBalance", ["0x4200000000000000000000000000000000000011", hex(1_000_000)], { raw: true });
  must(typeof body.result === "string", JSON.stringify(body).slice(0, 120));
  return `served by ${response.headers.get("x-rpc-served-by")}`;
});

await check("old logs through history", async () => {
  const from = head - 2_000_000;
  const r = await call("eth_getLogs", [{ fromBlock: hex(from), toBlock: hex(from + 50) }]);
  must(Array.isArray(r.result), JSON.stringify(r).slice(0, 120));
  return `${r.result.length} logs`;
});

await check("old receipt through history", async () => {
  let tx;
  for (let n = head - 3_000_000; !tx && n < head - 2_990_000; n += 1000) {
    tx = (await call("eth_getBlockByNumber", [hex(n), false])).result?.transactions?.[0];
  }
  must(tx, "no transaction found");
  const r = await call("eth_getTransactionReceipt", [tx]);
  must(r.result?.transactionHash === tx, JSON.stringify(r).slice(0, 120));
  return "ok";
});

await check("admin/debug methods are refused", async () => {
  const r = await call("debug_traceTransaction", ["0x" + "0".repeat(64)]);
  must(r.error?.code === -32601, JSON.stringify(r));
  return "refused";
});

await check("invalid raw transaction reaches the node", async () => {
  const r = await call("eth_sendRawTransaction", ["0x02"]);
  must(r.error && r.error.code !== -32601, JSON.stringify(r));
  return r.error.message.slice(0, 60);
});

await check("CORS preflight", async () => {
  const r = await fetch(base + "/", { method: "OPTIONS", headers: { origin: "https://chainlist.org", "access-control-request-method": "POST", "access-control-request-headers": "content-type" } });
  must(r.status === 204 && r.headers.get("access-control-allow-origin") === "*", `status ${r.status}`);
  return "ok";
});

await check("pages and privacy headers", async () => {
  for (const path of ["/", "/privacy", "/health"]) {
    const r = await fetch(base + path);
    must(r.status === 200, `${path} ${r.status}`);
    must(!r.headers.get("nel") && !r.headers.get("report-to"), `${path} carries NEL reporting`);
    const text = await r.text();
    must(!/cloudflareinsights|beacon\.min\.js|googletagmanager|google-analytics/.test(text), `${path} has a tracker`);
    if (path !== "/health") must(/default-src 'none'/.test(r.headers.get("content-security-policy") || ""), `${path} lacks CSP`);
  }
  return "no tracker, no NEL, strict CSP";
});

await check("WebSocket: newHeads and calls", () => new Promise((resolve, reject) => {
  const ws = new WebSocket(base.replace(/^http/, "ws") + "/");
  let heads = 0;
  let chain = null;
  const timer = setTimeout(() => {
    ws.close();
    heads >= 2 && chain ? resolve(`${heads} heads in 6 s`) : reject(new Error(`heads ${heads}, chain ${chain}`));
  }, 6000);
  ws.on("open", () => {
    ws.send(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "eth_subscribe", params: ["newHeads"] }));
    ws.send(JSON.stringify({ jsonrpc: "2.0", id: 2, method: "eth_chainId" }));
  });
  ws.on("message", data => {
    const m = JSON.parse(data.toString());
    if (m.method === "eth_subscription") heads++;
    if (m.id === 2) chain = m.result;
  });
  ws.on("error", error => {
    clearTimeout(timer);
    reject(error);
  });
}));

if (checkRateLimit) {
  await check("rate limit answers 429 + Retry-After", async () => {
    const batch = Array.from({ length: 100 }, (_, i) => ({ jsonrpc: "2.0", id: i, method: "eth_chainId" }));
    /** @type {string | null} */
    let limited = null;
    for (let i = 0; i < 6 && !limited; i++) {
      const r = await fetch(base + "/", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(batch) });
      if (r.status === 429) limited = r.headers.get("retry-after");
      else await r.arrayBuffer();
    }
    must(limited, "never limited");
    return `Retry-After ${limited}s`;
  });
}

const sorted = [...timings].sort((a, b) => a - b);
const median = sorted[Math.floor(sorted.length / 2)];
for (const r of results) console.log(`${r.ok ? "PASS" : "FAIL"}  ${r.name}${r.detail ? ` — ${r.detail}` : ""}`);
console.log(`${results.filter(r => r.ok).length}/${results.length} passed · median HTTP round trip ${median.toFixed(0)} ms over ${timings.length} calls`);
process.exit(results.every(r => r.ok) ? 0 : 1);
