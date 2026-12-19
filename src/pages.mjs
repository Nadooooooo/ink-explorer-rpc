// @ts-check
// Landing page and privacy policy. Self-contained: no external font, script, image or analytics.
// Every figure on them (limits, providers, history window) is read from config.mjs, the same values
// the gateway enforces, so the published policy cannot drift from the code.
import { randomBytes } from "node:crypto";
import { CONTACT_URL, LIMITS, LOCAL_HISTORY_BLOCKS, NETWORKS, POLICY_VERSION, SOURCE_URL, archiveLabel, ARCHIVE_NAMES } from "./config.mjs";

const esc = value => String(value).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const fmt = n => Number(n).toLocaleString("en-US");

/**
 * Headers of both HTML pages. The CSP allows only this response's own inline style and script
 * (by nonce) and same-origin fetches (the live status on the landing page).
 * @param {string} nonce  fresh per response
 * @returns {Record<string, string>}
 */
export function securityHeaders(nonce) {
  return {
    "content-security-policy": [
      "default-src 'none'",
      `script-src 'nonce-${nonce}'`,
      `style-src 'nonce-${nonce}'`,
      "img-src data:",
      "connect-src 'self'",
      "base-uri 'none'",
      "form-action 'none'",
      "frame-ancestors 'none'",
    ].join("; "),
    "referrer-policy": "no-referrer",
    "x-content-type-options": "nosniff",
    "permissions-policy": "interest-cohort=(), browsing-topics=(), camera=(), microphone=(), geolocation=()",
    "cross-origin-opener-policy": "same-origin",
    // no-transform: the CDN must not inject anything (analytics beacons, script rewriting) into these pages.
    "cache-control": "no-store, no-transform",
  };
}

const STYLE = `
:root{--ink:#6f32ff;--ink-soft:#eee6ff;--bg:#fafafa;--card:#fff;--text:#181124;--muted:#5d566b;--line:#e7e3ef;--ok:#138a5e;--warn:#b25b00}
@media (prefers-color-scheme:dark){:root{--bg:#120d1b;--card:#1b1527;--text:#f4f0fb;--muted:#b3a9c6;--line:#2d2540;--ink-soft:#2a1d4a;--ok:#5fd3a5;--warn:#ffb35c}}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.55 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
main{max-width:860px;margin:0 auto;padding:32px 20px 64px}
header{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:8px}
.logo{width:36px;height:36px;border-radius:10px;background:var(--ink);display:grid;place-items:center;color:#fff;font-weight:800}
h1{font-size:1.6rem;margin:0}.first{margin-top:0}h2{font-size:1.15rem;margin:32px 0 10px}h3{font-size:1rem;margin:20px 0 6px}
p{margin:8px 0}a{color:var(--ink)}@media (prefers-color-scheme:dark){a{color:#b99cff}}
.tabs{display:flex;gap:8px;margin:18px 0}
.tabs a{padding:7px 14px;border-radius:999px;border:1px solid var(--line);text-decoration:none;color:var(--text);font-weight:600}
.tabs a[aria-current]{background:var(--ink);border-color:var(--ink);color:#fff}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px 18px;margin:12px 0}
.row{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:6px 0}
.label{color:var(--muted);min-width:96px;font-size:.92rem}
code,.url{font:14px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;word-break:break-all}
.url{background:var(--ink-soft);padding:6px 10px;border-radius:8px;flex:1;min-width:0}
button{font:inherit;font-weight:600;border:1px solid var(--ink);background:transparent;color:inherit;border-radius:8px;padding:6px 12px;cursor:pointer}
button.primary{background:var(--ink);color:#fff}
button:focus-visible,a:focus-visible{outline:3px solid #b99cff;outline-offset:2px}
.status{display:inline-flex;align-items:center;gap:8px;font-weight:600}
.dot{width:10px;height:10px;border-radius:50%;background:var(--muted)}.dot.ok{background:var(--ok)}.dot.warn{background:var(--warn)}
table{border-collapse:collapse;width:100%;font-size:.95rem}td,th{border-bottom:1px solid var(--line);padding:8px 6px;text-align:left;vertical-align:top}
ul{padding-left:20px}li{margin:4px 0}
.small{font-size:.88rem;color:var(--muted)}
footer{margin-top:40px;font-size:.88rem;color:var(--muted)}
@media (max-width:560px){main{padding:24px 16px 48px}.label{min-width:0;width:100%;margin-bottom:-4px}.url{font-size:13px}}
`;

/**
 * The common HTML document around a page body.
 * @param {{ title: string, description: string, nonce: string, body: string, script?: string }} parts
 * @returns {string}
 */
function shell({ title, description, nonce, body, script = "" }) {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(title)}</title>
<meta name="description" content="${esc(description)}">
<meta name="robots" content="index,follow">
<meta name="referrer" content="no-referrer">
<link rel="icon" href="data:,">
<style nonce="${nonce}">${STYLE}</style>
</head>
<body>
<main>
${body}
<footer>Ink Explorer RPC is run independently by the team behind <a href="https://inkexplorer.xyz">Ink Explorer</a>. It is not operated by Ink or Kraken.</footer>
</main>
${script ? `<script nonce="${nonce}">${script}</script>` : ""}
</body>
</html>`;
}

/**
 * "dRPC and PublicNode", from the network's history providers.
 * @param {import("./config.mjs").Network} net
 */
function providersText(net) {
  return net.archive.map(archiveLabel).join(" or ");
}

/**
 * @param {import("./config.mjs").Network} net
 * @returns {{ html: string, nonce: string }}
 */
export function landingPage(net) {
  const nonce = randomBytes(16).toString("base64");
  const https = `https://${net.host}`;
  const wss = `wss://${net.host}`;
  const tabs = Object.values(NETWORKS).map(n => `<a href="https://${n.host}/"${n.key === net.key ? ' aria-current="page"' : ""}>${esc(n.name)}</a>`).join("");
  const body = `
<header><div class="logo" aria-hidden="true">ink</div><h1>Ink Explorer RPC</h1></header>
<p>Free public JSON-RPC for ${esc(net.name)}, served from our own nodes. No API key, no account, no logs.</p>
<nav class="tabs" aria-label="Network">${tabs}</nav>
<section class="card" aria-labelledby="endpoints">
  <h2 id="endpoints" class="first">${esc(net.name)} endpoints</h2>
  <div class="row"><span class="label">HTTPS</span><code class="url" id="https">${esc(https)}</code><button type="button" data-copy="https">Copy</button></div>
  <div class="row"><span class="label">WebSocket</span><code class="url" id="wss">${esc(wss)}</code><button type="button" data-copy="wss">Copy</button></div>
  <div class="row"><span class="label">Chain ID</span><code>${net.chainId}</code> <span class="small">(0x${net.chainId.toString(16)})</span></div>
  <div class="row"><span class="label">Status</span><span class="status" role="status" aria-live="polite"><span class="dot" id="dot"></span><span id="state">Checking…</span></span></div>
  <div class="row"><button type="button" class="primary" id="add">Add ${esc(net.name)} to wallet</button><span class="small" id="addmsg" role="status"></span></div>
</section>

<h2>Privacy in short</h2>
<ul>
  <li>No request logs, no IP logs, no cookies, no analytics, no accounts or API keys.</li>
  <li>Rate limits use in-memory counters keyed by a salted hash of your IP address. The salt lives only in memory and changes every 24 hours.</li>
  <li>We never link wallet addresses to IP addresses, and never sell data or use it for profiling.</li>
  <li>Your IP address and headers are never passed to anyone. Traffic reaches us through Cloudflare.</li>
</ul>
<p><a href="/privacy">Read the full privacy policy</a></p>

<h2>What it serves</h2>
<table>
<tr><th scope="row">Recent blocks</th><td>From our own ${esc(net.name)} node (op-reth): blocks, transactions, state, receipts and logs of about the last ${fmt(LOCAL_HISTORY_BLOCKS)} blocks.</td></tr>
<tr><th scope="row">Older history</th><td>Relayed without your IP address to ${esc(providersText(net))}, so old state, receipts and logs also work.</td></tr>
<tr><th scope="row">Transactions</th><td><code>eth_sendRawTransaction</code> goes from our node to the ${esc(net.name)} sequencer.</td></tr>
<tr><th scope="row">WebSocket</th><td><code>eth_subscribe</code>: newHeads, logs, newPendingTransactions, syncing.</td></tr>
<tr><th scope="row">Not offered</th><td>debug_, trace_, txpool_, admin_ and signing methods.</td></tr>
</table>

<h2>Fair use limits</h2>
<table>
<tr><th scope="row">Rate</th><td>${LIMITS.perSecond} calls per second per client, bursts up to ${LIMITS.burst} (heavier calls such as eth_getLogs count more)</td></tr>
<tr><th scope="row">Batch</th><td>Up to ${LIMITS.batchItems} calls, ${LIMITS.bodyBytes / 1024 / 1024} MiB per request</td></tr>
<tr><th scope="row">eth_getLogs</th><td>Up to ${fmt(LIMITS.logsBlockRange)} blocks per query</td></tr>
<tr><th scope="row">Answer size</th><td>Up to ${LIMITS.responseBytes / 1024 / 1024} MiB per request: narrow the query beyond</td></tr>
<tr><th scope="row">WebSocket</th><td>${LIMITS.wsPerClient} connections per client, ${LIMITS.subscriptionsPerSocket} subscriptions per connection</td></tr>
</table>
<p class="small">When a limit is reached you get HTTP 429 with a Retry-After header, or JSON-RPC error -32005.</p>
<p class="small">Explorer: <a href="${esc(net.explorer)}">${esc(net.explorer.replace("https://", ""))}</a> · Health: <a href="/health">/health</a>${SOURCE_URL ? ` · <a href="${esc(SOURCE_URL)}">Source code</a>` : ""} · Policy version ${POLICY_VERSION}</p>`;

  const script = `
const chain=${JSON.stringify({ chainId: "0x" + net.chainId.toString(16), chainName: net.name, rpcUrls: [https], nativeCurrency: { name: "Ether", symbol: "ETH", decimals: 18 }, blockExplorerUrls: [net.explorer] })};
for (const b of document.querySelectorAll("[data-copy]")) b.addEventListener("click", async () => {
  const text = document.getElementById(b.dataset.copy).textContent;
  try { await navigator.clipboard.writeText(text); b.textContent = "Copied"; } catch { b.textContent = "Select and copy"; }
  setTimeout(() => { b.textContent = "Copy"; }, 1600);
});
document.getElementById("add").addEventListener("click", async () => {
  const msg = document.getElementById("addmsg");
  if (!window.ethereum) { msg.textContent = "No browser wallet found."; return; }
  try { await window.ethereum.request({ method: "wallet_addEthereumChain", params: [chain] }); msg.textContent = "Added."; }
  catch (e) { msg.textContent = e && e.code === 4001 ? "Cancelled." : "Your wallet refused the request."; }
});
async function refresh() {
  const dot = document.getElementById("dot"), state = document.getElementById("state");
  try {
    const h = await (await fetch("/health", { cache: "no-store" })).json();
    const local = h.node && h.node.healthy;
    dot.className = "dot " + (local ? "ok" : "warn");
    state.textContent = local ? "Online · block " + Number(h.node.head).toLocaleString("en-US") : "Online · our node is in maintenance, served by the history providers";
  } catch { dot.className = "dot warn"; state.textContent = "Status unavailable"; }
}
refresh(); setInterval(refresh, 15000);
`;
  return { nonce, html: shell({ title: `${net.name} RPC · Ink Explorer`, description: `Free, private public RPC for ${net.name} (chain ${net.chainId}): HTTPS and WebSocket, no logs, no API key.`, nonce, body, script }) };
}

/**
 * @param {import("./config.mjs").Network} net
 * @returns {{ html: string, nonce: string }}
 */
export function privacyPage(net) {
  const nonce = randomBytes(16).toString("base64");
  const providers = [...new Set(Object.values(NETWORKS).flatMap(n => n.archive.map(archiveLabel)))];
  const providerLinks = providers.map(name => {
    const info = Object.values(ARCHIVE_NAMES).find(i => i.name === name);
    return info ? `<a href="${esc(info.privacy)}">${esc(name)}</a>` : esc(name);
  }).join(" and ");
  const hosts = Object.values(NETWORKS).map(n => `<code>${esc(n.host)}</code>`).join(" and ");
  const body = `
<header><div class="logo" aria-hidden="true">ink</div><h1>Privacy policy</h1></header>
<p class="small">Ink Explorer RPC (${hosts}) · Version ${POLICY_VERSION}, effective 18 December 2026</p>

<p>We run this public RPC so anyone can use Ink without handing their activity to a tracker. The rule is simple: we only process what is needed to answer your request, only in memory, and only for as long as it takes.</p>

<h2>What we never do</h2>
<ul>
  <li>We do not log requests, responses, IP addresses, user agents or wallet addresses.</li>
  <li>We do not use cookies, accounts, API keys, fingerprinting, analytics or third-party scripts, including on these pages.</li>
  <li>We do not link IP addresses to wallet addresses or transactions.</li>
  <li>We do not sell or rent data, and do not use it for advertising or profiling. Calls are passed on only as described under “Who else is involved”, without anything that identifies you.</li>
</ul>

<h2>What is processed, and for how long</h2>
<table>
<tr><th scope="row">Your request</th><td>Read in memory to check it against the limits and answer it, then discarded. Never written to disk.</td></tr>
<tr><th scope="row">Your IP address</th><td>Used only for fair-use limits. It is turned at once into a keyed hash (HMAC-SHA256) whose random key exists only in memory and is replaced every 24 hours, so a key cannot be linked to an address or across days. The counter is dropped after 10 minutes without traffic. The address itself is not stored.</td></tr>
<tr><th scope="row">Service counters</th><td>Totals per network, such as the number of calls answered or refused. They contain no IP address, method parameters or wallet address.</td></tr>
<tr><th scope="row">Errors</th><td>Technical errors are recorded without any request content or client information.</td></tr>
</table>

<h2>Who else is involved</h2>
<h3>Cloudflare (network and TLS)</h3>
<p>Traffic reaches our servers through Cloudflare, which terminates TLS and filters attacks. Cloudflare processes connection data such as IP addresses under its own <a href="https://www.cloudflare.com/privacypolicy/">privacy policy</a>. We do not export or keep Cloudflare request logs. The Cloudflare dashboard only shows us aggregate traffic statistics and, for requests its security filters block, sampled details.</p>
<h3>History providers (${providerLinks})</h3>
<p>Our full nodes keep about the last ${fmt(LOCAL_HISTORY_BLOCKS)} blocks of state, receipts and logs. Calls about older blocks, and all calls while our node is briefly in maintenance (a few minutes a week), are relayed by our server to one of these providers. They receive only the JSON-RPC call itself, sent from our server: never your IP address, headers or any identifier of you. A transaction receipt is only looked up there once our own node has confirmed the transaction is older than its window.</p>
<h3>The Ink sequencer</h3>
<p>Transactions you send with <code>eth_sendRawTransaction</code> are forwarded by our node to the sequencer of the network, as with any Ink node. Signed transactions are public once broadcast.</p>

<h2>Public blockchain data</h2>
<p>Everything on a blockchain is public by design. This policy covers what we do with your use of the RPC, not data you publish on-chain.</p>

<h2>Security</h2>
<p>The RPC is reachable only over HTTPS and WSS. The RPC ports of our nodes are not reachable from the internet; only this gateway is (the nodes keep their peer-to-peer port open, as every node must). Only read methods, transaction submission, filters and subscriptions are available.</p>

<h2>Your rights</h2>
<p>Because we keep no personal data, there is nothing we could look up, export or delete about you. If you have a question or think something here is wrong, contact us on <a href="${esc(CONTACT_URL)}">GitHub</a>.</p>
${SOURCE_URL ? `<h2>Check it yourself</h2><p>The gateway that enforces this policy is open source: <a href="${esc(SOURCE_URL)}">${esc(SOURCE_URL.replace("https://", ""))}</a>.</p>` : ""}

<h2>Changes</h2>
<p>Any change to this policy is published here with a new version date before it takes effect.</p>
<p><a href="/">Back to the RPC</a></p>`;
  return { nonce, html: shell({ title: "Privacy policy · Ink Explorer RPC", description: "Ink Explorer RPC keeps no logs and stores no IP addresses. Full privacy policy.", nonce, body }) };
}
