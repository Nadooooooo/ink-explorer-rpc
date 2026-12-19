# Ink Explorer RPC

Free, privacy-first public JSON-RPC for [Ink](https://inkonchain.com), served from Ink Explorer's own nodes.

| Network | HTTPS | WebSocket | Chain ID |
|---|---|---|---|
| Ink | `https://rpc.inkexplorer.xyz` | `wss://rpc.inkexplorer.xyz` | 57073 |
| Ink Sepolia | `https://rpc-sepolia.inkexplorer.xyz` | `wss://rpc-sepolia.inkexplorer.xyz` | 763373 |

No API key, no account, no request logs. Privacy policy: <https://rpc.inkexplorer.xyz/privacy>.

```sh
curl -s https://rpc.inkexplorer.xyz -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}'
```

This repository is the gateway that runs behind those URLs, published so anyone can check that the
privacy policy describes what the code does.

## How a request is served

```
client ── Cloudflare (TLS, DDoS) ── tunnel ── gateway (127.0.0.1) ─┬─ our op-reth node (recent blocks)
                                                                   └─ dRPC, then PublicNode (older history,
                                                                      or everything while our node is down)
```

1. **Checked first.** `src/policy.mjs` refuses anything outside the public policy (method list, shape
   of the parameters, `eth_getLogs` range, transaction size) before any node is contacted.
2. **Our node first.** Accepted calls go to our own op-reth node as one batch. It is a full node that
   keeps state, receipts and logs for about the last 10,000 blocks.
3. **Complete history.** When our node answers "pruned", the call is relayed to a history provider
   (dRPC, then PublicNode). The relay carries the JSON-RPC method and parameters only: no client
   IP, header or identifier. A receipt is only looked up there when our node has confirmed that the
   transaction exists and is older than its window, so unknown or pending hashes never leave our server.
4. **Maintenance without downtime.** If our node is unreachable or its head is more than 60 s old,
   reads go to the history providers. Filters and subscriptions, which only exist on our node, ask the
   client to retry in a few minutes.
5. **Honest answers.** `x-rpc-served-by: node | history | mixed | gateway` tells each client who
   answered (`gateway`: refused by a limit or by the method list).

The WebSocket endpoint takes the same calls plus `eth_subscribe` (`newHeads`, `logs`,
`newPendingTransactions`, `syncing`); each client connection gets its own upstream socket to our node.

Methods: reads, `eth_sendRawTransaction`, filters and subscriptions. No `debug_`, `trace_`, `txpool_`,
`admin_`, `personal_` or signing methods. The full list is `ALLOWED_METHODS` in `src/config.mjs`.

## Limits

| | |
|---|---|
| Rate | 50 calls/s per client, burst 250. `eth_getLogs` counts 5, `eth_call` 2, … (`WEIGHTS` in `src/config.mjs`) |
| Batch | 100 calls, 1 MiB, at most 10 `eth_getLogs` / receipt calls |
| `eth_getLogs` | 10,000 blocks per query |
| Answer size | 8 MiB per call or batch: narrow the query beyond |
| In flight | 24 per client; 64 on our node and 12 on history providers in total |
| WebSocket | 20 connections per client, 50 subscriptions per connection, 2,000 connections in total |

A limit answers HTTP 429 with `Retry-After`, or JSON-RPC error `-32005` on a socket. IPv6 clients are
limited per /64.

## Privacy by construction

| Claim in the policy | Where it is enforced | Test |
|---|---|---|
| The address is never stored | `ClientKeys` in `src/limits.mjs`: `HMAC-SHA256(random key, address)`; the key lives in memory and is replaced every 24 h | `client keys are hashed and change when the key rotates` |
| Counters are forgotten | `ClientLimits.sweep()`: dropped after 10 idle minutes | `idle clients are forgotten` |
| No request logs | `src/server.mjs` prints only totals every 10 minutes | `nothing about the client reaches the output` |
| Nothing about the client goes upstream | `HEADERS` in `src/upstream.mjs` is the only header set; bodies are rebuilt from method + params | `pruned state goes to the first history provider, without client headers` |
| Unknown hashes stay here | `RpcCore.needsHistory()` in `src/rpc.mjs` | `old receipts are fetched from history, unknown hashes never leave our node` |
| No trackers on the pages | `src/pages.mjs`: no external resource, strict CSP, `Cache-Control: no-transform` so the CDN cannot inject a beacon | `pages are self-contained, strict and untransformable` |
| The client IP header cannot be forged | `clientAddress()` trusts `CF-Connecting-IP` only from loopback | `the client address header is only trusted from this host` |

The landing page and the policy are generated from `src/config.mjs`, the same values the code enforces.

## Code map

| File | Role |
|---|---|
| `src/config.mjs` | Every setting: limits, weights, networks, method lists |
| `src/policy.mjs` | Pure checks on calls and payloads, error codes, "pruned" and "overloaded" detection |
| `src/limits.mjs` | Client keys (HMAC), token buckets, concurrency gates |
| `src/upstream.mjs` | Our node (health, batches) and the history providers (failover, cool-down) |
| `src/rpc.mjs` | Routing of one request: node first, history for what it no longer keeps |
| `src/ws.mjs` | WebSocket endpoint and subscriptions |
| `src/server.mjs` | HTTP server, CORS, `/health`, pages, startup |
| `src/pages.mjs` | Landing page and privacy policy |
| `test/gateway.test.mjs` | Unit and integration tests with fake nodes (no network needed) |
| `scripts/live-check.mjs` | End-to-end check of a deployed endpoint |
| `deploy/` | systemd user units for the gateway and the Cloudflare tunnel |

## Development

Node.js 22.12 or newer.

```sh
npm ci
npm run check      # type check of the JSDoc annotations (TypeScript, no build step)
npm test           # unit + integration tests, no network needed
npm run coverage   # same, with a coverage table
npm start          # 127.0.0.1:8750 (Ink) and :8751 (Ink Sepolia)
node scripts/live-check.mjs https://rpc.inkexplorer.xyz 57073 [--rate-limit]
```

Environment overrides: `RPC_PORT_INK`, `RPC_PORT_INK_SEPOLIA`, `LOCAL_HTTP_INK`, `LOCAL_WS_INK`,
`LOCAL_HTTP_INK_SEPOLIA`, `LOCAL_WS_INK_SEPOLIA`, `ARCHIVE_INK`, `ARCHIVE_INK_SEPOLIA`
(comma-separated, tried in order), `CONTACT_URL`, `SOURCE_URL`.

See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request, and [SECURITY.md](SECURITY.md)
to report a vulnerability privately.

## Deployment

- Two systemd user units (`deploy/`): the gateway, and `cloudflared` running a remotely managed tunnel
  that maps each public host to its loopback port. The gateway listens on 127.0.0.1 only.
- Cloudflare: one page rule for `rpc*.inkexplorer.xyz/*` turns off the browser integrity
  check and challenges (JSON-RPC clients cannot solve them), caching and HTML rewriting. Network Error
  Logging is off for the zone.
- An external watchdog polls `/health` and restarts the gateway after two failed checks and the tunnel
  after three.
- Status: `curl -s 127.0.0.1:8750/health`, `journalctl --user -u ink-public-rpc -u ink-public-rpc-tunnel`.

## License

[MIT](LICENSE)
