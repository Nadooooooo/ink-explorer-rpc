# Ink Explorer RPC

Free, privacy-first public JSON-RPC for Ink, served from Ink Explorer's own nodes.

| Network | HTTPS | WebSocket | Chain ID |
|---|---|---|---|
| Ink | `https://rpc.inkexplorer.xyz` | `wss://rpc.inkexplorer.xyz` | 57073 |
| Ink Sepolia | `https://rpc-sepolia.inkexplorer.xyz` | `wss://rpc-sepolia.inkexplorer.xyz` | 763373 |

No API key, no account, no logs. Privacy policy: <https://rpc.inkexplorer.xyz/privacy>.

## What it does

```
client ── Cloudflare (TLS, DDoS) ── tunnel ── gateway (this repo, 127.0.0.1) ─┬─ our op-reth node (recent blocks)
                                                                              └─ dRPC / PublicNode (older history, our node in maintenance)
```

- **Our node first.** Every call goes to our own op-reth node in one batch. It keeps state, receipts
  and logs for about the last 10,000 blocks.
- **Complete history.** When the node answers "pruned", the call is relayed to a history provider
  (dRPC, then PublicNode). The relay carries no client IP, header or identifier. A receipt is only
  looked up there when our node has confirmed that the transaction exists and is older than its window,
  so unknown or pending hashes never leave our server.
- **Maintenance without downtime.** If our node is unreachable or more than 60 s behind, reads go to
  the history providers. Filters and subscriptions, which live on our node, ask the client to retry.
- **WebSocket.** `eth_subscribe` (newHeads, logs, newPendingTransactions, syncing) over one upstream
  socket per client. Other calls on the socket use the same path as HTTP.
- **Only safe methods.** Reads, `eth_sendRawTransaction`, filters and subscriptions. No debug_,
  trace_, txpool_, admin_, personal_ or signing methods.

## Limits

| | |
|---|---|
| Rate | 50 calls/s per client, burst 250. eth_getLogs counts 5, eth_call 2, … (`src/config.mjs`) |
| Batch | 100 calls, 1 MiB |
| eth_getLogs | 10,000 blocks per query |
| In flight | 24 per client; 64 on our node and 12 on history providers in total |
| WebSocket | 20 connections per client, 50 subscriptions per connection, 2,000 connections in total |

A limit gives HTTP 429 with `Retry-After`, or JSON-RPC error `-32005` on a socket.

## Privacy by construction

- The client address (Cloudflare's `CF-Connecting-IP`, trusted only from loopback) is turned at once
  into `HMAC-SHA256(random key, address)`. The key lives only in memory and is replaced every 24 hours.
  Counters are dropped after 10 idle minutes. Nothing is ever written to disk.
- The process prints only totals every 10 minutes. A test asserts that no address, wallet or user
  agent reaches its output.
- The pages carry no external resource and a strict CSP. They send `Cache-Control: no-transform`, so
  Cloudflare does not inject its analytics beacon. Network Error Logging is off for the zone.
- `x-rpc-served-by: node | history | mixed | gateway` tells each client who answered (`gateway`: refused by a limit or the method list).

## Run

```sh
npm ci
npm test                                   # 30 tests, no network needed
node src/server.mjs                        # 127.0.0.1:8750 (Ink) and :8751 (Ink Sepolia)
node scripts/live-check.mjs https://rpc.inkexplorer.xyz 57073 [--rate-limit]
```

Environment overrides: `RPC_PORT_INK`, `RPC_PORT_INK_SEPOLIA`, `LOCAL_HTTP_INK`, `LOCAL_WS_INK`,
`LOCAL_HTTP_INK_SEPOLIA`, `LOCAL_WS_INK_SEPOLIA`, `ARCHIVE_INK`, `ARCHIVE_INK_SEPOLIA` (comma-separated),
`CONTACT_URL`, `SOURCE_URL`.

## Operations (this host)

- Units (user systemd, linger on): `ink-public-rpc.service` (gateway) and `ink-public-rpc-tunnel.service`
  (cloudflared, remotely-managed tunnel `ink-public-rpc`, token in `~/.config/ink-public-rpc/tunnel-token`,
  readiness on `127.0.0.1:20291/ready`). Copies in `deploy/`.
- `/home/ubuntu/ink-node/guard` restarts the gateway after two failed health checks and the tunnel
  after three (2-minute timer, rate-limited).
- Cloudflare: proxied CNAMEs `rpc` and `rpc-sepolia` → the tunnel. One page rule `rpc*.inkexplorer.xyz/*`
  turns off the browser integrity check and challenges (JSON-RPC clients cannot solve them), cache and
  HTML rewriting.
- Status: `curl -s 127.0.0.1:8750/health`, `journalctl --user -u ink-public-rpc -u ink-public-rpc-tunnel`.

## License

MIT
