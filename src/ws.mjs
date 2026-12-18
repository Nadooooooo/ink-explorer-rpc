// WebSocket endpoint. Ordinary calls go through the same path as HTTP; subscriptions are carried by
// one upstream socket per client to our own node.
import WebSocket, { WebSocketServer } from "ws";
import { LIMITS } from "./config.mjs";
import { ERR, checkCall, parsePayload, rpcError, weightOf } from "./policy.mjs";

export class SocketHub {
  constructor(net, core, limits, { log = () => {} } = {}) {
    this.net = net;
    this.core = core;
    this.limits = limits;
    this.log = log;
    this.open = 0;
    this.server = new WebSocketServer({ noServer: true, maxPayload: LIMITS.bodyBytes, perMessageDeflate: false, clientTracking: false });
    this.heartbeat = setInterval(() => this.beat(), 30_000);
    this.heartbeat.unref?.();
    this.clients = new Set();
  }

  upgrade(req, socket, head, clientKey) {
    const entry = this.limits.entry(clientKey);
    if (this.open >= LIMITS.wsTotal || entry.sockets >= LIMITS.wsPerClient) {
      socket.end("HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
      return;
    }
    if (!this.core.up.healthy) {
      socket.end("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
      return;
    }
    this.server.handleUpgrade(req, socket, head, client => this.attach(client, clientKey));
  }

  attach(client, clientKey) {
    const entry = this.limits.entry(clientKey);
    entry.sockets++;
    this.open++;
    const state = { client, clientKey, alive: true, upstream: null, upstreamReady: null, nextId: 1, pending: new Map(), subs: new Set(), closed: false };
    this.clients.add(state);
    client.on("pong", () => { state.alive = true; });
    client.on("message", (data, isBinary) => this.onMessage(state, data, isBinary));
    client.on("close", () => this.cleanup(state));
    client.on("error", () => this.cleanup(state));
  }

  cleanup(state) {
    if (state.closed) return;
    state.closed = true;
    this.clients.delete(state);
    this.open--;
    const entry = this.limits.entry(state.clientKey);
    entry.sockets = Math.max(0, entry.sockets - 1);
    if (state.upstream) state.upstream.terminate();
  }

  beat() {
    for (const state of this.clients) {
      if (!state.alive) {
        state.client.terminate();
        continue;
      }
      state.alive = false;
      try {
        state.client.ping();
      } catch {}
    }
  }

  send(state, payload) {
    if (state.closed || state.client.readyState !== WebSocket.OPEN) return;
    if (state.client.bufferedAmount > LIMITS.wsBufferedBytes) {
      state.client.close(1008, "client too slow");
      return;
    }
    state.client.send(JSON.stringify(payload));
  }

  // Opens (once) the upstream socket that carries this client's subscriptions.
  upstreamFor(state) {
    if (state.upstreamReady) return state.upstreamReady;
    state.upstreamReady = new Promise((resolve, reject) => {
      const upstream = new WebSocket(this.net.localWs, { perMessageDeflate: false, maxPayload: 64 * 1024 * 1024, handshakeTimeout: 5000 });
      state.upstream = upstream;
      upstream.on("open", () => resolve(upstream));
      upstream.on("error", () => {
        if (upstream.readyState !== WebSocket.OPEN) state.upstreamReady = null;
        reject(new Error("node socket error"));
      });
      upstream.on("close", () => {
        // Our node restarted: tell the client to reconnect (its subscriptions are gone).
        if (!state.closed) state.client.close(1012, "node restarting, reconnect");
      });
      upstream.on("message", data => this.fromUpstream(state, data));
    });
    return state.upstreamReady;
  }

  fromUpstream(state, data) {
    let message;
    try {
      message = JSON.parse(data.toString());
    } catch {
      return;
    }
    if (message?.method === "eth_subscription") {
      this.send(state, message);
      return;
    }
    const waiting = state.pending.get(message?.id);
    if (!waiting) return;
    state.pending.delete(message.id);
    if (waiting.method === "eth_subscribe" && typeof message.result === "string") state.subs.add(message.result);
    if (waiting.method === "eth_unsubscribe" && message.result === true) state.subs.delete(waiting.subId);
    const response = { jsonrpc: "2.0", id: waiting.id };
    if (message.error) response.error = { code: message.error.code, message: message.error.message };
    else response.result = message.result;
    waiting.resolve(response);
  }

  async subscription(state, call) {
    if (call.method === "eth_subscribe" && state.subs.size >= LIMITS.subscriptionsPerSocket) {
      return rpcError(call.id, ERR.limit, `At most ${LIMITS.subscriptionsPerSocket} subscriptions per connection`);
    }
    let upstream;
    try {
      upstream = await this.upstreamFor(state);
    } catch {
      return rpcError(call.id, ERR.unavailable, "Subscriptions temporarily unavailable");
    }
    const internalId = state.nextId++;
    return new Promise(resolve => {
      const timer = setTimeout(() => {
        state.pending.delete(internalId);
        resolve(rpcError(call.id, ERR.unavailable, "Node did not answer"));
      }, LIMITS.callTimeoutMs);
      state.pending.set(internalId, {
        id: call.id ?? null,
        method: call.method,
        subId: call.params?.[0],
        resolve: response => {
          clearTimeout(timer);
          resolve(response);
        },
      });
      upstream.send(JSON.stringify({ jsonrpc: "2.0", id: internalId, method: call.method, params: call.params || [] }));
    });
  }

  async onMessage(state, data, isBinary) {
    if (isBinary) {
      this.send(state, rpcError(null, ERR.parse, "Binary messages are not supported"));
      return;
    }
    const parsed = parsePayload(data.toString());
    if (parsed.error) {
      this.send(state, parsed.error);
      return;
    }
    const cost = parsed.calls.reduce((sum, call) => sum + weightOf(call?.method), 0);
    const wait = this.limits.take(state.clientKey, cost);
    if (wait) {
      this.core.stats.limited += parsed.calls.length;
      const error = rpcError(null, ERR.limit, `Rate limit reached, retry in ${wait}s`, { retryAfter: wait });
      this.send(state, parsed.batch ? parsed.calls.map(c => ({ ...error, id: c?.id ?? null })) : { ...error, id: parsed.calls[0]?.id ?? null });
      return;
    }
    const entry = this.limits.entry(state.clientKey);
    if (entry.inFlight >= LIMITS.clientInFlight) {
      this.send(state, rpcError(parsed.calls[0]?.id, ERR.limit, "Too many requests in flight"));
      return;
    }
    entry.inFlight++;
    try {
      const subscriptionCalls = [];
      const plain = [];
      parsed.calls.forEach((call, index) => {
        if (call && (call.method === "eth_subscribe" || call.method === "eth_unsubscribe")) subscriptionCalls.push({ call, index });
        else plain.push({ call, index });
      });
      const answers = new Array(parsed.calls.length);
      const [plainAnswers] = await Promise.all([
        plain.length ? this.core.handleAligned(plain.map(p => p.call), { websocket: true }) : [],
        ...subscriptionCalls.map(async ({ call, index }) => {
          const refused = checkCall(call, { websocket: true, head: this.core.up.head ?? 0 });
          this.core.stats.calls++;
          if (refused) this.core.stats.refused++;
          const answer = refused || (await this.subscription(state, call));
          if (Object.hasOwn(call, "id")) answers[index] = answer;
        }),
      ]);
      plain.forEach((p, k) => {
        answers[p.index] = plainAnswers[k];
      });
      const out = answers.filter(Boolean);
      if (!out.length) return;
      this.send(state, parsed.batch ? out : out[0]);
    } finally {
      entry.inFlight--;
    }
  }
}
