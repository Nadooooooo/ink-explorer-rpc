// @ts-check
// WebSocket endpoint. Ordinary calls go through the same path as HTTP (RpcCore); subscriptions are
// carried by one upstream socket per client connection to our own node, opened on the first
// eth_subscribe. Internal ids are used upstream, so clients cannot read or answer each other's calls.
import WebSocket, { WebSocketServer } from "ws";
import { LIMITS } from "./config.mjs";
import { ERR, checkCall, parsePayload, rpcError, weightOf } from "./policy.mjs";

/**
 * One client connection.
 * @typedef {object} SocketState
 * @property {WebSocket} client
 * @property {string} clientKey            hashed client key (see ClientKeys)
 * @property {boolean} alive               answered the last ping
 * @property {WebSocket | null} upstream   socket to our node, opened on the first subscription
 * @property {Promise<WebSocket> | null} upstreamReady
 * @property {number} nextId               next internal id on the upstream socket
 * @property {Map<number, PendingSubscription>} pending  upstream calls waiting for their answer
 * @property {Set<string>} subs            live subscription ids
 * @property {number} subscribing           eth_subscribe calls still waiting for the node
 * @property {boolean} closed
 */

/**
 * @typedef {object} PendingSubscription
 * @property {string | number | null} id  the client's own id
 * @property {string} method
 * @property {unknown} subId              for eth_unsubscribe: the subscription being removed
 * @property {(response: import("./policy.mjs").RpcResponse) => void} resolve
 */

export class SocketHub {
  /**
   * @param {import("./config.mjs").Network} net
   * @param {import("./rpc.mjs").RpcCore} core
   * @param {import("./limits.mjs").ClientLimits} limits
   * @param {{ log?: (level: number, message: string) => void }} [options]
   */
  constructor(net, core, limits, { log = () => {} } = {}) {
    this.net = net;
    this.core = core;
    this.limits = limits;
    this.log = log;
    this.open = 0;
    this.server = new WebSocketServer({ noServer: true, maxPayload: LIMITS.bodyBytes, perMessageDeflate: false, clientTracking: false });
    this.heartbeat = setInterval(() => this.beat(), 30_000);
    this.heartbeat.unref?.();
    /** @type {Set<SocketState>} */
    this.clients = new Set();
  }

  /**
   * Accepts or refuses an HTTP upgrade. Refusals are plain HTTP answers, before any WebSocket exists.
   * @param {import("node:http").IncomingMessage} req
   * @param {import("node:stream").Duplex} socket
   * @param {Buffer} head
   * @param {string} clientKey
   */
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

  /**
   * @param {WebSocket} client
   * @param {string} clientKey
   */
  attach(client, clientKey) {
    const entry = this.limits.entry(clientKey);
    entry.sockets++;
    this.open++;
    /** @type {SocketState} */
    const state = { client, clientKey, alive: true, upstream: null, upstreamReady: null, nextId: 1, pending: new Map(), subs: new Set(), subscribing: 0, closed: false };
    this.clients.add(state);
    client.on("pong", () => { state.alive = true; });
    // onMessage is async: an unexpected failure must answer this client, never become an unhandled
    // rejection (which would stop the whole process under Node's default policy).
    client.on("message", (data, isBinary) => {
      this.onMessage(state, data, isBinary).catch(() => {
        this.core.stats.failed++;
        this.send(state, rpcError(null, ERR.internal, "Internal error"));
      });
    });
    client.on("close", () => this.cleanup(state));
    client.on("error", () => this.cleanup(state));
  }

  /**
   * Releases everything a connection held: its count, its client slot and its upstream socket.
   * Safe to call twice ("close" and "error" can both fire).
   * @param {SocketState} state
   */
  cleanup(state) {
    if (state.closed) return;
    state.closed = true;
    this.clients.delete(state);
    this.open--;
    const entry = this.limits.entry(state.clientKey);
    entry.sockets = Math.max(0, entry.sockets - 1);
    if (state.upstream) state.upstream.terminate();
  }

  /** Every 30 s: drops connections that did not answer the previous ping (dead peers, half-open TCP). */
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

  /**
   * Sends to the client unless it is gone or too slow: a client that does not read its socket would
   * otherwise make the gateway buffer notifications without bound.
   * @param {SocketState} state
   * @param {unknown} payload
   */
  send(state, payload) {
    if (state.closed || state.client.readyState !== WebSocket.OPEN) return;
    if (state.client.bufferedAmount > LIMITS.wsBufferedBytes) {
      state.client.close(1008, "client too slow");
      return;
    }
    state.client.send(JSON.stringify(payload));
  }

  /**
   * Opens (once) the upstream socket that carries this client's subscriptions. A failed attempt is
   * forgotten, so the next eth_subscribe tries again.
   * @param {SocketState} state
   * @returns {Promise<WebSocket>}
   */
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

  /**
   * Routes one upstream message: notifications go straight to the client, answers resolve the
   * pending call with the client's own id.
   * @param {SocketState} state
   * @param {import("ws").RawData} data
   */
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
    if (waiting.method === "eth_unsubscribe" && message.result === true) state.subs.delete(String(waiting.subId));
    /** @type {import("./policy.mjs").RpcResponse} */
    const response = { jsonrpc: "2.0", id: waiting.id };
    if (message.error) response.error = { code: message.error.code, message: message.error.message };
    else response.result = message.result;
    waiting.resolve(response);
  }

  /**
   * Forwards eth_subscribe / eth_unsubscribe to our node over this client's upstream socket.
   * @param {SocketState} state
   * @param {any} call  already accepted by checkCall()
   * @returns {Promise<import("./policy.mjs").RpcResponse>}
   */
  async subscription(state, call) {
    const subscribing = call.method === "eth_subscribe";
    // Calls still waiting for the node count too, or one batch could open any number of them.
    if (subscribing && state.subs.size + state.subscribing >= LIMITS.subscriptionsPerSocket) {
      return rpcError(call.id, ERR.limit, `At most ${LIMITS.subscriptionsPerSocket} subscriptions per connection`);
    }
    if (subscribing) state.subscribing++;
    const settle = () => { if (subscribing) state.subscribing--; };
    let upstream;
    try {
      upstream = await this.upstreamFor(state);
    } catch {
      settle();
      return rpcError(call.id, ERR.unavailable, "Subscriptions temporarily unavailable");
    }
    const internalId = state.nextId++;
    return new Promise(resolve => {
      const timer = setTimeout(() => {
        state.pending.delete(internalId);
        settle();
        resolve(rpcError(call.id, ERR.unavailable, "Node did not answer"));
      }, LIMITS.callTimeoutMs);
      state.pending.set(internalId, {
        id: call.id ?? null,
        method: call.method,
        subId: call.params?.[0],
        resolve: response => {
          clearTimeout(timer);
          settle();
          resolve(response);
        },
      });
      upstream.send(JSON.stringify({ jsonrpc: "2.0", id: internalId, method: call.method, params: call.params || [] }));
    });
  }

  /**
   * One client message: same checks and limits as an HTTP request, then plain calls go through
   * RpcCore and subscription calls through the upstream socket, answered together in the client's order.
   * @param {SocketState} state
   * @param {import("ws").RawData} data
   * @param {boolean} isBinary
   */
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
      /** @type {{ call: any, index: number }[]} */
      const subscriptionCalls = [];
      /** @type {{ call: any, index: number }[]} */
      const plain = [];
      parsed.calls.forEach((call, index) => {
        if (call && (call.method === "eth_subscribe" || call.method === "eth_unsubscribe")) subscriptionCalls.push({ call, index });
        else plain.push({ call, index });
      });
      /** @type {(import("./policy.mjs").RpcResponse | undefined)[]} */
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
