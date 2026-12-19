// @ts-check
// Pure request checks: no I/O, so every rule can be tested without a node.
import { ALLOWED_METHODS, HEAVY, LIMITS, SUBSCRIPTION_KINDS, WEIGHTS, WS_ONLY } from "./config.mjs";

/**
 * A JSON-RPC call as received from a client. Nothing about it is trusted until checkCall() accepts it.
 * @typedef {object} RpcCall
 * @property {string} [jsonrpc]
 * @property {string | number | null} [id]  absent for a notification (no answer expected)
 * @property {string} method
 * @property {unknown[]} [params]
 */

/**
 * @typedef {object} RpcError
 * @property {number} code
 * @property {string} message
 * @property {unknown} [data]
 */

/**
 * A JSON-RPC answer: exactly one of `result` and `error` is present.
 * @typedef {object} RpcResponse
 * @property {"2.0"} jsonrpc
 * @property {string | number | null} id
 * @property {unknown} [result]
 * @property {RpcError} [error]
 */

/** JSON-RPC error codes used by the gateway. -32005 ("limit exceeded") is the de-facto code for rate limits. */
export const ERR = {
  parse: -32700,
  invalidRequest: -32600,
  methodNotFound: -32601,
  invalidParams: -32602,
  internal: -32603,
  limit: -32005,
  unavailable: -32000,
};

/**
 * @param {string | number | null | undefined} id
 * @param {number} code
 * @param {string} message
 * @param {unknown} [data]
 * @returns {RpcResponse}
 */
export function rpcError(id, code, message, data) {
  const error = { code, message };
  if (data !== undefined) error.data = data;
  return { jsonrpc: "2.0", id: id ?? null, error };
}

/**
 * Credits a call spends from the client's bucket (1 unless listed in WEIGHTS).
 * @param {unknown} method
 * @returns {number}
 */
export function weightOf(method) {
  return (typeof method === "string" && WEIGHTS[/** @type {keyof typeof WEIGHTS} */ (method)]) || 1;
}

const TAGS = new Set(["latest", "pending", "safe", "finalized"]);

/**
 * Block tag or number → block number, given the current head.
 * @param {unknown} value  "latest", "0x1a", { blockNumber: "0x1a" }, a block hash…
 * @param {number} head
 * @returns {number | null} null when the value does not name a block by number (a hash, a bad value)
 */
export function blockNumberOf(value, head) {
  if (value === undefined || value === null) return head;
  if (typeof value === "string") {
    if (TAGS.has(value)) return head;
    if (value === "earliest") return 0;
    if (/^0x[0-9a-fA-F]{1,16}$/.test(value)) return Number.parseInt(value, 16);
    return null;
  }
  if (typeof value === "object" && typeof (/** @type {any} */ (value).blockNumber) === "string") {
    return blockNumberOf(/** @type {any} */ (value).blockNumber, head);
  }
  return null;
}

/**
 * Checks one call against the public policy: allowed method, shape of the parameters, log range,
 * transaction size, subscription kind.
 * @param {any} call  anything the client sent as one element
 * @param {{ websocket: boolean, head: number }} context
 * @returns {RpcResponse | null} null when the call may go on, otherwise the error to answer
 */
export function checkCall(call, { websocket, head }) {
  if (!call || typeof call !== "object" || Array.isArray(call)) {
    return rpcError(null, ERR.invalidRequest, "Invalid request");
  }
  const { id, method, params } = call;
  if (call.jsonrpc !== undefined && call.jsonrpc !== "2.0") return rpcError(id, ERR.invalidRequest, "jsonrpc must be \"2.0\"");
  if (id !== undefined && id !== null && typeof id !== "string" && typeof id !== "number") {
    return rpcError(null, ERR.invalidRequest, "Invalid id");
  }
  if (typeof method !== "string" || method.length > 64) return rpcError(id, ERR.invalidRequest, "Invalid method");
  if (!ALLOWED_METHODS.has(method)) {
    return rpcError(id, ERR.methodNotFound, `Method ${method.replace(/[^\w]/g, "")} is not available on this public endpoint`);
  }
  if (WS_ONLY.has(method) && !websocket) {
    return rpcError(id, ERR.methodNotFound, `${method} needs a WebSocket connection (wss://)`);
  }
  if (params !== undefined && !Array.isArray(params)) return rpcError(id, ERR.invalidParams, "params must be an array");
  const p = params || [];

  if (method === "eth_getLogs" || method === "eth_newFilter") {
    const filter = p[0];
    if (!filter || typeof filter !== "object") return rpcError(id, ERR.invalidParams, "Missing filter object");
    // Nodes read `blockHash: null` as "no block hash": the range check must apply to it too.
    if (filter.blockHash == null) {
      const from = blockNumberOf(filter.fromBlock ?? "latest", head);
      const to = blockNumberOf(filter.toBlock ?? "latest", head);
      if (from === null || to === null) return rpcError(id, ERR.invalidParams, "Invalid fromBlock or toBlock");
      if (to - from + 1 > LIMITS.logsBlockRange) {
        return rpcError(id, ERR.limit, `Block range is limited to ${LIMITS.logsBlockRange} blocks`, {
          from, to, limit: LIMITS.logsBlockRange,
        });
      }
    } else {
      if (typeof filter.blockHash !== "string" || !/^0x[0-9a-fA-F]{64}$/.test(filter.blockHash)) {
        return rpcError(id, ERR.invalidParams, "blockHash must be a 32-byte hex string");
      }
      if (filter.fromBlock != null || filter.toBlock != null) {
        return rpcError(id, ERR.invalidParams, "Use either blockHash or fromBlock/toBlock, not both");
      }
    }
  }
  if (method === "eth_sendRawTransaction") {
    const raw = p[0];
    if (typeof raw !== "string" || !/^0x[0-9a-fA-F]+$/.test(raw)) return rpcError(id, ERR.invalidParams, "Expected a signed transaction as 0x-hex");
    if ((raw.length - 2) / 2 > LIMITS.rawTxBytes) return rpcError(id, ERR.limit, "Transaction too large");
  }
  if (method === "eth_subscribe" && !SUBSCRIPTION_KINDS.has(p[0])) {
    return rpcError(id, ERR.invalidParams, `Subscription type must be one of: ${[...SUBSCRIPTION_KINDS].join(", ")}`);
  }
  return null;
}

/**
 * Parses an HTTP body or a WebSocket message into calls. Batch-level limits are checked here, so a
 * refused batch costs no rate-limit credit and never reaches a node.
 * @param {string} text
 * @returns {{ batch: boolean, calls: any[], error?: undefined } | { error: RpcResponse, batch?: undefined, calls?: undefined }}
 */
export function parsePayload(text) {
  let payload;
  try {
    payload = JSON.parse(text);
  } catch {
    return { error: rpcError(null, ERR.parse, "Parse error") };
  }
  if (Array.isArray(payload)) {
    if (payload.length === 0) return { error: rpcError(null, ERR.invalidRequest, "Empty batch") };
    if (payload.length > LIMITS.batchItems) {
      return { error: rpcError(null, ERR.limit, `Batch is limited to ${LIMITS.batchItems} calls`) };
    }
    const heavy = payload.filter(call => HEAVY.has(call?.method)).length;
    if (heavy > LIMITS.heavyPerBatch) {
      return { error: rpcError(null, ERR.limit, `At most ${LIMITS.heavyPerBatch} eth_getLogs / receipt calls per batch`) };
    }
    return { batch: true, calls: payload };
  }
  return { batch: false, calls: [payload] };
}

/**
 * Does an answer from our node mean "older than what this node keeps"? op-reth answers
 * "pruned history unavailable"; other clients use the other wordings.
 * @param {RpcResponse | null | undefined} response
 * @returns {boolean}
 */
export function isPrunedError(response) {
  const message = response?.error?.message;
  if (typeof message !== "string") return false;
  return /pruned|history (is )?unavailable|missing trie node|state (is )?not available|old data not available/i.test(message);
}

/**
 * Error answers that mean the upstream is overloaded or refuses us, not that the call is wrong.
 * A heavy query's own error (e.g. "too many results") is the client's answer: passing it on, rather
 * than pausing the provider, keeps one client from cutting history off for everyone.
 * @param {RpcResponse | null | undefined} response
 * @returns {boolean}
 */
export function isUpstreamTrouble(response) {
  const error = response?.error;
  if (!error) return false;
  const message = String(error.message || "");
  return error.code === 429 || /rate.?limit|too many requests|over capacity|exceeded .*(quota|compute units|capacity)|temporarily unavailable|service unavailable/i.test(message);
}
