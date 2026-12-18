// Pure request checks: no I/O, so the rules are easy to test.
import { ALLOWED_METHODS, HEAVY, LIMITS, SUBSCRIPTION_KINDS, WEIGHTS, WS_ONLY } from "./config.mjs";

export const ERR = {
  parse: -32700,
  invalidRequest: -32600,
  methodNotFound: -32601,
  invalidParams: -32602,
  internal: -32603,
  limit: -32005,
  unavailable: -32000,
};

export function rpcError(id, code, message, data) {
  const error = { code, message };
  if (data !== undefined) error.data = data;
  return { jsonrpc: "2.0", id: id ?? null, error };
}

export function weightOf(method) {
  return WEIGHTS[method] || 1;
}

const TAGS = new Set(["latest", "pending", "safe", "finalized"]);

// Block tag or number → number, given the current head. `null` = unknown (a hash, a bad value).
export function blockNumberOf(value, head) {
  if (value === undefined || value === null) return head;
  if (typeof value === "string") {
    if (TAGS.has(value)) return head;
    if (value === "earliest") return 0;
    if (/^0x[0-9a-fA-F]{1,16}$/.test(value)) return Number.parseInt(value, 16);
    return null;
  }
  if (typeof value === "object" && typeof value.blockNumber === "string") return blockNumberOf(value.blockNumber, head);
  return null;
}

// Checks one call. Returns null when it may go on, or an error response.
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
    if (filter.blockHash === undefined) {
      const from = blockNumberOf(filter.fromBlock ?? "latest", head);
      const to = blockNumberOf(filter.toBlock ?? "latest", head);
      if (from === null || to === null) return rpcError(id, ERR.invalidParams, "Invalid fromBlock or toBlock");
      if (to - from + 1 > LIMITS.logsBlockRange) {
        return rpcError(id, ERR.limit, `Block range is limited to ${LIMITS.logsBlockRange} blocks`, {
          from, to, limit: LIMITS.logsBlockRange,
        });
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

// Parses an HTTP body or WebSocket message into calls. Returns { batch, calls } or { error }.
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

// Does an answer from our node mean "older than what this node keeps"?
export function isPrunedError(response) {
  const message = response?.error?.message;
  if (typeof message !== "string") return false;
  return /pruned|history (is )?unavailable|missing trie node|state (is )?not available|old data not available/i.test(message);
}

// Error answers that mean the upstream is overloaded or refuses us, not that the call is wrong.
// A heavy query's own error (e.g. "too many results") is the client's answer: passing it on, rather
// than pausing the provider, keeps one client from cutting history off for everyone.
export function isUpstreamTrouble(response) {
  const error = response?.error;
  if (!error) return false;
  const message = String(error.message || "");
  return error.code === 429 || /rate.?limit|too many requests|over capacity|exceeded .*(quota|compute units|capacity)|temporarily unavailable|service unavailable/i.test(message);
}
