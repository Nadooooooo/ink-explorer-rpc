// Answers a list of checked calls: our node first, history providers for what it no longer keeps.
import { LOCAL_HISTORY_BLOCKS, LOCAL_ONLY } from "./config.mjs";
import { GateBusy } from "./limits.mjs";
import { TooLargeError } from "./upstream.mjs";
import { ERR, blockNumberOf, checkCall, isPrunedError, rpcError } from "./policy.mjs";

export class Stats {
  constructor() {
    this.reset();
  }
  reset() {
    this.calls = 0;
    this.local = 0;
    this.history = 0;
    this.refused = 0;
    this.limited = 0;
    this.failed = 0;
  }
}

function hasId(call) {
  return call && typeof call === "object" && Object.hasOwn(call, "id");
}

export class RpcCore {
  constructor(upstreams, { stats = new Stats() } = {}) {
    this.up = upstreams;
    this.stats = stats;
  }

  oldBoundary() {
    return this.up.head === null ? null : this.up.head - LOCAL_HISTORY_BLOCKS;
  }

  // Our node no longer keeps this block's receipts?
  async isOldBlock(ref) {
    const boundary = this.oldBoundary();
    if (boundary === null) return false;
    let number = blockNumberOf(ref, this.up.head);
    if (number === null && typeof ref === "string" && /^0x[0-9a-fA-F]{64}$/.test(ref)) {
      const block = await this.up.localOne("eth_getBlockByHash", [ref, false]);
      number = block?.result?.number ? Number.parseInt(block.result.number, 16) : null;
    }
    return number !== null && number < boundary;
  }

  async needsHistory(call, response) {
    if (isPrunedError(response)) return true;
    if (response?.error || response?.result !== null) return false;
    if (call.method === "eth_getTransactionReceipt") {
      // Only when our node knows the transaction and it is older than the window: a missing or pending
      // hash is never sent to a third party.
      const tx = await this.up.localOne("eth_getTransactionByHash", call.params || []);
      const number = tx?.result?.blockNumber ? Number.parseInt(tx.result.blockNumber, 16) : null;
      const boundary = this.oldBoundary();
      return number !== null && boundary !== null && number < boundary;
    }
    if (call.method === "eth_getBlockReceipts") return this.isOldBlock(call.params?.[0]);
    return false;
  }

  async viaHistory(call) {
    try {
      const response = await this.up.archive(call);
      this.stats.history++;
      return response;
    } catch (error) {
      this.stats.failed++;
      if (error instanceof GateBusy) return rpcError(call.id, ERR.limit, "History relay busy, retry shortly");
      if (error instanceof TooLargeError) return rpcError(call.id, ERR.limit, "Response too large, narrow the query");
      return rpcError(call.id, ERR.unavailable, "Historical data temporarily unavailable");
    }
  }

  // calls: raw objects from the client. Returns the responses in the same order; notifications
  // (calls without an id) get no response.
  async handle(calls, options = {}) {
    const aligned = await this.handleAligned(calls, options);
    return aligned.filter(Boolean);
  }

  // Same, but one slot per call (undefined for a notification), so callers can merge other answers.
  async handleAligned(calls, { websocket = false, trace = {} } = {}) {
    trace.local ??= 0;
    trace.history ??= 0;
    const head = this.up.head ?? 0;
    const out = new Array(calls.length);
    const pending = [];
    calls.forEach((call, index) => {
      this.stats.calls++;
      const error = checkCall(call, { websocket, head });
      if (error) {
        this.stats.refused++;
        out[index] = error;
      } else {
        pending.push({ index, call, internal: { jsonrpc: "2.0", id: pending.length, method: call.method, params: call.params || [] } });
      }
    });

    if (pending.length) {
      let localAnswers = null;
      if (this.up.healthy) {
        try {
          localAnswers = await this.up.local(pending.map(p => p.internal));
        } catch (error) {
          if (error instanceof GateBusy || error instanceof TooLargeError) {
            const message = error instanceof GateBusy ? "Server busy, retry shortly" : "Response too large, narrow the query or split the batch";
            for (const p of pending) out[p.index] = rpcError(p.call.id, ERR.limit, message);
            this.stats.limited += pending.length;
            return this.finish(calls, out);
          }
          localAnswers = null; // node unreachable right now: same path as maintenance
        }
      }
      const byId = new Map((localAnswers || []).filter(Boolean).map(r => [r.id, r]));
      await Promise.all(pending.map(async p => {
        const internal = p.internal;
        if (localAnswers) {
          const answer = byId.get(internal.id) || rpcError(internal.id, ERR.internal, "No answer from node");
          if (await this.needsHistory(internal, answer).catch(() => false)) {
            out[p.index] = await this.viaHistory({ ...internal, id: p.call.id });
            trace.history++;
            return;
          }
          this.stats.local++;
          trace.local++;
          out[p.index] = { ...answer, id: p.call.id ?? null };
          return;
        }
        if (LOCAL_ONLY.has(internal.method)) {
          this.stats.failed++;
          out[p.index] = rpcError(p.call.id, ERR.unavailable, "Filters are paused during node maintenance, retry in a few minutes");
          return;
        }
        out[p.index] = await this.viaHistory({ ...internal, id: p.call.id });
        trace.history++;
      }));
    }
    return this.finish(calls, out);
  }

  finish(calls, out) {
    return out.map((response, i) => (response && (hasId(calls[i]) || response.error?.code === ERR.invalidRequest) ? response : undefined));
  }
}
