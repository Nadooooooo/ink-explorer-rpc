// @ts-check
// Answers a list of calls: our node first, history providers for what it no longer keeps.
//
// Flow of one request (HTTP body or WebSocket message):
//   1. checkCall() refuses what the public policy does not allow (no upstream is contacted);
//   2. the accepted calls go to our node as ONE batch, with internal ids 0..n-1;
//   3. each answer that means "pruned" (or a null receipt for a known old transaction) is asked
//      again from a history provider, with nothing but method and params;
//   4. answers are put back in the client's order with the client's own ids.
// When our node is unhealthy, step 2 is skipped and reads go to the history providers directly;
// filters, which only exist on our node, are refused with a "retry later" error.
import { LOCAL_HISTORY_BLOCKS, LOCAL_ONLY } from "./config.mjs";
import { GateBusy } from "./limits.mjs";
import { TooLargeError } from "./upstream.mjs";
import { ERR, blockNumberOf, checkCall, isPrunedError, rpcError } from "./policy.mjs";

// Methods whose `null` from our node can mean "too old for it" as well as "unknown".
const AMBIGUOUS_NULL = new Set(["eth_getTransactionReceipt", "eth_getBlockReceipts"]);

/** Totals printed every 10 minutes. Counters only: no method parameters, no client. */
export class Stats {
  constructor() {
    this.calls = 0; // every call received, accepted or not
    this.local = 0; // answered by our node
    this.history = 0; // answered by a history provider
    this.refused = 0; // refused by the policy (method, shape, range)
    this.limited = 0; // refused by a rate, size or concurrency limit
    this.failed = 0; // no upstream could answer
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

/**
 * A call without an `id` member is a notification: JSON-RPC forbids answering it.
 * @param {unknown} call
 */
function hasId(call) {
  return call && typeof call === "object" && Object.hasOwn(call, "id");
}

/**
 * Which upstreams answered one request, for the x-rpc-served-by header.
 * @typedef {{ local?: number, history?: number }} Trace
 */

/**
 * @typedef {object} PendingCall
 * @property {number} index  position in the client's batch
 * @property {any} call      the client's call, as sent
 * @property {import("./policy.mjs").RpcCall & { id: number }} internal  same call with an internal id
 */

export class RpcCore {
  /**
   * @param {import("./upstream.mjs").Upstreams} upstreams
   * @param {{ stats?: Stats }} [options]
   */
  constructor(upstreams, { stats = new Stats() } = {}) {
    this.up = upstreams;
    /** @type {Stats} */
    this.stats = stats;
  }

  /** @returns {number | null} first block our node still keeps in full, null before the first health check */
  oldBoundary() {
    return this.up.head === null ? null : this.up.head - LOCAL_HISTORY_BLOCKS;
  }

  /**
   * Does our node no longer keep this block's receipts?
   * @param {unknown} ref  block tag, number or hash
   */
  async isOldBlock(ref) {
    const boundary = this.oldBoundary();
    const head = this.up.head;
    if (boundary === null || head === null) return false;
    let number = blockNumberOf(ref, head);
    if (number === null && typeof ref === "string" && /^0x[0-9a-fA-F]{64}$/.test(ref)) {
      const block = /** @type {any} */ (await this.up.localOne("eth_getBlockByHash", [ref, false]))?.result;
      number = block?.number ? Number.parseInt(block.number, 16) : null;
    }
    return number !== null && number < boundary;
  }

  /**
   * Should this answer from our node be asked again from a history provider?
   * Yes for "pruned" errors. A `null` result is ambiguous ("unknown" or "too old"), so it is only
   * relayed for receipts of a transaction or block that our node knows and that is old.
   * @param {import("./policy.mjs").RpcCall} call
   * @param {import("./policy.mjs").RpcResponse} response
   * @returns {Promise<boolean>}
   */
  async needsHistory(call, response) {
    if (isPrunedError(response)) return true;
    if (response?.error || response?.result !== null) return false;
    if (call.method === "eth_getTransactionReceipt") {
      // Only when our node knows the transaction and it is older than the window: a missing or pending
      // hash is never sent to a third party.
      const tx = /** @type {any} */ (await this.up.localOne("eth_getTransactionByHash", call.params || []))?.result;
      const number = tx?.blockNumber ? Number.parseInt(tx.blockNumber, 16) : null;
      const boundary = this.oldBoundary();
      return number !== null && boundary !== null && number < boundary;
    }
    if (call.method === "eth_getBlockReceipts") return this.isOldBlock(call.params?.[0]);
    return false;
  }

  /**
   * Relays one call to the history providers and turns their failures into client-readable errors.
   * @param {import("./policy.mjs").RpcCall} call
   * @param {{ mustExist?: boolean }} [options]  see Upstreams.archive()
   * @returns {Promise<import("./policy.mjs").RpcResponse>}
   */
  async viaHistory(call, options = {}) {
    try {
      const response = await this.up.archive(call, options);
      this.stats.history++;
      return response;
    } catch (error) {
      this.stats.failed++;
      if (error instanceof GateBusy) return rpcError(call.id, ERR.limit, "History relay busy, retry shortly");
      if (error instanceof TooLargeError) return rpcError(call.id, ERR.limit, "Response too large, narrow the query");
      return rpcError(call.id, ERR.unavailable, "Historical data temporarily unavailable");
    }
  }

  /**
   * Answers the calls of one request, in the client's order; notifications get no answer.
   * @param {any[]} calls  raw elements from the client
   * @param {{ websocket?: boolean, trace?: Trace }} [options]
   * @returns {Promise<import("./policy.mjs").RpcResponse[]>}
   */
  async handle(calls, options = {}) {
    const aligned = await this.handleAligned(calls, options);
    return aligned.filter(/** @returns {r is import("./policy.mjs").RpcResponse} */ r => r !== undefined);
  }

  /**
   * Same as handle(), but with one slot per call (undefined for a notification), so the WebSocket
   * hub can merge the answers of subscription calls into the same batch.
   * @param {any[]} calls
   * @param {{ websocket?: boolean, trace?: Trace }} [options]
   * @returns {Promise<(import("./policy.mjs").RpcResponse | undefined)[]>}
   */
  async handleAligned(calls, { websocket = false, trace = {} } = {}) {
    const counts = { local: 0, history: 0 };
    const head = this.up.head ?? 0;
    /** @type {(import("./policy.mjs").RpcResponse | undefined)[]} */
    const out = new Array(calls.length);
    /** @type {PendingCall[]} */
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
      /** @type {(import("./policy.mjs").RpcResponse | null)[] | null} */
      let localAnswers = null;
      if (this.up.healthy) {
        try {
          localAnswers = await this.up.local(pending.map(p => p.internal));
        } catch (error) {
          if (error instanceof GateBusy || error instanceof TooLargeError) {
            const message = error instanceof GateBusy ? "Server busy, retry shortly" : "Response too large, narrow the query or split the batch";
            for (const p of pending) out[p.index] = rpcError(p.call.id, ERR.limit, message);
            this.stats.limited += pending.length;
            return this.finish(calls, out, trace, counts);
          }
          localAnswers = null; // node unreachable right now: same path as maintenance
        }
      }
      const byId = new Map(
        (localAnswers || []).flatMap(r => (r ? [/** @type {[unknown, import("./policy.mjs").RpcResponse]} */ ([r.id, r])] : [])),
      );
      await Promise.all(pending.map(async p => {
        const internal = p.internal;
        if (localAnswers) {
          const answer = byId.get(internal.id) || rpcError(internal.id, ERR.internal, "No answer from node");
          /** @type {boolean | undefined} */
          let relay;
          try {
            relay = await this.needsHistory(internal, answer);
          } catch {
            relay = undefined; // the look-up that decides failed (node busy or down)
          }
          if (relay === undefined && answer.result === null && AMBIGUOUS_NULL.has(internal.method)) {
            // Without that look-up a `null` receipt may be "too old for our node", not "not mined".
            this.stats.failed++;
            out[p.index] = rpcError(p.call.id, ERR.unavailable, "Could not check this receipt right now, retry shortly");
            return;
          }
          if (relay) {
            // Our node has shown the data exists: a provider's `null` is not an answer.
            out[p.index] = await this.viaHistory({ ...internal, id: p.call.id }, { mustExist: true });
            counts.history++;
            return;
          }
          this.stats.local++;
          counts.local++;
          out[p.index] = { ...answer, id: p.call.id ?? null };
          return;
        }
        if (LOCAL_ONLY.has(internal.method)) {
          this.stats.failed++;
          out[p.index] = rpcError(p.call.id, ERR.unavailable, "Filters are paused during node maintenance, retry in a few minutes");
          return;
        }
        out[p.index] = await this.viaHistory({ ...internal, id: p.call.id });
        counts.history++;
      }));
    }
    return this.finish(calls, out, trace, counts);
  }

  /**
   * Drops answers to notifications (except "invalid request", which JSON-RPC answers with id null)
   * and adds this request's counts to the caller's trace.
   * @param {any[]} calls
   * @param {(import("./policy.mjs").RpcResponse | undefined)[]} out
   * @param {Trace} trace
   * @param {{ local: number, history: number }} counts
   */
  finish(calls, out, trace, counts) {
    trace.local = (trace.local ?? 0) + counts.local;
    trace.history = (trace.history ?? 0) + counts.history;
    return out.map((response, i) => (response && (hasId(calls[i]) || response.error?.code === ERR.invalidRequest) ? response : undefined));
  }
}
