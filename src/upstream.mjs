// @ts-check
// Our own node (first choice) and the history providers (older blocks, or our node in maintenance).
// Nothing about the client travels upstream: no address, no headers, only the JSON-RPC call itself.
import { LIMITS, MAX_HEAD_AGE_SECONDS, archiveLabel } from "./config.mjs";
import { Gate, GateBusy } from "./limits.mjs";
import { isUpstreamTrouble } from "./policy.mjs";

// The only headers sent upstream: nothing from the client is ever copied here.
const HEADERS = { "content-type": "application/json", accept: "application/json", "user-agent": "ink-explorer-rpc/1.0" };
/** The upstream cannot answer (unreachable, timeout, HTTP error, rate limit). */
export class UpstreamError extends Error {}
// The call itself asks for too much: tell the client, do not treat the node as down.
export class TooLargeError extends Error {}

// Bytes of upstream answers held right now, all requests together (see LIMITS.readingBytes).
let reading = 0;
/** For tests and /health: bytes of upstream answers being read right now. */
export const readingNow = () => reading;

/**
 * POSTs one JSON-RPC payload and parses the answer, reading at most LIMITS.responseBytes, and
 * GateBusy when all answers being read together would pass LIMITS.readingBytes.
 * Redirects are refused, so a provider cannot send our calls somewhere else.
 * @param {string} url
 * @param {unknown} body
 * @param {{ fetchImpl?: typeof fetch, timeoutMs?: number }} [options]
 * @returns {Promise<any>} the parsed JSON (an object, or an array for a batch)
 * @throws {UpstreamError | TooLargeError | GateBusy}
 */
export async function postJson(url, body, { fetchImpl = fetch, timeoutMs = LIMITS.callTimeoutMs } = {}) {
  let response;
  try {
    response = await fetchImpl(url, {
      method: "POST",
      headers: HEADERS,
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
      redirect: "error",
    });
  } catch (error) {
    throw new UpstreamError(/** @type {any} */ (error)?.name === "TimeoutError" ? "timeout" : "unreachable");
  }
  const length = Number(response.headers.get("content-length") || 0);
  if (length > LIMITS.responseBytes) {
    await response.body?.cancel();
    throw new TooLargeError("response too large");
  }
  let text = "";
  const decoder = new TextDecoder();
  let size = 0;
  try {
    for await (const chunk of response.body ?? []) {
      size += chunk.length;
      reading += chunk.length;
      if (size > LIMITS.responseBytes) {
        await response.body?.cancel().catch(() => {});
        throw new TooLargeError("response too large");
      }
      if (reading > LIMITS.readingBytes) {
        await response.body?.cancel().catch(() => {});
        throw new GateBusy();
      }
      text += decoder.decode(chunk, { stream: true });
    }
  } finally {
    reading -= size;
  }
  text += decoder.decode();
  if (response.status === 429) throw new UpstreamError("rate limited");
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new UpstreamError(`http ${response.status}`);
  }
  // A JSON-RPC error may come with an HTTP error status; anything else with one is a failure.
  if (!response.ok && !Array.isArray(parsed) && !isRpcShaped(parsed)) throw new UpstreamError(`http ${response.status}`);
  return parsed;
}

/**
 * Whether a value is one JSON-RPC answer: an object with a `result` or an `error` member.
 * @param {any} value
 */
function isRpcShaped(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value) && ("result" in value || "error" in value);
}

/**
 * Keeps only the JSON-RPC fields of an upstream answer; some providers add their own.
 * @param {any} response
 * @returns {import("./policy.mjs").RpcResponse | null}
 */
function clean(response) {
  // `{}`, a provider's own error page or a stray array is not an answer: never turn it into `null`.
  if (!isRpcShaped(response)) return null;
  /** @type {import("./policy.mjs").RpcResponse} */
  const out = { jsonrpc: "2.0", id: response.id ?? null };
  if ("error" in response && response.error) {
    out.error = { code: Number(response.error.code) || -32603, message: String(response.error.message || "error") };
    if (response.error.data !== undefined) out.error.data = response.error.data;
  } else {
    out.result = response.result === undefined ? null : response.result;
  }
  return out;
}

/**
 * @typedef {object} Provider
 * @property {string} url
 * @property {string} name
 * @property {number} coolUntil  skipped until this time (ms) after it failed or refused us
 */

/**
 * Our own node and the history providers of one network. Watches the node's head every
 * `healthEveryMs`: the node counts as healthy while its latest block is at most
 * MAX_HEAD_AGE_SECONDS old.
 */
export class Upstreams {
  /**
   * @param {Pick<import("./config.mjs").Network, "localHttp" | "archive">} net
   * @param {{ fetchImpl?: typeof fetch, now?: () => number, healthEveryMs?: number }} [options]
   */
  constructor(net, { fetchImpl = fetch, now = Date.now, healthEveryMs = 2000 } = {}) {
    this.net = net;
    this.fetchImpl = fetchImpl;
    this.now = now;
    this.healthEveryMs = healthEveryMs;
    this.localGate = new Gate(LIMITS.localConcurrency);
    this.archiveGate = new Gate(LIMITS.archiveConcurrency, { maxQueue: 200 });
    /** @type {{ healthy: boolean, head: number | null, headTime: number | null, checkedAt: number | null, since: number }} */
    this.state = { healthy: false, head: null, headTime: null, checkedAt: null, since: now() };
    /** @type {Provider[]} */
    this.providers = net.archive.filter(Boolean).map(url => ({ url, name: archiveLabel(url), coolUntil: 0 }));
    /** @type {NodeJS.Timeout | undefined} */
    this.timer = undefined;
  }

  /** Checks the node once, then keeps checking in the background. */
  start() {
    const tick = async () => {
      await this.checkLocal().catch(() => {});
      this.timer = setTimeout(tick, this.healthEveryMs);
      this.timer.unref?.();
    };
    return tick();
  }

  stop() {
    clearTimeout(this.timer);
  }

  /** @returns {Promise<boolean>} whether our node is healthy now */
  async checkLocal() {
    const t = this.now();
    let healthy = false;
    try {
      const response = await postJson(this.net.localHttp, { jsonrpc: "2.0", id: 1, method: "eth_getBlockByNumber", params: ["latest", false] }, {
        fetchImpl: this.fetchImpl, timeoutMs: 5000,
      });
      const block = response?.result;
      if (block?.number) {
        const headTime = Number.parseInt(block.timestamp, 16);
        this.state.head = Number.parseInt(block.number, 16);
        this.state.headTime = headTime;
        healthy = t / 1000 - headTime <= MAX_HEAD_AGE_SECONDS;
      }
    } catch {
      healthy = false;
    }
    if (healthy !== this.state.healthy) this.state.since = t;
    this.state.healthy = healthy;
    this.state.checkedAt = t;
    return healthy;
  }

  get healthy() {
    return this.state.healthy;
  }

  /** @returns {number | null} latest block seen on our node, null before the first check */
  get head() {
    return this.state.head;
  }

  /**
   * Sends calls (already carrying internal ids) to our node as one batch.
   * @param {import("./policy.mjs").RpcCall[]} calls
   * @returns {Promise<(import("./policy.mjs").RpcResponse | null)[]>}
   * @throws {GateBusy | TooLargeError | UpstreamError}
   */
  async local(calls) {
    const response = await this.localGate.run(() => postJson(this.net.localHttp, calls, { fetchImpl: this.fetchImpl }));
    if (!Array.isArray(response)) {
      // A batch-level failure: answer each call with its error. A lone `result` for a whole batch
      // is not an answer to any of the calls, so it becomes an error too.
      const failure = clean(response);
      /** @type {import("./policy.mjs").RpcResponse} */
      const error = failure?.error ? failure : { jsonrpc: "2.0", id: null, error: { code: -32603, message: "Node error" } };
      return calls.map(call => ({ ...error, id: call.id ?? null }));
    }
    return response.map(clean);
  }

  /**
   * One call to our node, outside any client batch (used for internal look-ups).
   * @param {string} method
   * @param {unknown[]} params
   */
  async localOne(method, params) {
    const [response] = await this.local([{ jsonrpc: "2.0", id: 0, method, params }]);
    return response;
  }

  /**
   * One call to the first history provider that answers. A provider that fails or rate-limits us is
   * skipped for 60 s. Only `method` and `params` are sent.
   * With `mustExist`, our node has shown that the data exists (it is only too old for it), so a `null`
   * from a provider means that provider lacks it: the next one is asked, and no `null` is returned.
   * @param {import("./policy.mjs").RpcCall} call
   * @param {{ mustExist?: boolean }} [options]
   * @returns {Promise<import("./policy.mjs").RpcResponse>}
   * @throws {UpstreamError | GateBusy | TooLargeError}
   */
  async archive(call, { mustExist = false } = {}) {
    return this.archiveGate.run(async () => {
      for (const provider of this.providers) {
        if (provider.coolUntil > this.now()) continue;
        try {
          const response = clean(await postJson(provider.url, { jsonrpc: "2.0", id: 1, method: call.method, params: call.params || [] }, {
            fetchImpl: this.fetchImpl,
          }));
          if (!response || isUpstreamTrouble(response)) {
            provider.coolUntil = this.now() + 60_000;
            continue;
          }
          if (mustExist && response.result === null) continue; // this provider does not keep that far back
          response.id = call.id ?? null;
          return response;
        } catch (error) {
          if (error instanceof GateBusy || error instanceof TooLargeError) throw error;
          provider.coolUntil = this.now() + 60_000;
        }
      }
      throw new UpstreamError("no history provider available");
    });
  }

  /** State shown by /health and on the landing page. */
  describe() {
    const t = this.now();
    return {
      healthy: this.state.healthy,
      head: this.state.head,
      headAgeSeconds: this.state.headTime === null ? null : Math.max(0, Math.round(t / 1000 - this.state.headTime)),
      historyProviders: this.providers.map(p => ({ name: p.name, available: p.coolUntil <= t })),
    };
  }
}
