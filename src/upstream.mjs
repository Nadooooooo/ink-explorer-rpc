// Our own node (first choice) and the history providers (older blocks, or our node in maintenance).
// Nothing about the client travels upstream: no address, no headers, only the JSON-RPC call itself.
import { LIMITS, MAX_HEAD_AGE_SECONDS, archiveLabel } from "./config.mjs";
import { Gate, GateBusy } from "./limits.mjs";
import { isUpstreamTrouble } from "./policy.mjs";

const HEADERS = { "content-type": "application/json", accept: "application/json", "user-agent": "ink-explorer-rpc/1.0" };
export class UpstreamError extends Error {}
// The call itself asks for too much: tell the client, do not treat the node as down.
export class TooLargeError extends Error {}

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
    throw new UpstreamError(error?.name === "TimeoutError" ? "timeout" : "unreachable");
  }
  const length = Number(response.headers.get("content-length") || 0);
  if (length > LIMITS.responseBytes) {
    await response.body?.cancel();
    throw new TooLargeError("response too large");
  }
  let text = "";
  const decoder = new TextDecoder();
  let size = 0;
  for await (const chunk of response.body ?? []) {
    size += chunk.length;
    if (size > LIMITS.responseBytes) {
      await response.body.cancel().catch(() => {});
      throw new TooLargeError("response too large");
    }
    text += decoder.decode(chunk, { stream: true });
  }
  text += decoder.decode();
  if (response.status === 429) throw new UpstreamError("rate limited");
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new UpstreamError(`http ${response.status}`);
  }
  return parsed;
}

function clean(response) {
  // Pass on only the JSON-RPC fields; some providers add their own.
  if (!response || typeof response !== "object") return null;
  const out = { jsonrpc: "2.0", id: response.id ?? null };
  if ("error" in response && response.error) {
    out.error = { code: Number(response.error.code) || -32603, message: String(response.error.message || "error") };
    if (response.error.data !== undefined) out.error.data = response.error.data;
  } else {
    out.result = response.result === undefined ? null : response.result;
  }
  return out;
}

export class Upstreams {
  constructor(net, { fetchImpl = fetch, now = Date.now, healthEveryMs = 2000 } = {}) {
    this.net = net;
    this.fetchImpl = fetchImpl;
    this.now = now;
    this.healthEveryMs = healthEveryMs;
    this.localGate = new Gate(LIMITS.localConcurrency);
    this.archiveGate = new Gate(LIMITS.archiveConcurrency, { maxQueue: 200 });
    this.state = { healthy: false, head: null, headTime: null, checkedAt: null, since: now() };
    this.providers = net.archive.filter(Boolean).map(url => ({ url, name: archiveLabel(url), coolUntil: 0 }));
  }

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

  async checkLocal() {
    const t = this.now();
    let healthy = false;
    try {
      const response = await postJson(this.net.localHttp, { jsonrpc: "2.0", id: 1, method: "eth_getBlockByNumber", params: ["latest", false] }, {
        fetchImpl: this.fetchImpl, timeoutMs: 5000,
      });
      const block = response?.result;
      if (block?.number) {
        this.state.head = Number.parseInt(block.number, 16);
        this.state.headTime = Number.parseInt(block.timestamp, 16);
        healthy = t / 1000 - this.state.headTime <= MAX_HEAD_AGE_SECONDS;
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

  get head() {
    return this.state.head;
  }

  // Sends calls (already carrying internal ids) to our node as one batch.
  async local(calls) {
    const response = await this.localGate.run(() => postJson(this.net.localHttp, calls, { fetchImpl: this.fetchImpl }));
    if (!Array.isArray(response)) {
      // A batch-level failure: answer each call with it.
      const failure = clean(response) || { jsonrpc: "2.0", error: { code: -32603, message: "Node error" } };
      return calls.map(call => ({ ...failure, id: call.id }));
    }
    return response.map(clean);
  }

  async localOne(method, params) {
    const [response] = await this.local([{ jsonrpc: "2.0", id: 0, method, params }]);
    return response;
  }

  // One call to the first history provider that answers. Throws UpstreamError when none can.
  async archive(call) {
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
          response.id = call.id;
          return response;
        } catch (error) {
          if (error instanceof GateBusy || error instanceof TooLargeError) throw error;
          provider.coolUntil = this.now() + 60_000;
        }
      }
      throw new UpstreamError("no history provider available");
    });
  }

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
