// Client keys, rate limits and concurrency gates. In memory only: client keys, counters and the
// hashing key never touch the disk.
import { createHmac, randomBytes } from "node:crypto";
import { LIMITS } from "./config.mjs";

/**
 * Turns a client address into an opaque key. The address itself is never kept: the key is
 * HMAC-SHA256(random secret, address), truncated to 22 base64url characters (132 bits).
 * The secret is generated at start and replaced every 24 hours, so keys cannot be linked across days
 * and cannot be reversed even by the operator.
 */
export class ClientKeys {
  /** @param {{ rotateMs?: number, now?: () => number }} [options] */
  constructor({ rotateMs = LIMITS.saltRotateMs, now = Date.now } = {}) {
    this.rotateMs = rotateMs;
    this.now = now;
    /** @type {Buffer} */
    this.secret = randomBytes(32);
    this.rotatedAt = now();
  }

  /** Forgets the current secret: keys computed before become unrelated to keys computed after. */
  rotate() {
    this.secret = randomBytes(32);
    this.rotatedAt = this.now();
  }

  /**
   * @param {string | undefined} address  an IP address or an IPv6 /64 prefix
   * @returns {string}
   */
  keyOf(address) {
    if (this.now() - this.rotatedAt >= this.rotateMs) this.rotate();
    return createHmac("sha256", this.secret).update(String(address || "unknown")).digest("base64url").slice(0, 22);
  }
}

/**
 * What the gateway remembers about one client key, for at most `idleMs` after its last request.
 * @typedef {object} ClientEntry
 * @property {number} tokens    call credits left in the bucket
 * @property {number} at        time of the last refill (ms)
 * @property {number} inFlight  requests of this client being answered right now
 * @property {number} sockets   open WebSocket connections
 * @property {number} seen      time of the last activity (ms), for the idle sweep
 */

/**
 * Token bucket per client key: `burst` credits that refill at `perSecond`. A call costs its weight
 * (see WEIGHTS in config.mjs). Also counts the client's running requests and open sockets.
 */
export class ClientLimits {
  /** @param {{ perSecond?: number, burst?: number, idleMs?: number, now?: () => number }} [options] */
  constructor({ perSecond = LIMITS.perSecond, burst = LIMITS.burst, idleMs = LIMITS.bucketIdleMs, now = Date.now } = {}) {
    this.perSecond = perSecond;
    this.burst = burst;
    this.idleMs = idleMs;
    this.now = now;
    /** @type {Map<string, ClientEntry>} */
    this.clients = new Map();
    this.timer = setInterval(() => this.sweep(), 60_000);
    this.timer.unref?.();
  }

  /**
   * The client's entry, created full on first sight and refilled for the time elapsed.
   * @param {string} key
   * @returns {ClientEntry}
   */
  entry(key) {
    let entry = this.clients.get(key);
    const t = this.now();
    if (!entry) {
      entry = { tokens: this.burst, at: t, inFlight: 0, sockets: 0, seen: t };
      this.clients.set(key, entry);
    }
    entry.tokens = Math.min(this.burst, entry.tokens + ((t - entry.at) / 1000) * this.perSecond);
    entry.at = t;
    entry.seen = t;
    return entry;
  }

  /**
   * Spends `cost` credits.
   * @param {string} key
   * @param {number} cost
   * @returns {number} 0 when allowed, otherwise the whole seconds to wait (for Retry-After)
   */
  take(key, cost) {
    const entry = this.entry(key);
    if (cost > this.burst) return Math.ceil(cost / this.perSecond);
    if (entry.tokens >= cost) {
      entry.tokens -= cost;
      return 0;
    }
    return Math.max(1, Math.ceil((cost - entry.tokens) / this.perSecond));
  }

  /** Drops idle clients that have nothing running: their counters are forgotten for good. */
  sweep() {
    const t = this.now();
    for (const [key, entry] of this.clients) {
      if (entry.inFlight === 0 && entry.sockets === 0 && t - entry.seen > this.idleMs) this.clients.delete(key);
    }
  }

  /** @returns {number} clients currently remembered */
  size() {
    return this.clients.size;
  }
}

/** Thrown by Gate.run when the queue is full or the wait is over. Answered as JSON-RPC -32005. */
export class GateBusy extends Error {
  constructor() {
    super("busy");
  }
}

/**
 * Bounded concurrency with a bounded wait: at most `limit` tasks run at once, at most `maxQueue`
 * wait, and none waits longer than `waitMs`. Keeps public traffic from starving the explorer that
 * shares the same node.
 */
export class Gate {
  /**
   * @param {number} limit
   * @param {{ maxQueue?: number, waitMs?: number }} [options]
   */
  constructor(limit, { maxQueue = 1000, waitMs = LIMITS.queueWaitMs } = {}) {
    this.limit = limit;
    this.maxQueue = maxQueue;
    this.waitMs = waitMs;
    this.running = 0;
    /** @type {{ resolve: () => void, timer: NodeJS.Timeout | undefined }[]} */
    this.queue = [];
  }

  /**
   * @template T
   * @param {() => Promise<T>} task
   * @returns {Promise<T>}
   * @throws {GateBusy}
   */
  async run(task) {
    if (this.running >= this.limit) {
      if (this.queue.length >= this.maxQueue) throw new GateBusy();
      await new Promise((resolve, reject) => {
        /** @type {{ resolve: () => void, timer: NodeJS.Timeout | undefined }} */
        const waiter = { resolve: () => resolve(undefined), timer: undefined };
        waiter.timer = setTimeout(() => {
          const i = this.queue.indexOf(waiter);
          if (i >= 0) this.queue.splice(i, 1);
          reject(new GateBusy());
        }, this.waitMs);
        this.queue.push(waiter);
      });
    } else {
      this.running++;
    }
    try {
      return await task();
    } finally {
      const next = this.queue.shift();
      if (next) {
        clearTimeout(next.timer);
        next.resolve(); // the slot passes straight to the next waiter, `running` stays the same
      } else {
        this.running--;
      }
    }
  }
}
