// In-memory only: client keys, counters and the hashing key never touch the disk.
import { createHmac, randomBytes } from "node:crypto";
import { LIMITS } from "./config.mjs";

// A client address is never kept as such: it becomes HMAC-SHA256(random key, address), truncated.
// The key is generated at start and replaced every 24 hours, so keys cannot be linked across days.
export class ClientKeys {
  constructor({ rotateMs = LIMITS.saltRotateMs, now = Date.now } = {}) {
    this.rotateMs = rotateMs;
    this.now = now;
    this.rotate();
  }
  rotate() {
    this.secret = randomBytes(32);
    this.rotatedAt = this.now();
  }
  keyOf(address) {
    if (this.now() - this.rotatedAt >= this.rotateMs) this.rotate();
    return createHmac("sha256", this.secret).update(String(address || "unknown")).digest("base64url").slice(0, 22);
  }
}

// Token bucket per client key, plus the client's running requests and WebSocket count.
export class ClientLimits {
  constructor({ perSecond = LIMITS.perSecond, burst = LIMITS.burst, idleMs = LIMITS.bucketIdleMs, now = Date.now } = {}) {
    Object.assign(this, { perSecond, burst, idleMs, now });
    this.clients = new Map();
    this.timer = setInterval(() => this.sweep(), 60_000);
    this.timer.unref?.();
  }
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
  // Spends `cost` credits. Returns 0 when allowed, else the seconds to wait.
  take(key, cost) {
    const entry = this.entry(key);
    if (cost > this.burst) return Math.ceil(cost / this.perSecond);
    if (entry.tokens >= cost) {
      entry.tokens -= cost;
      return 0;
    }
    return Math.max(1, Math.ceil((cost - entry.tokens) / this.perSecond));
  }
  sweep() {
    const t = this.now();
    for (const [key, entry] of this.clients) {
      if (entry.inFlight === 0 && entry.sockets === 0 && t - entry.seen > this.idleMs) this.clients.delete(key);
    }
  }
  size() {
    return this.clients.size;
  }
}

// Bounded concurrency with a bounded wait.
export class Gate {
  constructor(limit, { maxQueue = 1000, waitMs = LIMITS.queueWaitMs } = {}) {
    Object.assign(this, { limit, maxQueue, waitMs });
    this.running = 0;
    this.queue = [];
  }
  async run(task) {
    if (this.running >= this.limit) {
      if (this.queue.length >= this.maxQueue) throw new GateBusy();
      await new Promise((resolve, reject) => {
        const waiter = { resolve, timer: null };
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
        next.resolve(); // the slot passes straight to the next waiter
      } else {
        this.running--;
      }
    }
  }
}

export class GateBusy extends Error {
  constructor() {
    super("busy");
  }
}
