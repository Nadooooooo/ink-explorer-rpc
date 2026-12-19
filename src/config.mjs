// @ts-check
// Settings of the public gateway. Everything that a user of the endpoint can feel (limits, third
// parties) is also printed on the landing page and in the privacy policy, from these same values.

export const POLICY_VERSION = "2026-12-18";
// Where people can reach the operator, and the public source of this gateway once published.
export const CONTACT_URL = process.env.CONTACT_URL || "https://github.com/Nadooooooo";
export const SOURCE_URL = process.env.SOURCE_URL || "";

export const LIMITS = {
  bodyBytes: 1024 * 1024, // largest HTTP body or WebSocket message
  batchItems: 100, // calls in one JSON-RPC batch
  logsBlockRange: 10_000, // eth_getLogs / eth_newFilter span
  rawTxBytes: 256 * 1024, // signed transaction size
  // Per client: a bucket of `burst` call credits that refills at `perSecond`.
  perSecond: 50,
  burst: 250,
  clientInFlight: 24, // requests a single client may have running at once
  wsPerClient: 20, // WebSocket connections per client
  wsTotal: 2000,
  subscriptionsPerSocket: 50,
  wsBufferedBytes: 8 * 1024 * 1024, // a socket that falls further behind is closed
  heavyPerBatch: 10, // eth_getLogs, eth_getBlockReceipts, eth_getFilterLogs in one batch
  // Largest answer relayed for one request. An answer is held about four times over while it is
  // read, parsed and written back, and 24 can run at once for one client: keep this well under
  // the service's 1 GiB memory limit.
  responseBytes: 8 * 1024 * 1024,
  // Answers being read at the same time, all requests together. Past it a request is told the
  // server is busy instead of growing the process towards its memory limit.
  readingBytes: 128 * 1024 * 1024,
  callTimeoutMs: 30_000,
  localConcurrency: 64, // calls running on our own node at once (the explorer keeps priority)
  archiveConcurrency: 12, // calls relayed to a history provider at once
  queueWaitMs: 15_000,
  bucketIdleMs: 10 * 60_000, // counters of an idle client are forgotten after this
  saltRotateMs: 24 * 60 * 60_000,
};

// Heavier calls spend more credit.
export const WEIGHTS = {
  eth_getLogs: 5,
  eth_getFilterLogs: 5,
  eth_getBlockReceipts: 4,
  eth_call: 2,
  eth_estimateGas: 2,
  eth_createAccessList: 2,
  eth_simulateV1: 4,
  eth_getProof: 3,
  eth_feeHistory: 2,
};

// Our full nodes keep state, receipts and logs for the last ~10,064 blocks; keep a margin.
export const LOCAL_HISTORY_BLOCKS = 10_000;
// The local node counts as healthy when its latest block is at most this old.
export const MAX_HEAD_AGE_SECONDS = 60;

/**
 * One public endpoint. The gateway runs one HTTP listener per network.
 * @typedef {object} Network
 * @property {string} key        short id used in logs ("ink", "ink-sepolia")
 * @property {string} name       human name shown on the pages
 * @property {number} chainId
 * @property {number} [port]     loopback port the tunnel forwards to
 * @property {string} host       public host name, used in page links
 * @property {string} localHttp  our own node, HTTP JSON-RPC
 * @property {string} localWs    our own node, WebSocket JSON-RPC (subscriptions)
 * @property {string[]} archive  history providers, tried in this order
 * @property {string} explorer   block explorer linked from the pages
 */

/** @type {Record<string, Network>} */
export const NETWORKS = {
  ink: {
    key: "ink",
    name: "Ink",
    chainId: 57073,
    port: Number(process.env.RPC_PORT_INK || 8750),
    host: "rpc.inkexplorer.xyz",
    localHttp: process.env.LOCAL_HTTP_INK || "http://127.0.0.1:8545",
    localWs: process.env.LOCAL_WS_INK || "ws://127.0.0.1:8546",
    // History beyond our node's window, and everything while our node is in maintenance.
    archive: (process.env.ARCHIVE_INK || "https://ink.drpc.org,https://ink-rpc.publicnode.com").split(","),
    explorer: "https://inkexplorer.xyz",
  },
  "ink-sepolia": {
    key: "ink-sepolia",
    name: "Ink Sepolia",
    chainId: 763373,
    port: Number(process.env.RPC_PORT_INK_SEPOLIA || 8751),
    host: "rpc-sepolia.inkexplorer.xyz",
    localHttp: process.env.LOCAL_HTTP_INK_SEPOLIA || "http://127.0.0.1:8645",
    localWs: process.env.LOCAL_WS_INK_SEPOLIA || "ws://127.0.0.1:8646",
    archive: (process.env.ARCHIVE_INK_SEPOLIA || "https://ink-sepolia.drpc.org,https://ink-sepolia-rpc.publicnode.com").split(","),
    explorer: "https://inkexplorer.xyz/testnet",
  },
};

export const ARCHIVE_NAMES = {
  "drpc.org": { name: "dRPC", privacy: "https://drpc.org/privacy-policy" },
  "publicnode.com": { name: "PublicNode", privacy: "https://www.publicnode.com/privacy" },
};

/**
 * Display name of a history provider, from its URL.
 * @param {string} url
 * @returns {string}
 */
export function archiveLabel(url) {
  const host = new URL(url).hostname;
  for (const [suffix, info] of Object.entries(ARCHIVE_NAMES)) if (host.endsWith(suffix)) return info.name;
  return host;
}

// Calls a public endpoint may make. Everything else gets "method not supported".
export const ALLOWED_METHODS = new Set([
  "eth_blockNumber", "eth_chainId", "eth_syncing", "eth_gasPrice", "eth_maxPriorityFeePerGas",
  "eth_feeHistory", "eth_blobBaseFee", "eth_getBalance", "eth_getCode", "eth_getStorageAt",
  "eth_getTransactionCount", "eth_getProof", "eth_getAccount", "eth_call", "eth_estimateGas",
  "eth_createAccessList", "eth_simulateV1", "eth_getBlockByNumber", "eth_getBlockByHash",
  "eth_getBlockReceipts", "eth_getBlockTransactionCountByHash", "eth_getBlockTransactionCountByNumber",
  "eth_getUncleCountByBlockHash", "eth_getUncleCountByBlockNumber", "eth_getUncleByBlockHashAndIndex",
  "eth_getUncleByBlockNumberAndIndex", "eth_getTransactionByHash", "eth_getRawTransactionByHash",
  "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex",
  "eth_getTransactionReceipt", "eth_getLogs", "eth_newFilter", "eth_newBlockFilter",
  "eth_newPendingTransactionFilter", "eth_getFilterChanges", "eth_getFilterLogs", "eth_uninstallFilter",
  "eth_sendRawTransaction", "eth_accounts", "eth_protocolVersion", "eth_subscribe", "eth_unsubscribe",
  "net_version", "net_listening", "net_peerCount", "web3_clientVersion", "web3_sha3",
]);

export const HEAVY = new Set(["eth_getLogs", "eth_getBlockReceipts", "eth_getFilterLogs"]);

// Only meaningful over a WebSocket.
export const WS_ONLY = new Set(["eth_subscribe", "eth_unsubscribe"]);
// Answered from our own node only: they refer to state kept by that node.
export const LOCAL_ONLY = new Set([
  "eth_newFilter", "eth_newBlockFilter", "eth_newPendingTransactionFilter", "eth_getFilterChanges",
  "eth_getFilterLogs", "eth_uninstallFilter", "eth_subscribe", "eth_unsubscribe",
]);
export const SUBSCRIPTION_KINDS = new Set(["newHeads", "logs", "newPendingTransactions", "syncing"]);
