// Dependencies:
//   npm install @solana/web3.js axios http-proxy-agent https-proxy-agent

import axios, { type AxiosInstance } from "axios";
import { Agent as HttpAgent } from "node:http";
import { Agent as HttpsAgent } from "node:https";
import { randomInt } from "node:crypto";
import { HttpProxyAgent } from "http-proxy-agent";
import { HttpsProxyAgent } from "https-proxy-agent";
import { PublicKey, Transaction, VersionedTransaction } from "@solana/web3.js";

const STATIC_TIP_ACCOUNTS = [
  "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
  "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
  "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
  "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
  "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
  "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
  "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
  "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
] as const;

type RpcEnvelope<T> = { jsonrpc?: string; result?: T; id?: number; error?: unknown };
type RpcContext = { slot: number };
type InflightBundleRecord = { bundle_id: string; status: string; landed_slot?: number };
type WireBundleRecord = {
  bundle_id: string;
  transactions: string[];
  slot: number;
  confirmation_status?: string;
  confirmationStatus?: string;
  err: unknown;
};

export type SubmittedTransaction = { signature: string; bundleId?: string };
export type BundleRecord = {
  bundle_id: string;
  transactions: string[];
  slot: number;
  confirmation_status: string;
  err: unknown;
};

let globalTransport: AxiosInstance | undefined;

const MAINNET_BLOCK_ENGINE = "mainnet.block-engine.jito.wtf";
const MAX_IDLE_CONNECTIONS = 4;
const REQUEST_TIMEOUT_MS = 1_000;
const CONNECT_TIMEOUT_MS = 1_000;

export class BlockEngineGateway {
  private readonly host: string;
  private readonly transport: AxiosInstance;

  private constructor(endpoint: string, transport: AxiosInstance) {
    this.host = normalizeHost(endpoint);
    this.transport = transport;
  }

  static fromDefault(): BlockEngineGateway {
    return BlockEngineGateway.open(MAINNET_BLOCK_ENGINE);
  }

  static open(endpoint: string): BlockEngineGateway {
    return BlockEngineGateway.withTransport(endpoint, sharedTransport());
  }

  static withTransport(endpoint: string, transport: AxiosInstance): BlockEngineGateway {
    return new BlockEngineGateway(endpoint, transport);
  }

  endpoint(): string {
    return this.host;
  }

  publishBundle(transactions: VersionedTransaction[], timeoutMs: number): Promise<string> {
    return this.publishBase64Bundle(transactions.map(encodeVersionedWireTx), timeoutMs);
  }

  publishBundleWithUuid(
    transactions: VersionedTransaction[],
    timeoutMs: number,
    apiToken?: string,
  ): Promise<string> {
    return this.publishBase64BundleWithUuid(
      transactions.map(encodeVersionedWireTx),
      timeoutMs,
      apiToken,
    );
  }

  publishLegacyBundle(transactions: Transaction[], timeoutMs: number): Promise<string> {
    return this.publishBase64Bundle(transactions.map(encodeLegacyWireTx), timeoutMs);
  }

  publishBase64Bundle(encodedTransactions: string[], timeoutMs: number): Promise<string> {
    return this.publishBase64BundleWithUuid(encodedTransactions, timeoutMs);
  }

  async publishBase64BundleWithUuid(
    encodedTransactions: string[],
    timeoutMs: number,
    apiToken?: string,
  ): Promise<string> {
    if (encodedTransactions.length === 0) {
      throw new Error("cannot send empty Jito bundle");
    }
    return this.rpc<string>("/api/v1/bundles", "sendBundle", [
      encodedTransactions,
      { encoding: "base64" },
    ], timeoutMs, apiToken);
  }

  publishTransaction(tx: VersionedTransaction, timeoutMs: number): Promise<SubmittedTransaction> {
    return this.publishBase64Transaction(encodeVersionedWireTx(tx), timeoutMs);
  }

  publishTransactionWithUuid(
    tx: VersionedTransaction,
    timeoutMs: number,
    apiToken?: string,
  ): Promise<SubmittedTransaction> {
    return this.publishBase64TransactionWithUuid(encodeVersionedWireTx(tx), timeoutMs, apiToken);
  }

  publishBase64Transaction(
    encodedTransaction: string,
    timeoutMs: number,
  ): Promise<SubmittedTransaction> {
    return this.publishBase64TransactionWithUuid(encodedTransaction, timeoutMs);
  }

  async publishBase64TransactionWithUuid(
    encodedTransaction: string,
    timeoutMs: number,
    apiToken?: string,
  ): Promise<SubmittedTransaction> {
    if (!encodedTransaction.trim()) {
      throw new Error("cannot send empty Jito transaction");
    }
    const response = await this.transport.post<RpcEnvelope<string>>(
      `https://${this.host}:443/api/v1/transactions?bundleOnly=true`,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "sendTransaction",
        params: [encodedTransaction, { encoding: "base64" }],
      },
      { timeout: timeoutMs, headers: buildHeaders(apiToken) },
    );
    return {
      signature: unwrap(response.data, "sendTransaction"),
      bundleId: Array.isArray(response.headers["x-bundle-id"])
        ? response.headers["x-bundle-id"][0]
        : response.headers["x-bundle-id"],
    };
  }

  async fetchInflightBundleStatuses(
    bundleIds: string[],
    timeoutMs: number,
  ): Promise<[RpcContext | undefined, InflightBundleRecord[]]> {
    assertBundleIds(bundleIds, "getInflightBundleStatuses");
    const result = await this.rpc<{ context?: RpcContext; value: InflightBundleRecord[] } | undefined>(
      "/api/v1/getInflightBundleStatuses",
      "getInflightBundleStatuses",
      [bundleIds],
      timeoutMs,
    );
    return result ? [result.context, result.value ?? []] : [undefined, []];
  }

  async fetchBundleStatuses(
    bundleIds: string[],
    timeoutMs: number,
  ): Promise<[RpcContext | undefined, BundleRecord[]]> {
    assertBundleIds(bundleIds, "getBundleStatuses");
    const result = await this.rpc<{ context?: RpcContext; value: WireBundleRecord[] } | undefined>(
      "/api/v1/getBundleStatuses",
      "getBundleStatuses",
      [bundleIds],
      timeoutMs,
    );
    if (!result) {
      return [undefined, []];
    }
    return [result.context, result.value.map((item) => ({
      bundle_id: item.bundle_id,
      transactions: item.transactions ?? [],
      slot: item.slot,
      confirmation_status: item.confirmation_status ?? item.confirmationStatus ?? "",
      err: item.err,
    }))];
  }

  private async rpc<T>(
    path: string,
    method: string,
    params: unknown,
    timeoutMs: number,
    apiToken?: string,
  ): Promise<T> {
    const response = await this.transport.post<RpcEnvelope<T>>(
      `https://${this.host}:443${path}`,
      { jsonrpc: "2.0", id: 1, method, params },
      { timeout: timeoutMs, headers: buildHeaders(apiToken) },
    );
    return unwrap(response.data, method);
  }
}

export class RouteBinding {
  constructor(
    readonly proxy: string,
    readonly endpoint: string,
    private readonly transport: AxiosInstance,
  ) {}

  publishBase64Bundle(encodedTransactions: string[], timeoutMs: number): Promise<string> {
    return BlockEngineGateway.withTransport(this.endpoint, this.transport).publishBase64Bundle(
      encodedTransactions,
      timeoutMs,
    );
  }
}

export class RoutePool {
  private readonly routesList: RouteBinding[];
  private cursor = 0;

  constructor(proxies: string[], endpoints: string[]) {
    const hosts = endpoints.map((item) => item.trim()).filter(Boolean);
    if (hosts.length === 0) {
      throw new Error("at least one Jito endpoint is required");
    }
    this.routesList = [];
    for (const proxy of proxies.length === 0 ? ["localhost"] : proxies) {
      for (const endpoint of hosts) {
        this.routesList.push(new RouteBinding(
          proxy,
          endpoint,
          proxy === "localhost" ? sharedTransport() : buildTransport(proxy),
        ));
      }
    }
  }

  nextRoute(): RouteBinding {
    const route = this.routesList[this.cursor % this.routesList.length];
    this.cursor += 1;
    return route;
  }

  routes(): RouteBinding[] {
    return this.routesList;
  }
}

export function pickRandomTipAccount(): PublicKey {
  return new PublicKey(STATIC_TIP_ACCOUNTS[randomInt(0, STATIC_TIP_ACCOUNTS.length)]);
}

export function encodeVersionedWireTx(transaction: VersionedTransaction): string {
  return Buffer.from(transaction.serialize()).toString("base64");
}

export function encodeLegacyWireTx(transaction: Transaction): string {
  return Buffer.from(transaction.serialize({
    requireAllSignatures: false,
    verifySignatures: false,
  })).toString("base64");
}

function sharedTransport(): AxiosInstance {
  if (!globalTransport) {
    globalTransport = buildTransport();
  }
  return globalTransport;
}

function buildTransport(proxy?: string): AxiosInstance {
  return axios.create({
    timeout: REQUEST_TIMEOUT_MS,
    validateStatus: () => true,
    proxy: false,
    httpAgent: proxy
      ? new HttpProxyAgent(proxy)
      : new HttpAgent({ keepAlive: true, maxFreeSockets: MAX_IDLE_CONNECTIONS }),
    httpsAgent: proxy
      ? new HttpsProxyAgent(proxy)
      : new HttpsAgent({
          keepAlive: true,
          maxFreeSockets: MAX_IDLE_CONNECTIONS,
          timeout: CONNECT_TIMEOUT_MS,
          rejectUnauthorized: false,
        }),
  });
}

function normalizeHost(endpoint: string): string {
  const clean = endpoint.trim();
  if (!clean) {
    throw new Error("jito endpoint must not be empty");
  }
  return clean;
}

function assertBundleIds(bundleIds: string[], methodName: string): void {
  if (bundleIds.length === 0) {
    throw new Error("bundle_ids cannot be empty");
  }
  if (bundleIds.length > 5) {
    throw new Error(`Jito ${methodName} supports up to 5 bundle_ids`);
  }
}

function buildHeaders(apiToken?: string): Record<string, string> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (apiToken !== undefined) {
    if (!apiToken) {
      throw new Error("invalid jito apiToken header value");
    }
    headers["x-jito-auth"] = apiToken;
  }
  return headers;
}

function unwrap<T>(payload: RpcEnvelope<T>, method: string): T {
  if (payload.result !== undefined) {
    return payload.result;
  }
  if (payload.error !== undefined) {
    throw new Error(`Jito RPC error for ${method}: ${JSON.stringify(payload.error)}`);
  }
  throw new Error(`Jito RPC response missing both result and error for ${method}`);
}
