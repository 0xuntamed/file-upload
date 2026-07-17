import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import {
  createServer,
  type IncomingHttpHeaders,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { pipeline } from "node:stream/promises";
import { compose } from "node:stream";
import { createGzip } from "node:zlib";
import { loadConfig, type ByteFlowConfig } from "./config.js";
import {
  UploadCancelledError,
  UploadTimeoutError,
  UploadTooLargeError,
  VirusSignatureError,
  InvalidContentRangeError,
  ResumableConflictError,
} from "./errors.js";
import { sendBuffer, sendJson, sendText } from "./http/responses.js";
import { MetricsRegistry } from "./metrics/metrics-registry.js";
import { LocalDiskSink } from "./storage/local-disk-sink.js";
import { NullSink } from "./storage/null-sink.js";
import type { StorageSink } from "./storage/storage-sink.js";
import { ByteLimitTransform } from "./transforms/byte-limit-transform.js";
import { ChunkHasherTransform } from "./transforms/chunk-hasher-transform.js";
import { ChunkMetricsTransform } from "./transforms/chunk-metrics-transform.js";
import { RateLimitTransform } from "./transforms/rate-limit-transform.js";
import { VirusScanMockTransform } from "./transforms/virus-scan-mock-transform.js";
import { EncryptionTransform } from "./transforms/encryption-transform.js";
import type { StorageKind } from "./uploads/types.js";
import { UploadRegistry } from "./uploads/upload-registry.js";
import {
  parseContentRange,
  ResumableUploadManager,
} from "./uploads/resumable-upload-manager.js";
import { ChecksumWorkerPool } from "./workers/checksum-worker-pool.js";
import { TcpIngestionService } from "./tcp/tcp-ingestion-service.js";

export interface ByteFlowRuntime {
  server: Server;
  config: ByteFlowConfig;
  uploads: UploadRegistry;
  metrics: MetricsRegistry;
  resumable: ResumableUploadManager;
  workers: ChecksumWorkerPool;
  tcp: TcpIngestionService;
}

const PUBLIC_FILES = new Map<string, { path: URL; contentType: string }>([
  ["/", {
    path: new URL("../public/index.html", import.meta.url),
    contentType: "text/html; charset=utf-8",
  }],
  ["/styles.css", {
    path: new URL("../public/styles.css", import.meta.url),
    contentType: "text/css; charset=utf-8",
  }],
  ["/app.js", {
    path: new URL("../public/app.js", import.meta.url),
    contentType: "text/javascript; charset=utf-8",
  }],
]);

function firstHeader(headers: IncomingHttpHeaders, name: string): string | undefined {
  const value = headers[name];
  return Array.isArray(value) ? value[0] : value;
}

function parseContentLength(request: IncomingMessage): number | undefined {
  const raw = firstHeader(request.headers, "content-length");
  if (raw === undefined) return undefined;

  const value = Number(raw);
  return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function canRespond(response: ServerResponse): boolean {
  return !response.headersSent && !response.destroyed;
}

function chooseStorage(
  kind: StorageKind,
  config: ByteFlowConfig,
): StorageSink {
  return kind === "null"
    ? new NullSink()
    : new LocalDiskSink(config.uploadDirectory, config.streamHighWaterMark);
}

function asPositiveRate(value: string | null): number | undefined {
  if (!value) return undefined;
  const rate = Number(value);
  return Number.isFinite(rate) && rate > 0 ? rate : undefined;
}

function isValidUploadId(value: string): boolean {
  return /^[a-zA-Z0-9_-]{1,100}$/.test(value);
}

function operationalMetrics(runtime: ByteFlowRuntime): Record<string, unknown> {
  const resumable = runtime.resumable.list();
  return {
    ...runtime.metrics.snapshot(),
    tcp: runtime.tcp.snapshot(),
    workers: runtime.workers.snapshot(),
    resumable: {
      receiving: resumable.filter(({ status }) => status === "receiving").length,
      processing: resumable.filter(({ status }) => status === "processing").length,
      completed: resumable.filter(({ status }) => status === "completed").length,
      cancelled: resumable.filter(({ status }) => status === "cancelled").length,
    },
  };
}

function operationalPrometheus(runtime: ByteFlowRuntime): string {
  const tcp = runtime.tcp.snapshot();
  const workers = runtime.workers.snapshot();
  const resumable = runtime.resumable.list();
  const lines = [
    runtime.metrics.prometheus().trimEnd(),
    "# TYPE byteflow_tcp_active_connections gauge",
    `byteflow_tcp_active_connections ${tcp.activeConnections}`,
    "# TYPE byteflow_tcp_connections_total counter",
    `byteflow_tcp_connections_total ${tcp.totalConnections}`,
    "# TYPE byteflow_tcp_events_total counter",
    `byteflow_tcp_events_total ${tcp.acceptedEvents}`,
    "# TYPE byteflow_tcp_rejected_connections_total counter",
    `byteflow_tcp_rejected_connections_total ${tcp.rejectedConnections}`,
    "# TYPE byteflow_tcp_batches_total counter",
    `byteflow_tcp_batches_total ${tcp.batchesWritten}`,
    "# TYPE byteflow_tcp_written_bytes_total counter",
    `byteflow_tcp_written_bytes_total ${tcp.bytesWritten}`,
    "# TYPE byteflow_worker_pool gauge",
    `byteflow_worker_pool{state=\"size\"} ${workers.size}`,
    `byteflow_worker_pool{state=\"busy\"} ${workers.busy}`,
    `byteflow_worker_pool{state=\"queued\"} ${workers.queued}`,
    "# TYPE byteflow_resumable_uploads gauge",
    `byteflow_resumable_uploads{status=\"receiving\"} ${resumable.filter(({ status }) => status === "receiving").length}`,
    `byteflow_resumable_uploads{status=\"processing\"} ${resumable.filter(({ status }) => status === "processing").length}`,
    `byteflow_resumable_uploads{status=\"completed\"} ${resumable.filter(({ status }) => status === "completed").length}`,
    `byteflow_resumable_uploads{status=\"cancelled\"} ${resumable.filter(({ status }) => status === "cancelled").length}`,
    "",
  ];
  return lines.join("\n");
}

async function receiveUpload(
  request: IncomingMessage,
  response: ServerResponse,
  url: URL,
  runtime: ByteFlowRuntime,
): Promise<void> {
  const expectedBytes = parseContentLength(request);
  if (expectedBytes !== undefined && expectedBytes > runtime.config.maxUploadBytes) {
    sendJson(response, 413, {
      error: `Content-Length exceeds the ${runtime.config.maxUploadBytes}-byte limit.`,
    });
    return;
  }

  const requestedStorage = url.searchParams.get("sink");
  if (requestedStorage !== null && requestedStorage !== "local" && requestedStorage !== "null") {
    sendJson(response, 400, { error: "sink must be either local or null." });
    return;
  }

  const storageKind: StorageKind = requestedStorage === "null" ? "null" : "local";
  const id = firstHeader(request.headers, "x-upload-id") ?? randomUUID();
  const fileName = firstHeader(request.headers, "x-file-name") ?? "upload.bin";
  const contentType = firstHeader(request.headers, "content-type") ?? "application/octet-stream";
  const rateLimit = asPositiveRate(url.searchParams.get("rate"));
  const compressionOption = url.searchParams.get("compress");
  const encryptionOption = url.searchParams.get("encrypt");
  const controller = new AbortController();

  if (!isValidUploadId(id)) {
    sendJson(response, 400, {
      error: "X-Upload-Id may contain only letters, numbers, underscores, and hyphens.",
    });
    return;
  }

  if (compressionOption !== null && compressionOption !== "gzip") {
    sendJson(response, 400, { error: "compress must be gzip when provided." });
    return;
  }
  if (encryptionOption !== null && encryptionOption !== "aes-256-gcm") {
    sendJson(response, 400, { error: "encrypt must be aes-256-gcm when provided." });
    return;
  }
  if (encryptionOption && !runtime.config.encryptionKey) {
    sendJson(response, 400, {
      error: "BYTEFLOW_ENCRYPTION_KEY is required for encrypted uploads.",
    });
    return;
  }

  try {
    runtime.uploads.create({
      id,
      fileName,
      contentType,
      storage: storageKind,
      expectedBytes,
      controller,
    });
  } catch (error) {
    sendJson(response, 409, { error: (error as Error).message });
    return;
  }

  const storage = chooseStorage(storageKind, runtime.config);
  const storedFileName = `${fileName}${compressionOption ? ".gz" : ""}${encryptionOption ? ".enc" : ""}`;
  const target = await storage.createWriteTarget({
    id,
    fileName: storedFileName,
    contentType,
  });
  const streamOptions = { highWaterMark: runtime.config.streamHighWaterMark };
  const limiter = new ByteLimitTransform(runtime.config.maxUploadBytes, streamOptions);
  const metrics = new ChunkMetricsTransform(
    (sample) => runtime.uploads.update(id, sample),
    streamOptions,
  );
  const scanner = new VirusScanMockTransform(streamOptions);
  const hasher = new ChunkHasherTransform(streamOptions);
  const rateLimiter = rateLimit
    ? new RateLimitTransform(rateLimit, streamOptions)
    : undefined;
  const compressor = compressionOption === "gzip"
    ? createGzip({ ...streamOptions, level: 6 })
    : undefined;
  const encryption = encryptionOption === "aes-256-gcm"
    ? new EncryptionTransform(runtime.config.encryptionKey!, streamOptions)
    : undefined;

  request.on("pause", () => runtime.uploads.increment(id, "pauseEvents"));
  request.on("resume", () => runtime.uploads.increment(id, "resumeEvents"));
  request.on("aborted", () => {
    controller.abort(new UploadCancelledError("The client disconnected."));
  });
  target.stream.on("drain", () => runtime.uploads.increment(id, "drainEvents"));
  response.on("close", () => {
    if (!response.writableEnded) {
      controller.abort(new UploadCancelledError("The response connection closed."));
    }
  });
  request.setTimeout(runtime.config.uploadIdleTimeoutMs, () => {
    controller.abort(new UploadTimeoutError(runtime.config.uploadIdleTimeoutMs));
  });

  try {
    const transforms: [
      NodeJS.ReadWriteStream,
      ...NodeJS.ReadWriteStream[],
      NodeJS.ReadWriteStream,
    ] = [limiter, metrics];
    if (rateLimiter) transforms.push(rateLimiter);
    transforms.push(scanner, hasher);
    if (compressor) transforms.push(compressor);
    if (encryption) transforms.push(encryption);

    const processor = compose(...transforms);
    await pipeline(request, processor, target.stream, {
      signal: controller.signal,
    });
    await target.commit();

    const completed = runtime.uploads.finish(id, "completed", {
      checksumSha256: hasher.checksum,
      storedAs: target.location,
      compression: compressor ? "gzip" : undefined,
      encryption: encryption?.metadata,
    });

    if (canRespond(response)) sendJson(response, 201, completed);
  } catch (pipelineError) {
    await target.abort();

    const failure = controller.signal.aborted && controller.signal.reason instanceof Error
      ? controller.signal.reason
      : pipelineError as Error;
    const cancelled = failure instanceof UploadCancelledError;
    const status = cancelled ? "cancelled" : "failed";
    const failed = runtime.uploads.finish(id, status, { error: failure.message });

    if (!canRespond(response)) return;

    const statusCode = failure instanceof UploadTooLargeError
      ? 413
      : failure instanceof VirusSignatureError
        ? 422
        : failure instanceof UploadTimeoutError
          ? 408
          : cancelled
            ? 499
            : 500;
    sendJson(response, statusCode, failed);
  }
}

async function receiveResumableChunk(
  request: IncomingMessage,
  response: ServerResponse,
  runtime: ByteFlowRuntime,
): Promise<void> {
  const id = firstHeader(request.headers, "upload-id")
    ?? firstHeader(request.headers, "x-upload-id");
  if (!id || !isValidUploadId(id)) {
    sendJson(response, 400, {
      error: "Upload-Id is required and must use letters, numbers, underscores, or hyphens.",
    });
    return;
  }

  let range;
  try {
    range = parseContentRange(firstHeader(request.headers, "content-range"));
  } catch (error) {
    sendJson(response, 400, { error: (error as Error).message });
    return;
  }

  const expectedChunkBytes = range.end - range.start + 1;
  const contentLength = parseContentLength(request);
  if (contentLength !== undefined && contentLength !== expectedChunkBytes) {
    sendJson(response, 400, {
      error: `Content-Length is ${contentLength}; the range describes ${expectedChunkBytes} bytes.`,
    });
    return;
  }

  const controller = new AbortController();
  request.on("aborted", () => {
    controller.abort(new UploadCancelledError("The chunk connection closed."));
  });
  response.on("close", () => {
    if (!response.writableEnded) {
      controller.abort(new UploadCancelledError("The response connection closed."));
    }
  });
  request.setTimeout(runtime.config.uploadIdleTimeoutMs, () => {
    controller.abort(new UploadTimeoutError(runtime.config.uploadIdleTimeoutMs));
  });

  try {
    const result = await runtime.resumable.receiveChunk({
      id,
      fileName: firstHeader(request.headers, "x-file-name") ?? "upload.bin",
      contentType: firstHeader(request.headers, "content-type") ?? "application/octet-stream",
      range,
      source: request,
      signal: controller.signal,
    });

    sendJson(response, result.upload.status === "completed" ? 201 : 202, result);
  } catch (chunkError) {
    const failure = controller.signal.aborted && controller.signal.reason instanceof Error
      ? controller.signal.reason
      : chunkError as Error;
    const statusCode = failure instanceof InvalidContentRangeError
      ? 400
      : failure instanceof ResumableConflictError
        ? 409
        : failure instanceof UploadTimeoutError
          ? 408
          : failure instanceof UploadCancelledError
            ? 499
            : 500;
    if (canRespond(response)) sendJson(response, statusCode, { error: failure.message });
  }
}

async function route(
  request: IncomingMessage,
  response: ServerResponse,
  runtime: ByteFlowRuntime,
): Promise<void> {
  const method = request.method ?? "GET";
  const url = new URL(request.url ?? "/", "http://localhost");

  const publicFile = PUBLIC_FILES.get(url.pathname);
  if (method === "GET" && publicFile) {
    sendBuffer(response, 200, await readFile(publicFile.path), publicFile.contentType);
    return;
  }

  if (method === "GET" && url.pathname === "/api") {
    sendJson(response, 200, {
      name: "ByteFlow",
      description: "Backpressure-aware stream processing gateway",
      endpoints: {
        upload: "POST /upload",
        resumableChunk: "POST /upload/resumable",
        resumableStatus: "GET /resumable/:id",
        tcpMetrics: "GET /tcp",
        uploads: "GET /uploads",
        uploadStatus: "GET /uploads/:id",
        cancelUpload: "DELETE /uploads/:id",
        metrics: "GET /metrics",
      },
    });
    return;
  }

  if (method === "GET" && url.pathname === "/api/health") {
    sendJson(response, 200, { status: "ok" });
    return;
  }

  if (method === "POST" && url.pathname === "/upload") {
    await receiveUpload(request, response, url, runtime);
    return;
  }

  if (method === "POST" && url.pathname === "/upload/resumable") {
    await receiveResumableChunk(request, response, runtime);
    return;
  }

  if (method === "GET" && url.pathname === "/uploads") {
    sendJson(response, 200, runtime.uploads.list());
    return;
  }

  if (method === "GET" && url.pathname === "/resumable") {
    sendJson(response, 200, runtime.resumable.list());
    return;
  }

  const uploadMatch = /^\/uploads\/([a-zA-Z0-9_-]+)$/.exec(url.pathname);
  if (uploadMatch && method === "GET") {
    const upload = runtime.uploads.get(uploadMatch[1]);
    sendJson(response, upload ? 200 : 404, upload ?? { error: "Upload not found." });
    return;
  }

  if (uploadMatch && method === "DELETE") {
    const cancelled = runtime.uploads.cancel(uploadMatch[1]);
    sendJson(
      response,
      cancelled ? 202 : 409,
      cancelled
        ? { status: "cancellation_requested", id: uploadMatch[1] }
        : { error: "Upload is missing or no longer active." },
    );
    return;
  }

  const resumableMatch = /^\/resumable\/([a-zA-Z0-9_-]+)$/.exec(url.pathname);
  if (resumableMatch && method === "GET") {
    const upload = runtime.resumable.get(resumableMatch[1]);
    sendJson(response, upload ? 200 : 404, upload ?? { error: "Resumable upload not found." });
    return;
  }

  if (resumableMatch && method === "DELETE") {
    const cancelled = await runtime.resumable.cancel(resumableMatch[1]);
    sendJson(
      response,
      cancelled ? 200 : 409,
      cancelled
        ? { status: "cancelled", id: resumableMatch[1] }
        : { error: "Upload is missing, busy, or no longer active." },
    );
    return;
  }

  if (method === "GET" && url.pathname === "/workers") {
    sendJson(response, 200, runtime.workers.snapshot());
    return;
  }

  if (method === "GET" && url.pathname === "/tcp") {
    sendJson(response, 200, runtime.tcp.snapshot());
    return;
  }

  if (method === "GET" && url.pathname === "/metrics") {
    const wantsPrometheus = url.searchParams.get("format") === "prometheus"
      || request.headers.accept?.includes("text/plain");

    if (wantsPrometheus) {
      sendText(response, 200, operationalPrometheus(runtime), "text/plain; version=0.0.4");
    } else {
      sendJson(response, 200, operationalMetrics(runtime));
    }
    return;
  }

  sendJson(response, 404, { error: "Route not found." });
}

export function createByteFlowRuntime(
  config: ByteFlowConfig = loadConfig(),
): ByteFlowRuntime {
  const uploads = new UploadRegistry();
  const metrics = new MetricsRegistry(uploads);
  const workers = new ChecksumWorkerPool();
  const resumable = new ResumableUploadManager(
    config.uploadDirectory,
    config.streamHighWaterMark,
    config.maxUploadBytes,
    workers,
  );
  const tcp = new TcpIngestionService(
    config.tcpHost,
    config.tcpPort,
    config.tcpIngestDirectory,
    config.uploadIdleTimeoutMs,
  );
  const runtime = {} as ByteFlowRuntime;

  const server = createServer((request, response) => {
    void route(request, response, runtime).catch((error: Error) => {
      console.error("Unhandled request error:", error);
      if (canRespond(response)) sendJson(response, 500, { error: "Internal server error." });
      else response.destroy(error);
    });
  });

  Object.assign(runtime, {
    server,
    config,
    uploads,
    metrics,
    resumable,
    workers,
    tcp,
  });
  return runtime;
}

export async function startByteFlow(
  config: ByteFlowConfig = loadConfig(),
): Promise<ByteFlowRuntime> {
  const runtime = createByteFlowRuntime(config);

  try {
    await runtime.tcp.start();
    await new Promise<void>((resolve, reject) => {
      runtime.server.once("error", reject);
      runtime.server.listen(config.port, config.host, () => {
        runtime.server.off("error", reject);
        resolve();
      });
    });
  } catch (error) {
    await runtime.tcp.close().catch(() => undefined);
    runtime.metrics.close();
    await runtime.workers.close();
    throw error;
  }

  console.log(`ByteFlow listening at http://${config.host}:${config.port}`);
  console.log(`TCP ingestion listening at tcp://${config.tcpHost}:${config.tcpPort}`);
  console.log(`Uploads directory: ${config.uploadDirectory}`);
  console.log(`Maximum upload size: ${config.maxUploadBytes} bytes`);
  return runtime;
}
