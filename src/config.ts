import path from "node:path";

export interface ByteFlowConfig {
  host: string;
  port: number;
  tcpHost: string;
  tcpPort: number;
  tcpIngestDirectory: string;
  uploadDirectory: string;
  maxUploadBytes: number;
  uploadIdleTimeoutMs: number;
  streamHighWaterMark: number;
  encryptionKey?: Buffer;
}

function positiveNumber(value: string | undefined, fallback: number): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function encryptionKey(value: string | undefined): Buffer | undefined {
  if (!value) return undefined;
  const key = Buffer.from(value, "base64");
  if (key.length !== 32) {
    throw new Error("BYTEFLOW_ENCRYPTION_KEY must be a base64-encoded 32-byte key.");
  }
  return key;
}

export function loadConfig(): ByteFlowConfig {
  return {
    host: process.env.HOST ?? "127.0.0.1",
    port: positiveNumber(process.env.PORT, 3000),
    tcpHost: process.env.TCP_HOST ?? process.env.HOST ?? "127.0.0.1",
    tcpPort: positiveNumber(process.env.TCP_PORT, 9000),
    tcpIngestDirectory: path.resolve(process.env.TCP_INGEST_DIR ?? "tcp-ingest"),
    uploadDirectory: path.resolve(process.env.UPLOAD_DIR ?? "uploads"),
    maxUploadBytes: positiveNumber(
      process.env.MAX_UPLOAD_BYTES,
      10 * 1024 * 1024 * 1024,
    ),
    uploadIdleTimeoutMs: positiveNumber(
      process.env.UPLOAD_IDLE_TIMEOUT_MS,
      30_000,
    ),
    streamHighWaterMark: positiveNumber(
      process.env.STREAM_HIGH_WATER_MARK,
      64 * 1024,
    ),
    encryptionKey: encryptionKey(process.env.BYTEFLOW_ENCRYPTION_KEY),
  };
}
