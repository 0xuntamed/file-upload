import assert from "node:assert/strict";
import { createDecipheriv, createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { gunzipSync } from "node:zlib";
import type { ByteFlowConfig } from "../src/config.js";
import {
  createByteFlowRuntime,
  type ByteFlowRuntime,
} from "../src/server.js";

let runtime: ByteFlowRuntime;
let temporaryRoot: string;
let baseUrl: string;
const encryptionKey = Buffer.alloc(32, 7);

before(async () => {
  temporaryRoot = await mkdtemp(path.join(tmpdir(), "byteflow-test-"));
  const config: ByteFlowConfig = {
    host: "127.0.0.1",
    port: 0,
    tcpHost: "127.0.0.1",
    tcpPort: 0,
    uploadDirectory: path.join(temporaryRoot, "uploads"),
    tcpIngestDirectory: path.join(temporaryRoot, "tcp"),
    maxUploadBytes: 1024 * 1024,
    uploadIdleTimeoutMs: 5_000,
    streamHighWaterMark: 16 * 1024,
    encryptionKey,
  };
  runtime = createByteFlowRuntime(config);
  await runtime.tcp.start();
  await new Promise<void>((resolve, reject) => {
    runtime.server.once("error", reject);
    runtime.server.listen(0, config.host, () => resolve());
  });
  const address = runtime.server.address() as AddressInfo;
  baseUrl = `http://${address.address}:${address.port}`;
});

test("optional stages gzip and encrypt before local storage", async () => {
  const body = Buffer.from("compressible payload ".repeat(100));
  const response = await fetch(
    `${baseUrl}/upload?compress=gzip&encrypt=aes-256-gcm`,
    {
      method: "POST",
      headers: {
        "content-type": "text/plain",
        "x-file-name": "protected.txt",
        "x-upload-id": "encrypted-test",
      },
      body,
    },
  );
  const upload = await response.json() as {
    compression: string;
    encryption: { ivBase64: string; authTagBase64: string };
    storedAs: string;
  };

  assert.equal(response.status, 201);
  assert.equal(upload.compression, "gzip");
  const encrypted = await readFile(
    path.join(temporaryRoot, "uploads", upload.storedAs),
  );
  const decipher = createDecipheriv(
    "aes-256-gcm",
    encryptionKey,
    Buffer.from(upload.encryption.ivBase64, "base64"),
  );
  decipher.setAuthTag(Buffer.from(upload.encryption.authTagBase64, "base64"));
  const compressed = Buffer.concat([decipher.update(encrypted), decipher.final()]);
  assert.deepEqual(gunzipSync(compressed), body);
});

after(async () => {
  await new Promise<void>((resolve) => runtime.server.close(() => resolve()));
  await runtime.tcp.close();
  runtime.metrics.close();
  await runtime.workers.close();
  await rm(temporaryRoot, { recursive: true, force: true });
});

test("HTTP upload commits the file and returns its checksum", async () => {
  const body = Buffer.from("a streamed payload");
  const response = await fetch(`${baseUrl}/upload`, {
    method: "POST",
    headers: {
      "content-type": "application/octet-stream",
      "x-file-name": "payload.bin",
      "x-upload-id": "http-test",
    },
    body,
  });
  const upload = await response.json() as {
    status: string;
    checksumSha256: string;
    storedAs: string;
  };

  assert.equal(response.status, 201);
  assert.equal(upload.status, "completed");
  assert.equal(
    upload.checksumSha256,
    createHash("sha256").update(body).digest("hex"),
  );
  assert.deepEqual(
    await readFile(path.join(temporaryRoot, "uploads", upload.storedAs)),
    body,
  );
});

test("resumable upload joins ranges and finalizes in a worker", async () => {
  const complete = Buffer.from("hello world");
  const headers = {
    "content-type": "text/plain",
    "upload-id": "resume-test",
    "x-file-name": "hello.txt",
  };

  const first = await fetch(`${baseUrl}/upload/resumable`, {
    method: "POST",
    headers: { ...headers, "content-range": "bytes 0-5/11" },
    body: complete.subarray(0, 6),
  });
  const firstResult = await first.json() as { upload: { nextOffset: number } };
  assert.equal(first.status, 202);
  assert.equal(firstResult.upload.nextOffset, 6);

  const second = await fetch(`${baseUrl}/upload/resumable`, {
    method: "POST",
    headers: { ...headers, "content-range": "bytes 6-10/11" },
    body: complete.subarray(6),
  });
  const secondResult = await second.json() as {
    upload: { status: string; checksumSha256: string; storedAs: string };
  };
  assert.equal(second.status, 201);
  assert.equal(secondResult.upload.status, "completed");
  assert.equal(
    secondResult.upload.checksumSha256,
    createHash("sha256").update(complete).digest("hex"),
  );
});

test("TCP service parses newline JSON and writes a batch", async () => {
  const tcpPort = runtime.tcp.snapshot().port;
  await new Promise<void>((resolve, reject) => {
    const socket = createConnection({ host: "127.0.0.1", port: tcpPort });
    socket.once("connect", () => {
      socket.end('{"level":"info","message":"from test"}\n');
    });
    socket.once("close", () => resolve());
    socket.once("error", reject);
  });

  const deadline = Date.now() + 2_000;
  while (runtime.tcp.snapshot().batchesWritten === 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }

  const events = await readFile(
    path.join(temporaryRoot, "tcp", "events.jsonl"),
    "utf8",
  );
  const parsed = JSON.parse(events.trim()) as Record<string, unknown>;
  assert.equal(parsed.message, "from test");
  assert.equal(runtime.tcp.snapshot().acceptedEvents, 1);
});
