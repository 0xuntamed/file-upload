import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import test from "node:test";
import { VirusSignatureError } from "../src/errors.js";
import { ByteLimitTransform } from "../src/transforms/byte-limit-transform.js";
import { ChunkHasherTransform } from "../src/transforms/chunk-hasher-transform.js";
import { ChunkMetricsTransform } from "../src/transforms/chunk-metrics-transform.js";
import { VirusScanMockTransform } from "../src/transforms/virus-scan-mock-transform.js";

test("streams bytes unchanged while collecting metrics and SHA-256", async () => {
  const chunks = [Buffer.from("byte"), Buffer.from("flow")];
  const output: Buffer[] = [];
  let bytesReceived = 0;
  const hasher = new ChunkHasherTransform();

  await pipeline(
    Readable.from(chunks),
    new ByteLimitTransform(8),
    new ChunkMetricsTransform((metrics) => {
      bytesReceived = metrics.bytesReceived;
    }),
    hasher,
    new Writable({
      write(chunk, _encoding, callback) {
        output.push(chunk);
        callback();
      },
    }),
  );

  assert.equal(Buffer.concat(output).toString(), "byteflow");
  assert.equal(bytesReceived, 8);
  assert.equal(
    hasher.checksum,
    createHash("sha256").update("byteflow").digest("hex"),
  );
});

test("mock scanner catches a signature split across chunks", async () => {
  await assert.rejects(
    pipeline(
      Readable.from([
        Buffer.from("prefix-EICAR-STANDARD-"),
        Buffer.from("ANTIVIRUS-TEST-FILE-suffix"),
      ]),
      new VirusScanMockTransform(),
      new Writable({ write(_chunk, _encoding, callback) { callback(); } }),
    ),
    VirusSignatureError,
  );
});
