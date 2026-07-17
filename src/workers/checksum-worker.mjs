import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { parentPort } from "node:worker_threads";

if (!parentPort) throw new Error("Checksum worker requires a parent port.");

parentPort.on("message", ({ id, filePath }) => {
  const hash = createHash("sha256");
  const input = createReadStream(filePath);

  input.on("data", (chunk) => hash.update(chunk));
  input.on("end", () => {
    parentPort.postMessage({ id, checksum: hash.digest("hex") });
  });
  input.on("error", (error) => {
    parentPort.postMessage({ id, error: error.message });
  });
});
