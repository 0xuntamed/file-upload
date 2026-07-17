import { cp, mkdir } from "node:fs/promises";

await mkdir(new URL("../dist/src/workers/", import.meta.url), { recursive: true });
await cp(
  new URL("../src/workers/checksum-worker.mjs", import.meta.url),
  new URL("../dist/src/workers/checksum-worker.mjs", import.meta.url),
);
await cp(
  new URL("../public/", import.meta.url),
  new URL("../dist/public/", import.meta.url),
  { recursive: true, force: true },
);
