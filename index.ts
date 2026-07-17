import { startByteFlow } from "./src/server.js";

const running = await startByteFlow();

async function shutDown(signal: string): Promise<void> {
  console.log(`\n${signal} received. Stopping ByteFlow...`);

  await Promise.all([
    new Promise<void>((resolve) => running.server.close(() => resolve())),
    running.tcp.close(),
  ]);
  running.metrics.close();
  await running.workers.close();
  process.exit(0);
}

process.once("SIGINT", () => void shutDown("SIGINT"));
process.once("SIGTERM", () => void shutDown("SIGTERM"));
