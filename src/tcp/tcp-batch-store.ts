import { appendFile, mkdir } from "node:fs/promises";
import path from "node:path";
import type { IngestedEvent } from "./json-validator-transform.js";

export class TcpBatchStore {
  private pending: Promise<void> = Promise.resolve();
  private initialized = false;

  constructor(
    private readonly directory: string,
    private readonly onBatchStored: (records: number, bytes: number) => void,
  ) {}

  writeBatch(events: IngestedEvent[]): Promise<void> {
    if (events.length === 0) return Promise.resolve();

    const payload = `${events.map((event) => JSON.stringify(event)).join("\n")}\n`;
    const operation = this.pending.then(async () => {
      if (!this.initialized) {
        await mkdir(this.directory, { recursive: true });
        this.initialized = true;
      }
      await appendFile(path.join(this.directory, "events.jsonl"), payload, "utf8");
      this.onBatchStored(events.length, Buffer.byteLength(payload));
    });
    this.pending = operation.catch(() => undefined);
    return operation;
  }

  async flush(): Promise<void> {
    await this.pending;
  }
}
