import { Writable, type WritableOptions } from "node:stream";
import type { IngestedEvent } from "./json-validator-transform.js";
import type { TcpBatchStore } from "./tcp-batch-store.js";

export class BatchWriter extends Writable {
  private batch: IngestedEvent[] = [];
  private timer?: NodeJS.Timeout;

  constructor(
    private readonly store: TcpBatchStore,
    private readonly batchSize = 100,
    private readonly flushIntervalMs = 250,
    options: WritableOptions = {},
  ) {
    super({ ...options, objectMode: true });
  }

  override _write(
    event: IngestedEvent,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    this.batch.push(event);

    if (this.batch.length >= this.batchSize) {
      void this.flushBatch().then(() => callback(), callback);
      return;
    }

    this.scheduleFlush();
    callback();
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.clearTimer();
    void this.flushBatch().then(() => callback(), callback);
  }

  override _destroy(
    error: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    this.clearTimer();
    void this.flushBatch().then(() => callback(error), callback);
  }

  private scheduleFlush(): void {
    if (this.timer) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.flushBatch().catch((error: Error) => this.destroy(error));
    }, this.flushIntervalMs);
  }

  private clearTimer(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
  }

  private async flushBatch(): Promise<void> {
    this.clearTimer();
    const pending = this.batch;
    this.batch = [];
    await this.store.writeBatch(pending);
  }
}
