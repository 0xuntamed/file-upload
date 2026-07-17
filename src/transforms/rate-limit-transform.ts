import { Transform, type TransformCallback, type TransformOptions } from "node:stream";

export class RateLimitTransform extends Transform {
  private nextChunkAt = Date.now();
  private timer?: NodeJS.Timeout;
  private pendingCallback?: TransformCallback;

  constructor(
    private readonly bytesPerSecond: number,
    options: TransformOptions = {},
  ) {
    super(options);

    if (!Number.isFinite(bytesPerSecond) || bytesPerSecond <= 0) {
      throw new Error("Rate limit must be a positive number of bytes per second.");
    }
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    const now = Date.now();
    const durationMs = (chunk.length / this.bytesPerSecond) * 1000;
    this.nextChunkAt = Math.max(this.nextChunkAt, now) + durationMs;
    const delayMs = Math.max(0, this.nextChunkAt - now);

    this.pendingCallback = callback;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.pendingCallback = undefined;
      callback(null, chunk);
    }, delayMs);
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;

    const pendingCallback = this.pendingCallback;
    this.pendingCallback = undefined;
    pendingCallback?.(error ?? new Error("Rate-limited stream was destroyed."));
    callback(error);
  }
}
