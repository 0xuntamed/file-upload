import { Transform, type TransformCallback, type TransformOptions } from "node:stream";

export interface ChunkMetrics {
  bytesReceived: number;
  throughputBytesPerSecond: number;
  readableLength: number;
  writableLength: number;
  readableHighWaterMark: number;
  writableHighWaterMark: number;
}

export class ChunkMetricsTransform extends Transform {
  private readonly startedAt = process.hrtime.bigint();
  private bytesReceived = 0;

  constructor(
    private readonly onMetrics: (metrics: ChunkMetrics) => void,
    options: TransformOptions = {},
  ) {
    super(options);
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    this.bytesReceived += chunk.length;
    const elapsedSeconds = Math.max(
      Number(process.hrtime.bigint() - this.startedAt) / 1_000_000_000,
      0.001,
    );

    this.onMetrics({
      bytesReceived: this.bytesReceived,
      throughputBytesPerSecond: this.bytesReceived / elapsedSeconds,
      readableLength: this.readableLength,
      writableLength: this.writableLength,
      readableHighWaterMark: this.readableHighWaterMark,
      writableHighWaterMark: this.writableHighWaterMark,
    });

    callback(null, chunk);
  }
}
