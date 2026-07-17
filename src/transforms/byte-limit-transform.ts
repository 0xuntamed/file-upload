import { Transform, type TransformCallback, type TransformOptions } from "node:stream";
import { UploadTooLargeError } from "../errors.js";

export class ByteLimitTransform extends Transform {
  private totalBytes = 0;

  constructor(
    private readonly limitBytes: number,
    options: TransformOptions = {},
  ) {
    super(options);
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    this.totalBytes += chunk.length;

    if (this.totalBytes > this.limitBytes) {
      callback(new UploadTooLargeError(this.limitBytes));
      return;
    }

    callback(null, chunk);
  }

  get processedBytes(): number {
    return this.totalBytes;
  }
}
