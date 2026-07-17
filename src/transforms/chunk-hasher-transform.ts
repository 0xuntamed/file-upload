import { createHash } from "node:crypto";
import { Transform, type TransformCallback, type TransformOptions } from "node:stream";

export class ChunkHasherTransform extends Transform {
  private readonly hash = createHash("sha256");
  private digest?: string;

  constructor(options: TransformOptions = {}) {
    super(options);
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    this.hash.update(chunk);
    callback(null, chunk);
  }

  override _flush(callback: TransformCallback): void {
    this.digest = this.hash.digest("hex");
    callback();
  }

  get checksum(): string {
    if (!this.digest) throw new Error("Checksum requested before the stream finished.");
    return this.digest;
  }
}
