import { StringDecoder } from "node:string_decoder";
import { Transform, type TransformCallback } from "node:stream";
import { LineTooLongError } from "../errors.js";

export class LineParserTransform extends Transform {
  private readonly decoder = new StringDecoder("utf8");
  private buffered = "";

  constructor(private readonly maxLineBytes = 1024 * 1024) {
    super({ readableObjectMode: true });
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    this.buffered += this.decoder.write(chunk);

    if (Buffer.byteLength(this.buffered) > this.maxLineBytes && !this.buffered.includes("\n")) {
      callback(new LineTooLongError(this.maxLineBytes));
      return;
    }

    const lines = this.buffered.split("\n");
    this.buffered = lines.pop() ?? "";

    for (const rawLine of lines) {
      const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
      if (Buffer.byteLength(line) > this.maxLineBytes) {
        callback(new LineTooLongError(this.maxLineBytes));
        return;
      }
      if (line.length > 0) this.push(line);
    }

    callback();
  }

  override _flush(callback: TransformCallback): void {
    this.buffered += this.decoder.end();
    const line = this.buffered.endsWith("\r")
      ? this.buffered.slice(0, -1)
      : this.buffered;

    if (Buffer.byteLength(line) > this.maxLineBytes) {
      callback(new LineTooLongError(this.maxLineBytes));
      return;
    }
    if (line.length > 0) this.push(line);
    callback();
  }
}
