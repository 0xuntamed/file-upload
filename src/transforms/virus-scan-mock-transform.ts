import { Transform, type TransformCallback, type TransformOptions } from "node:stream";
import { VirusSignatureError } from "../errors.js";

const TEST_SIGNATURE = Buffer.from("EICAR-STANDARD-ANTIVIRUS-TEST-FILE");

export class VirusScanMockTransform extends Transform {
  private tail = Buffer.alloc(0);

  constructor(options: TransformOptions = {}) {
    super(options);
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    const searchable = Buffer.concat([this.tail, chunk]);

    if (searchable.includes(TEST_SIGNATURE)) {
      callback(new VirusSignatureError());
      return;
    }

    const tailLength = Math.min(TEST_SIGNATURE.length - 1, searchable.length);
    this.tail = searchable.subarray(searchable.length - tailLength);
    callback(null, chunk);
  }
}
