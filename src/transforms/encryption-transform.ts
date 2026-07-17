import { createCipheriv, randomBytes, type CipherGCM } from "node:crypto";
import { Transform, type TransformCallback, type TransformOptions } from "node:stream";

export interface EncryptionMetadata {
  algorithm: "aes-256-gcm";
  ivBase64: string;
  authTagBase64: string;
}

export class EncryptionTransform extends Transform {
  private readonly iv = randomBytes(12);
  private readonly cipher: CipherGCM;
  private authTag?: Buffer;

  constructor(key: Buffer, options: TransformOptions = {}) {
    super(options);
    if (key.length !== 32) throw new Error("AES-256-GCM requires a 32-byte key.");
    this.cipher = createCipheriv("aes-256-gcm", key, this.iv);
  }

  override _transform(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    try {
      callback(null, this.cipher.update(chunk));
    } catch (error) {
      callback(error as Error);
    }
  }

  override _flush(callback: TransformCallback): void {
    try {
      this.push(this.cipher.final());
      this.authTag = this.cipher.getAuthTag();
      callback();
    } catch (error) {
      callback(error as Error);
    }
  }

  get metadata(): EncryptionMetadata {
    if (!this.authTag) throw new Error("Encryption metadata requested before completion.");
    return {
      algorithm: "aes-256-gcm",
      ivBase64: this.iv.toString("base64"),
      authTagBase64: this.authTag.toString("base64"),
    };
  }
}
