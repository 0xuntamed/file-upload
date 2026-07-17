import { Transform, type TransformCallback } from "node:stream";
import { InvalidJsonLineError } from "../errors.js";

export type IngestedEvent = Record<string, unknown> & {
  _byteflow: {
    connectionId: string;
    receivedAt: string;
  };
};

export class JsonValidatorTransform extends Transform {
  constructor(
    private readonly connectionId: string,
    private readonly onValidEvent: () => void,
  ) {
    super({ writableObjectMode: true, readableObjectMode: true });
  }

  override _transform(
    line: string,
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    try {
      const value: unknown = JSON.parse(line);
      if (value === null || typeof value !== "object" || Array.isArray(value)) {
        throw new Error("Each line must contain a JSON object.");
      }

      const event: IngestedEvent = {
        ...(value as Record<string, unknown>),
        _byteflow: {
          connectionId: this.connectionId,
          receivedAt: new Date().toISOString(),
        },
      };
      this.onValidEvent();
      callback(null, event);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      callback(new InvalidJsonLineError(message));
    }
  }
}
