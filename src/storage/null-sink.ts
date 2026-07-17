import { Writable } from "node:stream";
import type {
  StorageMetadata,
  StorageSink,
  StorageTarget,
} from "./storage-sink.js";

export class NullSink implements StorageSink {
  async createWriteTarget(metadata: StorageMetadata): Promise<StorageTarget> {
    const stream = new Writable({
      write(_chunk, _encoding, callback) {
        callback();
      },
    });

    return {
      stream,
      location: `null://${metadata.id}`,
      commit: async () => undefined,
      abort: async () => {
        stream.destroy();
      },
    };
  }
}
