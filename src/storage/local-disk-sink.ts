import { createWriteStream } from "node:fs";
import { mkdir, rename, rm } from "node:fs/promises";
import path from "node:path";
import type {
  StorageMetadata,
  StorageSink,
  StorageTarget,
} from "./storage-sink.js";

function safeFileName(fileName: string): string {
  const baseName = path.basename(fileName).replace(/[^a-zA-Z0-9._-]/g, "_");
  return baseName || "upload.bin";
}

export class LocalDiskSink implements StorageSink {
  constructor(
    private readonly directory: string,
    private readonly highWaterMark: number,
  ) {}

  async createWriteTarget(metadata: StorageMetadata): Promise<StorageTarget> {
    await mkdir(this.directory, { recursive: true });

    const storedName = `${metadata.id}-${safeFileName(metadata.fileName)}`;
    const finalPath = path.join(this.directory, storedName);
    const temporaryPath = `${finalPath}.part`;
    const stream = createWriteStream(temporaryPath, {
      flags: "wx",
      highWaterMark: this.highWaterMark,
    });

    return {
      stream,
      location: storedName,
      commit: async () => {
        await rename(temporaryPath, finalPath);
      },
      abort: async () => {
        stream.destroy();
        await rm(temporaryPath, { force: true });
      },
    };
  }
}
