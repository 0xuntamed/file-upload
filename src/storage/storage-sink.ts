import type { Writable } from "node:stream";

export interface StorageMetadata {
  id: string;
  fileName: string;
  contentType: string;
}

export interface StorageTarget {
  stream: Writable;
  location: string;
  commit(): Promise<void>;
  abort(): Promise<void>;
}

export interface StorageSink {
  createWriteTarget(metadata: StorageMetadata): Promise<StorageTarget>;
}
