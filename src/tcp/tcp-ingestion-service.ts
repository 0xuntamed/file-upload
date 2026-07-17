import { randomUUID } from "node:crypto";
import { createServer, type Server, type Socket } from "node:net";
import { pipeline } from "node:stream/promises";
import { InvalidJsonLineError, LineTooLongError } from "../errors.js";
import { BatchWriter } from "./batch-writer.js";
import { JsonValidatorTransform } from "./json-validator-transform.js";
import { LineParserTransform } from "./line-parser-transform.js";
import { TcpBatchStore } from "./tcp-batch-store.js";

export interface TcpIngestionSnapshot {
  host: string;
  port: number;
  activeConnections: number;
  totalConnections: number;
  acceptedEvents: number;
  rejectedConnections: number;
  batchesWritten: number;
  bytesWritten: number;
}

export class TcpIngestionService {
  readonly server: Server;
  private readonly sockets = new Set<Socket>();
  private readonly store: TcpBatchStore;
  private activeConnections = 0;
  private totalConnections = 0;
  private acceptedEvents = 0;
  private rejectedConnections = 0;
  private batchesWritten = 0;
  private bytesWritten = 0;

  constructor(
    private readonly host: string,
    private readonly port: number,
    private readonly directory: string,
    private readonly idleTimeoutMs: number,
  ) {
    this.store = new TcpBatchStore(directory, (records, bytes) => {
      this.batchesWritten += 1;
      this.bytesWritten += bytes;
    });
    this.server = createServer((socket) => this.handleConnection(socket));
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(this.port, this.host, () => {
        this.server.off("error", reject);
        resolve();
      });
    });
  }

  snapshot(): TcpIngestionSnapshot {
    const address = this.server.address();
    const activePort = address && typeof address === "object"
      ? address.port
      : this.port;

    return {
      host: this.host,
      port: activePort,
      activeConnections: this.activeConnections,
      totalConnections: this.totalConnections,
      acceptedEvents: this.acceptedEvents,
      rejectedConnections: this.rejectedConnections,
      batchesWritten: this.batchesWritten,
      bytesWritten: this.bytesWritten,
    };
  }

  async close(): Promise<void> {
    for (const socket of this.sockets) socket.destroy();
    if (this.server.listening) {
      await new Promise<void>((resolve, reject) => {
        this.server.close((error) => error ? reject(error) : resolve());
      });
    }
    await this.store.flush();
  }

  private handleConnection(socket: Socket): void {
    const connectionId = randomUUID();
    this.sockets.add(socket);
    this.activeConnections += 1;
    this.totalConnections += 1;
    socket.setTimeout(this.idleTimeoutMs, () => socket.destroy(new Error("TCP connection timed out.")));
    socket.once("close", () => {
      this.sockets.delete(socket);
      this.activeConnections -= 1;
    });

    const lines = new LineParserTransform();
    const validator = new JsonValidatorTransform(connectionId, () => {
      this.acceptedEvents += 1;
    });
    const writer = new BatchWriter(this.store);

    void pipeline(socket, lines, validator, writer).catch((error: Error) => {
      if (error instanceof InvalidJsonLineError || error instanceof LineTooLongError) {
        this.rejectedConnections += 1;
      }
    });
  }
}
